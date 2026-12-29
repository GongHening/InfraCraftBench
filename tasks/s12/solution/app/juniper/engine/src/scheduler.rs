// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The engine loop: admission, chunked prefill and decode Steps, the Step watchdog and device
//! recovery. Only this thread talks to the device.

use crate::adapters::{counts_as_failure, split_release, Adapter, AdapterTable};
use crate::config::Config;
use crate::device::{self, Device, DeviceError, Entry, Limits, Seq};
use crate::registry::Resolver;
use crate::json::{self, Value};
use crate::usage::Usage;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ROUTING_SNAPSHOT_INTERVAL: Duration = Duration::from_millis(250);
const RESET_RESIDENCY_HOLD: Duration = Duration::from_secs(30);
const WIPE_WARMUP_HOLD: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Admissions {
    reservations: HashMap<String, usize>,
    evictions: HashMap<String, Instant>,
}

pub struct Reservation {
    state: Arc<Mutex<Admissions>>,
    release: String,
}

impl Reservation {
    fn acquire(state: &Arc<Mutex<Admissions>>, release: &str, arrived: Instant) -> Result<Self, ()> {
        let mut admissions = state.lock().unwrap();
        // Route a request away if its routing snapshot can still refer to the unloaded slot.
        if admissions.evictions.get(release).is_some_and(|evicted| {
            arrived.saturating_duration_since(*evicted) <= ROUTING_SNAPSHOT_INTERVAL
        }) {
            return Err(());
        }
        *admissions.reservations.entry(release.to_owned()).or_default() += 1;
        Ok(Self { state: state.clone(), release: release.to_owned() })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if let std::collections::hash_map::Entry::Occupied(mut count) =
            state.reservations.entry(self.release.clone())
        {
            if *count.get() == 1 {
                count.remove();
            } else {
                *count.get_mut() -= 1;
            }
        }
    }
}

pub enum Event {
    Start { prompt_tokens: usize, cold: bool },
    Token { index: u32, token: u32, text: String },
    Done { finish: &'static str, prompt_tokens: usize, completion_tokens: u32 },
    Error { status: u16, code: String, definite: bool },
}

pub struct Job {
    pub tag: String,
    pub tenant: String,
    pub usage_id: Option<String>,
    pub adapter: Option<String>,
    pub version: Option<u32>,
    pub release: Option<String>,
    pub lora: u32,
    pub messages: Vec<(String, String)>,
    pub max_tokens: u32,
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    pub reply: Sender<Event>,
    pub cancelled: Arc<AtomicBool>,
    pub admitted: Instant,
    pub pin_only: bool,
    pub interactive: bool,
    pub _reservation: Option<Reservation>,
}

/// State shared between the scheduler thread and the HTTP threads.
pub struct DeviceUsage {
    file: File,
    counts: HashMap<(String, String), u64>,
}

impl DeviceUsage {
    fn open(data_dir: &Path) -> io::Result<Self> {
        let dir = data_dir.join("juniper/state");
        std::fs::create_dir_all(&dir)?;
        let file = OpenOptions::new().create(true).read(true).append(true)
            .open(dir.join("device-usage.jsonl"))?;
        let mut reader = BufReader::new(&file);
        let mut counts = HashMap::new();
        let mut position = 0;
        loop {
            let mut line = Vec::new();
            if reader.read_until(b'\n', &mut line)? == 0 {
                break;
            }
            if line.last() != Some(&b'\n') {
                file.set_len(position)?;
                break;
            }
            position += line.len() as u64;
            let value = json::parse(&line)
                .map_err(|why| io::Error::new(io::ErrorKind::InvalidData, why.to_string()))?;
            for row in value.as_array() {
                let tag = row.get("usage_id").as_str();
                let release = row.get("release").as_str();
                if let (Some(tag), Some(release)) = (tag, release) {
                    *counts.entry((tag.to_owned(), release.to_owned())).or_default() += 1;
                }
            }
        }
        Ok(Self { file, counts })
    }

    fn record_step(&mut self, sampled: Vec<(&str, &str)>) -> io::Result<()> {
        if sampled.is_empty() {
            return Ok(());
        }
        let rows = sampled.iter().map(|(tag, release)| json::obj(vec![
            ("usage_id", json::s(tag)),
            ("release", json::s(release)),
        ])).collect();
        let line = Value::Arr(rows).to_json() + "\n";
        self.file.write_all(line.as_bytes())?;
        for (tag, release) in sampled {
            *self.counts.entry((tag.to_owned(), release.to_owned())).or_default() += 1;
        }
        Ok(())
    }

    pub fn to_json(&self) -> String {
        Value::Arr(self.counts.iter().map(|((tag, release), count)| json::obj(vec![
            ("usage_id", json::s(tag)),
            ("release", json::s(release)),
            ("tokens", json::n(count)),
        ])).collect()).to_json()
    }
}

pub struct Shared {
    pub node: String,
    pub ready: AtomicBool,
    pub queued: AtomicUsize,
    pub running: AtomicUsize,
    pub steps: AtomicU64,
    pub resets: AtomicU64,
    pub tokens: AtomicU64,
    pub limits: Mutex<Limits>,
    pub step_slow: AtomicU64,
    pub adapters: Mutex<AdapterTable>,
    pub usage: Mutex<Usage>,
    pub device_usage: Mutex<Option<DeviceUsage>>,
    pub resolver: Mutex<Resolver>,
    admissions: Arc<Mutex<Admissions>>,
    residency_until: Mutex<Option<Instant>>,
}

impl Shared {
    pub fn new(config: &Config) -> Shared {
        Shared {
            node: config.node.clone(),
            ready: AtomicBool::new(false),
            queued: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            steps: AtomicU64::new(0),
            resets: AtomicU64::new(0),
            tokens: AtomicU64::new(0),
            limits: Mutex::new(Limits::default()),
            step_slow: AtomicU64::new(0),
            adapters: Mutex::new(AdapterTable::from_static(&config.static_adapters)),
            usage: Mutex::new(Usage::default()),
            device_usage: Mutex::new(None),
            resolver: Mutex::new(Resolver::new(&config.registry_url, config.resolve_ttl_ms)),
            admissions: Arc::new(Mutex::new(Admissions::default())),
            residency_until: Mutex::new(None),
        }
    }

    /// Reserve at HTTP acceptance, before the scheduler queue can hide the job from eviction.
    pub fn reserve(&self, release: &str, arrived: Instant) -> Result<Reservation, ()> {
        Reservation::acquire(&self.admissions, release, arrived)
    }

    fn protect_residency(&self, duration: Duration) {
        let mut until = self.residency_until.lock().unwrap();
        let next = Instant::now() + duration;
        *until = Some(until.map_or(next, |old| old.max(next)));
    }

    pub fn protects_residency(&self) -> bool {
        self.residency_until.lock().unwrap().is_some_and(|until| until > Instant::now())
    }
}

struct Running {
    job: Job,
    seq: Option<Seq>,
    prompt: Vec<u32>,
    position: usize,
    generated: u32,
    delivered: u32,
    last: u32,
}

struct Parked {
    item: Running,
    adapter: Adapter,
    loan: String,
}

fn can_park(admissions: &Admissions, pins: &HashSet<String>, release: &str) -> bool {
    !pins.contains(release) && admissions.reservations.get(release) == Some(&1)
}

// After Reset the ordinary eviction policy is frozen. A decoder already parked
// before Reset still needs its borrowed slot back. Its own release was absent
// during Reset, and the returned loan cannot be cold-loaded again during the hold.
fn can_reclaim(admissions: &Admissions, pins: &HashSet<String>, release: &str,
               hold: bool, returning: Option<&str>) -> bool {
    (!hold || returning == Some(release)) && !pins.contains(release)
        && !admissions.reservations.contains_key(release)
}

/// Modelled Step time from the device's latency constants (simaccel.md section 4).
#[derive(Default)]
struct Estimate {
    prefill_tokens: f64,
    prefill_pairs: f64,
    decode_seqs: f64,
    context: f64,
}

impl Estimate {
    fn add(&mut self, prefill: bool, n_input: usize, position: usize) {
        let n = n_input as f64;
        let p = position as f64;
        if prefill {
            self.prefill_tokens += n;
            self.prefill_pairs += n * p + n * (n + 1.0) / 2.0;
            self.context += p;
        } else {
            self.decode_seqs += 1.0;
            self.context += p + 1.0;
        }
    }

    fn nanos(&self, limits: &Limits, adapter_count: usize) -> f64 {
        limits.c0_ns
            + limits.c1_ns * self.prefill_tokens
            + limits.c2_ns * self.prefill_pairs
            + limits.c3_ns * self.decode_seqs
            + limits.c4_ns * self.context
            + adapter_count as f64 * limits.c5_ns
    }
}

/// How a device error reaches the router.
fn map_error(error: &DeviceError) -> (u16, &'static str) {
    match (error.code, error.reason) {
        (device::ERR_NOT_FOUND, device::REASON_UNKNOWN_LORA) => (404, "adapter_not_found"),
        (device::ERR_OUT_OF_MEMORY, device::REASON_NO_FREE_BLOCKS) => (503, "overloaded"),
        (device::ERR_LIMIT_EXCEEDED, _) => (503, "overloaded"),
        _ => (500, "internal"),
    }
}

#[derive(Clone)]
struct CatalogRelease {
    release: String,
    tenant: String,
    name: String,
    version: u32,
    deleted: bool,
    pinned: bool,
}

fn touch_manifest(dir: &str) -> io::Result<()> {
    File::open(dir)?.set_modified(std::time::SystemTime::now())
}

fn catalog_inventory(url: &str, token: &str) -> Option<Vec<CatalogRelease>> {
    let (status, body) = crate::http::get_with_token(url, "/internal/v2/engine-inventory",
        Duration::from_secs(2), Some(token)).ok()?;
    if status != 200 {
        return None;
    }
    let value = json::parse(&body).ok()?;
    value.as_array().iter().map(|row| Some(CatalogRelease {
        release: row.get("release").as_str()?.to_owned(),
        tenant: row.get("tenant").as_str()?.to_owned(),
        name: row.get("name").as_str()?.to_owned(),
        version: u32::try_from(row.get("version").as_u64()?).ok()?,
        deleted: row.get("deleted").as_bool()?,
        pinned: row.get("pinned").as_bool()?,
    })).collect()
}

type Problem = (u16, &'static str);
type Prepared = Receiver<Result<String, Problem>>;

pub fn run(config: Config, shared: Arc<Shared>, jobs: Receiver<Job>, ready: Sender<Result<(), String>>) {
    let mut device = match Device::open(&config.socket, &config.model_dir, &config.model_version) {
        Ok(device) => device,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    if let Some(dir) = std::env::var_os("IDD_DATA_DIR") {
        match DeviceUsage::open(Path::new(&dir)) {
            Ok(usage) => *shared.device_usage.lock().unwrap() = Some(usage),
            Err(error) => {
                let _ = ready.send(Err(error.to_string()));
                return;
            }
        }
    }
    *shared.limits.lock().unwrap() = device.limits;
    let catalog = Arc::new(Mutex::new(None));
    let token = std::env::var("JUNIPER_USAGE_TOKEN").unwrap_or_default();
    let first_catalog = catalog_inventory(&config.registry_url, &token).unwrap_or_default();
    let previously_started = std::env::var_os("IDD_DATA_DIR").map(|dir| {
        let marker = Path::new(&dir).join("juniper/state/engine-started");
        let existed = marker.exists();
        if let Err(error) = std::fs::write(marker, b"1") {
            eprintln!("juniper-engine: persist startup marker: {error}");
        }
        existed
    }).unwrap_or(false);
    let loaded = match device.loaded() {
        Ok(loaded) => loaded,
        Err(error) => {
            let _ = ready.send(Err(error.message));
            return;
        }
    };
    if previously_started {
        let hold = if loaded.is_empty() { WIPE_WARMUP_HOLD } else { RESET_RESIDENCY_HOLD };
        shared.protect_residency(hold);
    }
    let initial_epoch = device.epoch().ok().map(|(epoch, _)| epoch);
    {
        let mut table = shared.adapters.lock().unwrap();
        if loaded.is_empty() && !previously_started {
            table.load_all(&mut device);
        } else {
            let folder = std::env::var_os("IDD_DATA_DIR").map(std::path::PathBuf::from);
            table.adapters.clear();
            for (handle, release) in loaded {
                let Some((lora_id, version)) = split_release(&release) else { continue; };
                let metadata = first_catalog.iter().find(|row| row.release == release);
                let path = folder.as_ref().map(|path| path.join("juniper/adapters").join(&release))
                    .map(|path| path.to_string_lossy().into_owned()).unwrap_or_default();
                let (name, tenant, public_version) = metadata.map(|row| (row.name.clone(), row.tenant.clone(), row.version))
                    .unwrap_or_else(|| (lora_id.clone(), String::new(), 0));
                table.adapters.push(Adapter {name, tenant, public_version, release, lora_id, version, path, handle});
            }
        }
    }
    if !token.is_empty() {
        let changes = catalog.clone();
        let registry = config.registry_url.clone();
        thread::spawn(move || loop {
            if let Some(snapshot) = catalog_inventory(&registry, &token) {
                *changes.lock().unwrap() = Some(snapshot);
            }
            thread::sleep(Duration::from_millis(400));
        });
    }
    let resident = shared.adapters.lock().unwrap().resident();
    eprintln!(
        "juniper-engine: device ready: {} adapters resident, {} adapter releases offered",
        resident, device.limits.n_available_loras
    );
    shared.ready.store(true, Ordering::SeqCst);
    let _ = ready.send(Ok(()));
    if let Some(fetcher) = std::env::var_os("JUNIPER_FETCH_ADAPTER") {
        thread::spawn(move || loop {
            thread::sleep(Duration::from_secs(10));
            let _ = Command::new("python3").arg(&fetcher).arg("scrub").status();
        });
    }
    let fetched = shared.adapters.lock().unwrap().adapters.iter()
        .filter(|item| item.handle != 0).map(|item| (item.release.clone(), Instant::now())).collect();
    let mut engine = Engine {
        config, shared, device, running: Vec::new(), parked: None, pending: VecDeque::new(),
        fetched, prepared: HashMap::new(), paths: HashMap::new(), cursor: 0,
        catalog, deleted: HashSet::new(), pins: HashSet::new(), protected_pins: HashSet::new(), last_cache_touch: Instant::now(),
        epoch: initial_epoch, last_epoch_check: Instant::now(),
    };
    engine.apply_catalog(first_catalog);
    engine.serve(jobs);
}

struct Engine {
    config: Config,
    shared: Arc<Shared>,
    device: Device,
    running: Vec<Running>,
    parked: Option<Parked>,
    pending: VecDeque<Job>,
    fetched: HashMap<String, Instant>,
    prepared: HashMap<String, Prepared>,
    paths: HashMap<String, String>,
    catalog: Arc<Mutex<Option<Vec<CatalogRelease>>>>,
    deleted: HashSet<String>,
    pins: HashSet<String>,
    protected_pins: HashSet<String>,
    last_cache_touch: Instant,
    cursor: usize,
    epoch: Option<u64>,
    last_epoch_check: Instant,
}

impl Engine {
    fn serve(&mut self, jobs: Receiver<Job>) {
        loop {
            self.check_epoch(false);
            let snapshot = self.catalog.lock().unwrap().take();
            if let Some(snapshot) = snapshot {
                self.apply_catalog(snapshot);
            }
            self.drop_cancelled();
            self.restore_decoder();
            if self.running.is_empty() {
                match jobs.recv_timeout(Duration::from_millis(5)) {
                    Ok(job) => self.pending.push_back(job),
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                    Err(mpsc::RecvTimeoutError::Timeout) => (),
                }
            }
            for _ in 0..64 {
                match jobs.try_recv() {
                    Ok(job) => self.pending.push_back(job),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
            self.admit();
            self.step_once();
        }
    }

    fn fail(job: Job, status: u16, code: &str) {
        let _ = job.reply.send(Event::Error { status, code: code.to_owned(), definite: true });
    }

    fn leave_queue(&self, job: &Job) {
        if !job.pin_only {
            self.shared.queued.fetch_sub(1, Ordering::SeqCst);
        }
    }

    fn apply_catalog(&mut self, rows: Vec<CatalogRelease>) {
        if self.last_cache_touch.elapsed() >= Duration::from_secs(30) {
            self.last_cache_touch = Instant::now();
            let table = self.shared.adapters.lock().unwrap();
            for adapter in table.adapters.iter().filter(|item| item.handle != 0) {
                let _ = touch_manifest(&adapter.path);
            }
        }
        let mut nodes: Vec<String> = std::env::var("JUNIPER_FLEET_NODES").unwrap_or_default()
            .split(',').filter(|name| !name.is_empty()).map(str::to_owned).collect();
        nodes.sort();
        let pins: Vec<_> = rows.iter().filter(|row| row.pinned && !row.deleted).collect();
        let desired: Vec<_> = pins.iter().enumerate()
            .filter(|(index, _)| !nodes.is_empty() && nodes[index % nodes.len()] == self.shared.node)
            .map(|(_, row)| *row).collect();
        self.pins = desired.iter().map(|row| row.release.clone()).collect();
        self.protected_pins = pins.iter().map(|row| row.release.clone()).collect();
        for row in &rows {
            let changed = row.deleted && self.deleted.insert(row.release.clone());
            if changed {
                self.remove_deleted(&row.release);
            }
        }
        for row in desired {
            if self.fetched.contains_key(&row.release)
                || self.pending.iter().any(|job| job.release.as_deref() == Some(row.release.as_str())) {
                continue;
            }
            let (reply, _) = mpsc::channel();
            self.pending.push_front(Job {
                tag: String::new(), tenant: row.tenant.clone(), usage_id: None, adapter: Some(row.name.clone()),
                version: Some(row.version), release: Some(row.release.clone()), lora: 0, messages: Vec::new(),
                max_tokens: 0, temperature: 0.0, top_p: 1.0, seed: 0, reply,
                cancelled: Arc::new(AtomicBool::new(false)), admitted: Instant::now(), pin_only: true, interactive: false, _reservation: None,
            });
        }
    }

    fn remove_deleted(&mut self, release: &str) {
        let mut index = 0;
        while index < self.running.len() {
            if self.running[index].job.release.as_deref() != Some(release) {
                index += 1;
                continue;
            }
            let mut item = self.running.remove(index);
            if let Some(seq) = item.seq.take() {
                self.device.end(seq);
            }
            Self::fail(item.job, 409, "adapter_version_deleted");
        }
        let mut table = self.shared.adapters.lock().unwrap();
        if let Some(adapter) = table.by_release(release) {
            if let Err(error) = self.device.unload_lora(adapter.handle) {
                eprintln!("juniper-engine: unload deleted {release}: {}", error.message);
                self.deleted.remove(release);
                return;
            }
            table.adapters.retain(|adapter| adapter.release != release);
        }
        self.fetched.remove(release);
        self.paths.remove(release);

    }

    fn admit(&mut self) {
        let mut loaded_this_round = false;
        for _ in 0..self.pending.len() {
            if self.running.len() >= self.config.max_running {
                break;
            }
            let mut job = self.pending.pop_front().unwrap();
            let release = job.release.clone();
            if job.cancelled.load(Ordering::SeqCst)
                || (job.pin_only && !release.as_ref().is_some_and(|release| self.pins.contains(release))) {
                self.leave_queue(&job);
                continue;
            }
            let mut cold = false;
            if let Some(release) = release {
                if self.deleted.contains(&release) {
                    self.leave_queue(&job);
                    Self::fail(job, 409, "adapter_version_deleted");
                    continue;
                }
                let resident = self.shared.adapters.lock().unwrap().by_release(&release).map(|a| a.handle);
                if let Some(handle) = resident {
                    job.lora = handle;
                    self.fetched.insert(release, Instant::now());
                } else {
                    if self.shared.protects_residency()
                        && self.shared.adapters.lock().unwrap().resident() >= self.device.limits.max_loras as usize
                    {
                        self.leave_queue(&job);
                        Self::fail(job, 503, "overloaded");
                        continue;
                    }
                    if job.admitted.elapsed() >= Duration::from_secs(10) {
                        self.leave_queue(&job);
                        Self::fail(job, 503, "adapter_capacity");
                        continue;
                    }
                    // A decoder awaiting restoration blocks cold loads, not queue deadlines.
                    if self.parked.is_some() {
                        self.pending.push_back(job);
                        continue;
                    }
                    match self.prepare(&job, &release) {
                        Ok(Some(path)) if !loaded_this_round => {
                            match self.load_adapter(&job, &release, &path, None) {
                                Ok(Some(handle)) => {
                                    job.lora = handle;
                                    cold = true;
                                    loaded_this_round = true;
                                    self.paths.remove(&release);
                                }
                                Ok(None) => {
                                    self.pending.push_back(job);
                                    continue;
                                }
                                Err((status, code)) => {
                                    self.paths.remove(&release);
                                    self.leave_queue(&job);
                                    Self::fail(job, status, code);
                                    continue;
                                }
                            }
                        }
                        Ok(_) => {
                            self.pending.push_back(job);
                            continue;
                        }
                        Err((status, code)) => {
                            self.leave_queue(&job);
                            Self::fail(job, status, code);
                            continue;
                        }
                    }
                }
            }
            self.leave_queue(&job);
            if !job.pin_only {
                self.start(job, cold);
            }
        }
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
    }

    fn prepare(&mut self, job: &Job, release: &str) -> Result<Option<String>, Problem> {
        if !self.device.may_offer_release(release) {
            return Err((404, "adapter_not_found"));
        }
        if let Some(path) = self.paths.get(release) {
            return Ok(Some(path.clone()));
        }
        if let Some(active) = self.prepared.get(release) {
            return match active.try_recv() {
                Ok(result) => {
                    self.prepared.remove(release);
                    let path = result?;
                    self.paths.insert(release.to_owned(), path.clone());
                    Ok(Some(path))
                }
                Err(TryRecvError::Empty) => Ok(None),
                Err(TryRecvError::Disconnected) => {
                    self.prepared.remove(release);
                    Err((503, "overloaded"))
                }
            };
        }
        if self.prepared.len() >= 12 {
            self.prepared.retain(|release, _| self.pending.iter().any(|job| job.release.as_ref() == Some(release)));
            if self.prepared.len() >= 12 {
                return Ok(None);
            }
        }
        let Some(fetcher) = std::env::var_os("JUNIPER_FETCH_ADAPTER") else { return Err((404, "adapter_not_found")); };
        let (Some(name), Some(version)) = (job.adapter.clone(), job.version) else {
            return Err((400, "invalid_adapter_ref"));
        };
        let (ready, result) = mpsc::channel();
        let tenant = job.tenant.clone();
        let version = version.to_string();
        let key = release.to_owned();
        thread::spawn(move || {
            let path = Command::new("python3").arg(fetcher)
                .args(["fetch", &tenant, &name, &version, &key]).output()
                .map_err(|_| (503, "overloaded")).and_then(|output| {
                    if !output.status.success() {
                        eprintln!("juniper-engine: artifact fetch failed for {key}: {}", String::from_utf8_lossy(&output.stderr));
                        return Err((503, "overloaded"));
                    }
                    String::from_utf8(output.stdout).map(|path| path.trim_end().to_owned())
                        .map_err(|_| (500, "internal"))
                });
            let _ = ready.send(path);
        });
        self.prepared.insert(release.to_owned(), result);
        Ok(None)
    }

    /// Called with the admission lock held, after the incoming weights are ready. Only
    /// release a handle if *all* its reservations belong to the one paused decoder.
    fn park_decoder(&mut self, admissions: &Admissions, loan: &str) -> Option<Adapter> {
        if self.parked.is_some() {
            return None;
        }
        let (index, adapter) = {
            let table = self.shared.adapters.lock().unwrap();
            self.running.iter().enumerate().find_map(|(i, item)| {
                let release = item.job.release.as_deref()?;
                if item.job.interactive || item.generated == 0 || item.seq.is_none()
                    || !can_park(admissions, &self.protected_pins, release) {
                    return None;
                }
                Some((i, table.by_release(release)?.clone()))
            })?
        };
        self.device.park(self.running[index].seq.as_mut()?).ok()?;
        self.parked = Some(Parked {
            item: self.running.remove(index), adapter: adapter.clone(), loan: loan.to_owned(),
        });
        Some(adapter)
    }

    /// Restore before the next cold admission. The original Job owns its reservation,
    /// usage id, decoder, blocks and output position throughout. No second Start event.
    fn restore_decoder(&mut self) {
        let Some(mut paused) = self.parked.take() else { return; };
        let release = &paused.adapter.release;
        if paused.item.job.cancelled.load(Ordering::SeqCst) || self.deleted.contains(release) {
            if let Some(seq) = paused.item.seq.take() {
                self.device.end(seq);
            }
            if self.deleted.contains(release) {
                Self::fail(paused.item.job, 409, "adapter_version_deleted");
            }
            return;
        }
        if self.running.iter().any(|r| r.job.release.as_ref() == Some(&paused.loan)) {
            self.parked = Some(paused);
            return;
        }
        // A failed UnloadLoRA left the old handle resident. A failed urgent load left
        // an empty slot. Both must release the suspended owner even without a short job.
        let resident = self.shared.adapters.lock().unwrap().by_release(release).map(|a| a.handle);
        let handle = match resident {
            Some(handle) => handle,
            None => match self.load_adapter(&paused.item.job, release, &paused.adapter.path, Some(&paused.loan)) {
                Ok(Some(handle)) => handle,
                _ => {
                    // A newer reservation may have claimed the returned slot. Drain resident
                    // work only and retry before any further cold load.
                    self.parked = Some(paused);
                    return;
                }
            },
        };
        let item = &mut paused.item;
        item.job.lora = handle;
        let job = &item.job;
        let result = self.device.resume(item.seq.as_mut().unwrap(), &job.tag, handle,
                                        job.temperature, job.top_p, job.seed);
        if let Err(error) = result {
            // A Reset invalidates parked KV too. jn_resume compares the OpenSeq epoch
            // before attaching any blocks; jn_end frees only within the original epoch.
            eprintln!("juniper-engine: rebuilding interrupted decoder: {}", error.message);
            self.device.end(item.seq.take().unwrap());
            match self.device.begin(&job.tag, handle, (item.prompt.len() + job.max_tokens as usize) as u32,
                                    job.temperature, job.top_p, job.seed) {
                Ok(seq) => {
                    item.seq = Some(seq);
                    item.position = 0;
                    item.generated = 0;
                    item.last = 0;
                }
                Err(_) => {
                    let _ = job.reply.send(Event::Error { status: 500, code: "internal".to_owned(), definite: false });
                    return;
                }
            }
        }
        self.running.push(paused.item);
    }

    fn load_adapter(&mut self, job: &Job, release: &str, path: &str,
                    returning: Option<&str>) -> Result<Option<u32>, Problem> {
        let (Some(name), Some(version), Some((lora_id, device_version))) =
            (job.adapter.as_deref(), job.version, split_release(release)) else {
            return Err((400, "invalid_adapter_ref"));
        };
        if self.shared.adapters.lock().unwrap().resident() >= self.device.limits.max_loras as usize {
            // A reset may have occurred after the periodic check and before a cold load.
            self.check_epoch(true);
            let hold = self.shared.protects_residency();
            if hold && returning.is_none() {
                return Err((503, "overloaded"));
            }
            let gate = self.shared.admissions.clone();
            let mut admissions = gate.lock().unwrap();
            let victim = {
                let table = self.shared.adapters.lock().unwrap();
                self.fetched.iter()
                    .filter_map(|(release, last)| table.by_release(release).map(|a| (a, last)))
                    .filter(|(adapter, _)| can_reclaim(&admissions, &self.protected_pins,
                                                       &adapter.release, hold, returning))
                    .min_by_key(|(_, last)| *last)
                    .map(|(adapter, _)| (adapter.release.clone(), adapter.handle, adapter.path.clone()))
            };
            let victim = victim.or_else(|| {
                if hold || returning.is_some() || !job.interactive || job.pin_only {
                    return None;
                }
                let paused = self.park_decoder(&admissions, release)?;
                Some((paused.release, paused.handle, paused.path))
            });
            let Some((victim, handle, path)) = victim else { return Ok(None); };
            if self.device.unload_lora(handle).is_err() {
                return Ok(None);
            }
            admissions.evictions.retain(|_, evicted| evicted.elapsed() <= Duration::from_secs(60));
            admissions.evictions.insert(victim.clone(), Instant::now());
            self.fetched.remove(&victim);
            self.shared.adapters.lock().unwrap().adapters.retain(|a| a.release != victim);
            drop(admissions);
            let _ = touch_manifest(&path);
        }
        let mut table = self.shared.adapters.lock().unwrap();
        table.load_attempts += 1;
        let handle = match self.device.load_lora(&lora_id, &device_version, path) {
            Ok((handle, already, _)) => {
                table.actual_loads += u64::from(!already);
                handle
            },
            Err(error) => {
                table.load_failures += 1;
                table.actual_failures += u64::from(counts_as_failure(&error));
                return Err(map_error(&error));
            },
        };
        table.adapters.push(Adapter {
            name: name.to_owned(), tenant: job.tenant.clone(), public_version: version,
            release: release.to_owned(), lora_id, version: device_version, path: path.to_owned(), handle,
        });
        let _ = touch_manifest(path);
        self.fetched.insert(release.to_owned(), Instant::now());
        Ok(Some(handle))
    }

    fn start(&mut self, job: Job, cold: bool) {
        if job.cancelled.load(Ordering::SeqCst) {
            return;
        }
        let capacity = self.device.limits.max_context as usize;
        let prompt = match self.device.tokenize(&job.messages, capacity) {
            Ok(prompt) => prompt,
            Err(_) => {
                let _ = job.reply.send(Event::Error { status: 400, code: "invalid_request".to_string(), definite: true });
                return;
            }
        };
        let total = prompt.len() + job.max_tokens as usize;
        if prompt.is_empty() || total > capacity {
            let _ = job.reply.send(Event::Error { status: 400, code: "invalid_request".to_string(), definite: true });
            return;
        }
        let opened = self.device.begin(&job.tag, job.lora, total as u32, job.temperature, job.top_p, job.seed);
        match opened {
            Ok(seq) => {
                let _ = job.reply.send(Event::Start { prompt_tokens: prompt.len(), cold });
                self.running.push(Running { job, seq: Some(seq), prompt, position: 0, generated: 0, delivered: 0, last: 0 });
            }
            Err(error) => {
                let (status, code) = map_error(&error);
                let _ = job.reply.send(Event::Error { status, code: code.to_string(), definite: error.definite() });
            }
        }
    }

    fn drop_cancelled(&mut self) {
        let mut i = 0;
        while i < self.running.len() {
            if self.running[i].job.cancelled.load(Ordering::SeqCst) {
                let mut item = self.running.remove(i);
                if let Some(seq) = item.seq.take() {
                    self.device.end(seq);
                }
            } else {
                i += 1;
            }
        }
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
    }

    /// One mixed Step, starting from the next running request to avoid starving its peers.
    fn step_once(&mut self) {
        let count = self.running.len();
        if count == 0 {
            return;
        }
        let start = self.cursor % count;
        let mut adapters = HashSet::new();
        let limits = self.device.limits;
        let mut entries: Vec<Entry> = Vec::new();
        let mut members: Vec<usize> = Vec::new();
        let mut budget = limits.max_step_tokens as usize;
        let mut estimate = Estimate::default();
        for offset in 0..count {
            let i = (start + offset) % count;
            let item = &self.running[i];
            if entries.len() >= limits.max_batch as usize {
                break;
            }
            let seq_pointer = match &item.seq {
                Some(seq) => seq.0,
                None => continue,
            };
            let prefill = item.position < item.prompt.len();
            let n_input = if prefill {
                (item.prompt.len() - item.position).min(self.config.prefill_chunk)
            } else {
                1
            };
            if n_input > budget {
                continue;
            }
            budget -= n_input;
            let last_chunk = !prefill || item.position + n_input >= item.prompt.len();
            let flags = if prefill {
                device::STEP_PREFILL | (if last_chunk { 0 } else { device::STEP_NO_SAMPLE })
            } else {
                0
            };
            let input: *const u32 = if prefill {
                item.prompt[item.position..].as_ptr()
            } else {
                &item.last as *const u32
            };
            entries.push(Entry { seq: seq_pointer, input, n_input: n_input as u32, position: item.position as u32, flags });
            estimate.add(prefill, n_input, item.position);
            if item.job.lora != 0 {
                adapters.insert(item.job.lora);
            }
            members.push(i);
        }
        if entries.is_empty() {
            return;
        }
        self.cursor = (members[members.len() - 1] + 1) % count;
        let mut tokens = vec![0u32; entries.len()];
        let started = Instant::now();
        let result = self.device.step(&entries, &mut tokens);
        let elapsed_ns = started.elapsed().as_nanos() as f64;
        match result {
            Ok(charged) => {
                self.shared.steps.fetch_add(1, Ordering::Relaxed);
                {
                    if let Some(usage) = self.shared.device_usage.lock().unwrap().as_mut() {
                        let sampled = members.iter().zip(&entries)
                            .filter(|(_, entry)| (entry.flags & device::STEP_NO_SAMPLE) == 0)
                            .filter_map(|(&idx, _)| {
                                let job = &self.running[idx].job;
                                Some((job.usage_id.as_deref()?, job.release.as_deref()?))
                            }).collect();
                        if let Err(error) = usage.record_step(sampled) {
                            eprintln!("juniper-engine: device usage: {error}");
                            std::process::exit(74);
                        }
                    }
                }
                self.deliver(&members, &entries, &tokens);
                let expected = estimate.nanos(&limits, adapters.len());
                // The device reports charged time, including slowdown. Wall time also includes host scheduling.
                let ratio = (charged as f64 * 100.0 / expected.max(1.0)) as u64;
                let old = self.shared.step_slow.load(Ordering::Relaxed);
                self.shared.step_slow.store((old.saturating_mul(7) + ratio) / 8, Ordering::Relaxed);
                let deadline = expected * self.config.watchdog_factor + self.config.watchdog_margin_ns;
                if elapsed_ns > deadline {
                    eprintln!(
                        "juniper-engine: Step took {:.2} ms, model {:.2} ms; completed successfully",
                        elapsed_ns / 1e6,
                        expected / 1e6
                    );
                }
            }
            Err(error) => self.step_failed(error),
        }
    }

    fn deliver(&mut self, members: &[usize], entries: &[Entry], tokens: &[u32]) {
        let eos = self.device.limits.eos_token;
        let mut finished: Vec<usize> = Vec::new();
        for (k, &i) in members.iter().enumerate() {
            let entry = &entries[k];
            let sampled = (entry.flags & device::STEP_NO_SAMPLE) == 0;
            let item = &mut self.running[i];
            item.position += entry.n_input as usize;
            if !sampled {
                continue;
            }
            item.generated += 1;
            item.last = tokens[k];
            let done = item.last == eos || item.generated >= item.job.max_tokens;
            let text = match &item.seq {
                Some(seq) => self.device.text(seq, item.last, done),
                None => String::new(),
            };
            if item.generated > item.delivered {
                let _ = item.job.reply.send(Event::Token { index: item.generated - 1, token: item.last, text });
                item.delivered = item.generated;
            }
            self.shared.tokens.fetch_add(1, Ordering::Relaxed);
            if done {
                let finish = if item.last == eos { "stop" } else { "length" };
                let _ = item.job.reply.send(Event::Done {
                    finish,
                    prompt_tokens: item.prompt.len(),
                    completion_tokens: item.generated,
                });
                self.shared
                    .usage
                    .lock()
                    .unwrap()
                    .record(item.job.adapter.as_deref(), item.prompt.len() as u64, item.generated as u64);
                finished.push(i);
            }
        }
        finished.sort_unstable();
        for i in finished.into_iter().rev() {
            let mut item = self.running.remove(i);
            if let Some(seq) = item.seq.take() {
                self.device.end(seq);
            }
        }
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
    }

    fn check_epoch(&mut self, force: bool) {
        if !force && self.last_epoch_check.elapsed() < ROUTING_SNAPSHOT_INTERVAL {
            return;
        }
        self.last_epoch_check = Instant::now();
        if let Ok((epoch, _)) = self.device.epoch() {
            if self.epoch.replace(epoch).is_some_and(|old| old != epoch) {
                self.reopen_after_reset();
            }
        }
    }

    fn reset_interrupted_step(&mut self) {
        // Remember the epoch before reopening so the next normal poll does not restart twice.
        self.epoch = self.device.epoch().ok().map(|(epoch, _)| epoch);
        self.reopen_after_reset();
    }

    fn step_failed(&mut self, error: DeviceError) {
        eprintln!("juniper-engine: Step failed: {}", error.message);
        match error.code {
            device::ERR_BUSY => {}
            device::ERR_DEVICE_ERROR => self.recover("device faulted"),
            device::ERR_ABORTED => self.reset_interrupted_step(),
            device::ERR_NOT_FOUND if error.reason == device::REASON_UNKNOWN_SEQ => self.reset_interrupted_step(),
            _ => self.fail_all(500, "internal", false),
        }
    }

    fn reopen_after_reset(&mut self) {
        self.shared.protect_residency(RESET_RESIDENCY_HOLD);
        let running = std::mem::take(&mut self.running);
        for mut item in running {
            if let Some(seq) = item.seq.take() {
                self.device.end(seq);
            }
            let job = &item.job;
            match self.device.begin(&job.tag, job.lora, (item.prompt.len() + job.max_tokens as usize) as u32,
                                    job.temperature, job.top_p, job.seed) {
                Ok(seq) => {
                    item.seq = Some(seq);
                    item.position = 0;
                    item.generated = 0;
                    item.last = 0;
                    self.running.push(item);
                }
                Err(error) => {
                    let (status, code) = map_error(&error);
                    let _ = job.reply.send(Event::Error { status, code: code.to_owned(), definite: false });
                }
            }
        }
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
    }

    fn fail_all(&mut self, status: u16, code: &str, definite: bool) {
        let parked = self.parked.take().map(|paused| paused.item);
        for mut item in self.running.drain(..).chain(parked) {
            let _ = item.job.reply.send(Event::Error { status, code: code.to_string(), definite });
            if let Some(seq) = item.seq.take() {
                self.device.end(seq);
            }
        }
        self.shared.running.store(0, Ordering::SeqCst);
    }

    /// Resets a faulted device while retaining its resident adapter handles.
    fn recover(&mut self, why: &str) {
        eprintln!("juniper-engine: recovering the device ({})", why);
        self.fail_all(503, "internal", false);
        match self.device.reset() {
            Ok(epoch) => {
                self.epoch = Some(epoch);
                self.shared.protect_residency(RESET_RESIDENCY_HOLD);
                eprintln!("juniper-engine: device reset, epoch {}", epoch);
            }
            Err(error) => eprintln!("juniper-engine: Reset failed: {}", error.message),
        }
        self.shared.resets.fetch_add(1, Ordering::Relaxed);
    }
}


#[cfg(test)]
mod admission_tests {
    use super::{can_park, can_reclaim, Admissions, Reservation, ROUTING_SNAPSHOT_INTERVAL};
    use std::collections::HashSet;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    #[test]
    fn parking_requires_exactly_one_unpinned_reservation() {
        let state = Arc::new(Mutex::new(Admissions::default()));
        let mut pins = HashSet::new();
        let release = "example-r5";
        let allowed = |pins: &HashSet<String>| can_park(&state.lock().unwrap(), pins, release);
        assert!(!allowed(&pins));
        let _running = Reservation::acquire(&state, release, Instant::now()).unwrap();
        assert!(allowed(&pins));
        let waiting = Reservation::acquire(&state, release, Instant::now()).unwrap();
        assert!(!allowed(&pins));
        drop(waiting);
        pins.insert(release.to_owned());
        assert!(!allowed(&pins));
    }

    #[test]
    fn reset_hold_only_returns_an_idle_unpinned_loan() {
        let mut admissions = Admissions::default();
        let mut pins = HashSet::new();
        let loan = "guide-r2";
        assert!(!can_reclaim(&admissions, &pins, loan, true, None));
        assert!(!can_reclaim(&admissions, &pins, "other-r1", true, Some(loan)));
        assert!(can_reclaim(&admissions, &pins, loan, true, Some(loan)));
        pins.insert(loan.to_owned());
        assert!(!can_reclaim(&admissions, &pins, loan, true, Some(loan)));
        pins.clear();
        admissions.reservations.insert(loan.to_owned(), 1);
        assert!(!can_reclaim(&admissions, &pins, loan, true, Some(loan)));
    }

    #[test]
    fn reservations_survive_queue_transfer_and_release_on_drop() {
        let state = Arc::new(Mutex::new(Admissions::default()));
        let received = Instant::now();
        let queued = Reservation::acquire(&state, "guide-r1", received).unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        assert!(sender.send(queued).is_ok());
        let running = Reservation::acquire(&state, "guide-r1", received).unwrap();
        assert_eq!(state.lock().unwrap().reservations.get("guide-r1"), Some(&2));
        drop(receiver.recv().unwrap());
        assert_eq!(state.lock().unwrap().reservations.get("guide-r1"), Some(&1));
        drop(running);
        assert!(state.lock().unwrap().reservations.is_empty());
    }

    #[test]
    fn admission_rejects_an_eviction_after_arrival_or_during_the_probe_window() {
        let state = Arc::new(Mutex::new(Admissions::default()));
        let received = Instant::now();
        let evicted = received + Duration::from_millis(1);
        state.lock().unwrap().evictions.insert("guide-r1".to_owned(), evicted);
        assert!(Reservation::acquire(&state, "guide-r1", received).is_err());
        assert!(Reservation::acquire(&state, "guide-r1", evicted + ROUTING_SNAPSHOT_INTERVAL).is_err());
        assert!(Reservation::acquire(
            &state, "guide-r1", evicted + ROUTING_SNAPSHOT_INTERVAL + Duration::from_millis(1)
        ).is_ok());
    }
}
