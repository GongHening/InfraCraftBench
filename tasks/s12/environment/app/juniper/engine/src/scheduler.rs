// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The engine loop: admission, chunked prefill and decode Steps, the Step watchdog and device
//! recovery. Only this thread talks to the device.

use crate::adapters::AdapterTable;
use crate::config::Config;
use crate::device::{self, Device, DeviceError, Entry, Limits, Seq};
use crate::registry::Resolver;
use crate::usage::Usage;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub enum Event {
    Start { prompt_tokens: usize },
    Token { index: u32, token: u32, text: String },
    Done { finish: &'static str, prompt_tokens: usize, completion_tokens: u32 },
    Error { status: u16, code: String, definite: bool },
}

pub struct Job {
    pub tag: String,
    pub tenant: String,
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
}

/// State shared between the scheduler thread and the HTTP threads.
pub struct Shared {
    pub node: String,
    pub ready: AtomicBool,
    pub queued: AtomicUsize,
    pub running: AtomicUsize,
    pub steps: AtomicU64,
    pub resets: AtomicU64,
    pub tokens: AtomicU64,
    pub limits: Mutex<Limits>,
    pub adapters: Mutex<AdapterTable>,
    pub usage: Mutex<Usage>,
    pub resolver: Mutex<Resolver>,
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
            adapters: Mutex::new(AdapterTable::from_static(&config.static_adapters)),
            usage: Mutex::new(Usage::default()),
            resolver: Mutex::new(Resolver::new(&config.registry_url, config.resolve_ttl_ms)),
        }
    }
}

struct Running {
    job: Job,
    seq: Option<Seq>,
    prompt: Vec<u32>,
    position: usize,
    generated: u32,
    last: u32,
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

    fn nanos(&self, limits: &Limits) -> f64 {
        limits.c0_ns
            + limits.c1_ns * self.prefill_tokens
            + limits.c2_ns * self.prefill_pairs
            + limits.c3_ns * self.decode_seqs
            + limits.c4_ns * self.context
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

pub fn run(config: Config, shared: Arc<Shared>, jobs: Receiver<Job>, ready: Sender<Result<(), String>>) {
    let mut device = match Device::open(&config.socket, &config.model_dir, &config.model_version) {
        Ok(device) => device,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    *shared.limits.lock().unwrap() = device.limits;
    shared.adapters.lock().unwrap().load_all(&mut device);
    let resident = shared.adapters.lock().unwrap().resident();
    eprintln!(
        "juniper-engine: device ready: {} adapters resident, {} adapter releases offered",
        resident, device.limits.n_available_loras
    );
    shared.ready.store(true, Ordering::SeqCst);
    let _ = ready.send(Ok(()));
    let mut engine = Engine { config, shared, device, running: Vec::new(), cursor: 0 };
    engine.serve(jobs);
}

struct Engine {
    config: Config,
    shared: Arc<Shared>,
    device: Device,
    running: Vec<Running>,
    cursor: usize,
}

impl Engine {
    fn serve(&mut self, jobs: Receiver<Job>) {
        loop {
            if !self.admit(&jobs) {
                return;
            }
            self.drop_cancelled();
            if self.running.is_empty() {
                continue;
            }
            self.step_once();
        }
    }

    /// Takes new requests while there is room; blocks only when nothing is running.
    fn admit(&mut self, jobs: &Receiver<Job>) -> bool {
        while self.running.len() < self.config.max_running {
            let job = if self.running.is_empty() {
                match jobs.recv() {
                    Ok(job) => job,
                    Err(_) => return false,
                }
            } else {
                match jobs.try_recv() {
                    Ok(job) => job,
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return false,
                }
            };
            self.shared.queued.fetch_sub(1, Ordering::SeqCst);
            self.start(job);
        }
        self.shared.running.store(self.running.len(), Ordering::SeqCst);
        true
    }

    fn start(&mut self, job: Job) {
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
                let _ = job.reply.send(Event::Start { prompt_tokens: prompt.len() });
                self.running.push(Running { job, seq: Some(seq), prompt, position: 0, generated: 0, last: 0 });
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

    /// Adapter groups of the running requests, in order of first appearance.
    fn groups(&self) -> Vec<u32> {
        let mut groups: Vec<u32> = Vec::new();
        for item in &self.running {
            if !groups.contains(&item.job.lora) {
                groups.push(item.job.lora);
            }
        }
        groups
    }

    /// One Step over the adapter group whose turn it is. Requests of one adapter share a Step and
    /// the groups take turns, so every adapter keeps making progress.
    fn step_once(&mut self) {
        let groups = self.groups();
        if groups.is_empty() {
            return;
        }
        let group = groups[self.cursor % groups.len()];
        self.cursor = self.cursor.wrapping_add(1);
        let limits = self.device.limits;
        let mut entries: Vec<Entry> = Vec::new();
        let mut members: Vec<usize> = Vec::new();
        let mut budget = limits.max_step_tokens as usize;
        let mut estimate = Estimate::default();
        for (i, item) in self.running.iter().enumerate() {
            if item.job.lora != group {
                continue;
            }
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
            members.push(i);
        }
        if entries.is_empty() {
            return;
        }
        let mut tokens = vec![0u32; entries.len()];
        let started = Instant::now();
        let result = self.device.step(&entries, &mut tokens);
        let elapsed_ns = started.elapsed().as_nanos() as f64;
        match result {
            Ok(_charged) => {
                self.shared.steps.fetch_add(1, Ordering::Relaxed);
                self.deliver(&members, &entries, &tokens);
                let expected = estimate.nanos(&limits);
                let deadline = expected * self.config.watchdog_factor + self.config.watchdog_margin_ns;
                if elapsed_ns > deadline {
                    eprintln!(
                        "juniper-engine: Step took {:.2} ms, model {:.2} ms; treating the device as hung",
                        elapsed_ns / 1e6,
                        expected / 1e6
                    );
                    self.recover("Step watchdog");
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
            let _ = item.job.reply.send(Event::Token { index: item.generated - 1, token: item.last, text });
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

    fn step_failed(&mut self, error: DeviceError) {
        eprintln!("juniper-engine: Step failed: {}", error.message);
        match error.code {
            device::ERR_BUSY => {}
            device::ERR_DEVICE_ERROR | device::ERR_ABORTED => self.recover("device state lost"),
            device::ERR_NOT_FOUND if error.reason == device::REASON_UNKNOWN_SEQ => {
                // Our sequences vanished: the device was reset underneath us. A fresh process
                // re-runs the start-up sequence from a known state.
                self.fail_all(503, "internal", false);
                eprintln!("juniper-engine: device was reset underneath the engine; exiting for a clean restart");
                std::process::exit(75);
            }
            _ => self.fail_all(500, "internal", false),
        }
    }

    fn fail_all(&mut self, status: u16, code: &str, definite: bool) {
        for mut item in self.running.drain(..) {
            let _ = item.job.reply.send(Event::Error { status, code: code.to_string(), definite });
            if let Some(seq) = item.seq.take() {
                self.device.end(seq);
            }
        }
        self.shared.running.store(0, Ordering::SeqCst);
    }

    /// Puts the device back into a known state: running requests fail, the device is Reset and
    /// the static adapters are loaded again.
    fn recover(&mut self, why: &str) {
        eprintln!("juniper-engine: recovering the device ({})", why);
        self.fail_all(503, "internal", false);
        match self.device.reset() {
            Ok(epoch) => eprintln!("juniper-engine: device reset, epoch {}", epoch),
            Err(error) => eprintln!("juniper-engine: Reset failed: {}", error.message),
        }
        self.shared.resets.fetch_add(1, Ordering::Relaxed);
        self.shared.adapters.lock().unwrap().load_all(&mut self.device);
    }
}
