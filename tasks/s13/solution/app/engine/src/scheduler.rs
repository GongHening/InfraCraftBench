// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous batching. One thread owns the device. The HTTP threads send it commands and get events back.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::catalog::Release;
use crate::ffi::{Device, DeviceError, Info, StepBatch, TextStream, Tokenizer, NO_SAMPLE, PREFILL, SA_ERR_OUT_OF_MEMORY};
use crate::prefix_cache::{Feed, Hash, PrefixCache, BLOCK};
use crate::protocol::{Event, Job};

pub enum Command {
    Generate(Job),
    /// Serve another release. The answer is the release that serves afterwards.
    Reload { release: Arc<Release>, reply: Sender<Result<String, String>> },
}

#[derive(Default, Clone)]
pub struct Counters {
    pub requests: u64,
    pub errors: u64,
    pub prompt_tokens: u64,
    pub cache_hit_tokens: u64,
    pub completion_tokens: u64,
    pub steps: u64,
    pub running: usize,
    pub cached_blocks: usize,
    pub kv_blocks_total: u32,
}

/// What the HTTP threads read.
pub struct Shared {
    pub releases: Vec<Arc<Release>>,
    pub ready: AtomicBool,       // requests are taken
    pub resident: Mutex<String>, // the release on the device, empty while there is none
    pub counters: Mutex<Counters>,
    pub feed: Arc<Mutex<Feed>>,
}

pub struct Settings {
    pub weights_root: String,
    pub release_file: PathBuf, // keeps the release over a restart
    pub max_running: usize,
    pub prefill_chunk: usize,
}

/// The release on the device with the handles of its adapters.
struct Loaded {
    release: Arc<Release>,
    model: u32,
    adapters: HashMap<String, u32>,
}

/// A request that runs on the device.
struct Seq {
    prompt: Vec<u32>,
    hashes: Vec<Hash>,
    max_tokens: u32,
    events: Sender<Event>,
    text: TextStream,
    handle: u64,
    table: Vec<u32>,   // blocks for the prompt and the output
    mapped: usize,     // blocks of the table that the device knows
    shared: Vec<Hash>, // blocks of the table that belong to the cache
    owned: Vec<u32>,   // the other ones
    pos: usize,        // tokens that have been computed
    produced: u32,
    last: u32,
    finished: bool,
}

// The text streams point into the tokenizer, so the sequences come first: fields are dropped in this order.
pub struct Scheduler {
    active: Vec<Seq>,
    waiting: VecDeque<Job>,
    tok: Tokenizer,
    dev: Device,
    info: Info,
    epoch: u64,
    loaded: Loaded,
    cache: PrefixCache,
    target: Option<Arc<Release>>, // serves next, once nothing runs any more
    reloads: Vec<Sender<Result<String, String>>>,
    settings: Settings,
    shared: Arc<Shared>,
}

/// Ends the process. The node agent starts it again, and the start brings the device into a known state.
pub fn fail(message: &str) -> ! {
    eprintln!("halyard-engine: {message}");
    std::process::exit(3)
}

/// Replaces the file. A crash leaves the old or the new content, and the new one is on disk on return.
fn store(path: &Path, text: &str) -> io::Result<()> {
    let partial = path.with_extension("tmp");
    let mut file = File::create(&partial)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&partial, path)?;
    File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()
}

/// Makes this release with its adapters the only one on the device, which has no sequence and no allocated block.
fn load(dev: &mut Device, settings: &Settings, shared: &Shared, release: Arc<Release>) -> Result<Loaded, String> {
    let started = Instant::now();
    let weights = |id: &str| format!("{}/{}", settings.weights_root, id);
    shared.resident.lock().unwrap().clear();
    dev.unload_others(&release.model_id, &release.version)?;
    let (model, blocks) = dev.load_model(&release.model_id, &release.version, &weights(&release.id))?;
    let mut adapters = HashMap::new();
    for adapter in &release.adapters {
        let handle = dev.load_lora(model, &adapter.lora_id, &adapter.version, &weights(&adapter.id))?;
        adapters.insert(adapter.id.clone(), handle);
    }
    *shared.resident.lock().unwrap() = release.id.clone();
    shared.counters.lock().unwrap().kv_blocks_total = blocks;
    eprintln!("halyard-engine: {} is loaded after {:?}, {} KV blocks", release.id, started.elapsed(), blocks);
    Ok(Loaded { release, model, adapters })
}

impl Seq {
    /// The tokens for the next step: at most limit tokens of an incomplete prompt, or the last output token.
    fn input(&self, limit: usize) -> &[u32] {
        if self.pos < self.prompt.len() {
            &self.prompt[self.pos..self.prompt.len().min(self.pos + limit)]
        } else {
            std::slice::from_ref(&self.last)
        }
    }

    /// Hands the full blocks of the prompt over to the cache once they have been computed.
    fn share(&mut self, cache: &mut PrefixCache) {
        let (hits, full) = (self.shared.len(), self.hashes.len());
        self.owned = self.table[full..].to_vec();
        for (hash, block) in self.hashes[hits..].iter().zip(&self.table[hits..full]) {
            if cache.insert(*hash, *block) {
                self.shared.push(*hash);
            } else {
                self.owned.push(*block);
            }
        }
    }

    /// Sends the next output token, and the end if this is the last one.
    fn emit(&mut self, token: u32, eos: u32) {
        self.last = token;
        self.produced += 1;
        let (mut text, mut finish_reason) = (String::new(), None);
        if token == eos {
            finish_reason = Some("stop");
        } else {
            text = self.text.push(token);
            if self.text.stopped() {
                finish_reason = Some("stop");
            } else if self.produced == self.max_tokens {
                finish_reason = Some("length");
            }
        }
        if finish_reason.is_some() && !self.text.stopped() {
            text.push_str(&self.text.finish());
        }
        // The other side of the channel is gone if the router has closed the connection.
        let sent = self.events.send(Event::Token { index: self.produced - 1, id: token, text });
        if let Some(finish_reason) = finish_reason {
            let (prompt_tokens, completion_tokens) = (self.prompt.len(), self.produced);
            let _ = self.events.send(Event::Done { finish_reason, prompt_tokens, completion_tokens });
        }
        self.finished = sent.is_err() || finish_reason.is_some();
    }
}

impl Scheduler {
    /// Takes over the device from an earlier process and loads the release.
    pub fn start(mut dev: Device, tok: Tokenizer, shared: Arc<Shared>, mut settings: Settings, release: Arc<Release>)
        -> Result<Scheduler, String> {
        let info = dev.info()?;
        if info.vocab_fingerprint != tok.fingerprint() {
            return Err("the device has another vocabulary".into());
        }
        settings.max_running = settings.max_running.min(info.max_batch as usize);
        let epoch = dev.reset()?;
        let loaded = load(&mut dev, &settings, &shared, release)?;
        let cache = PrefixCache::new(shared.feed.clone());
        Ok(Scheduler {
            active: Vec::new(),
            waiting: VecDeque::new(),
            tok,
            dev,
            info,
            epoch,
            loaded,
            cache,
            target: None,
            reloads: Vec::new(),
            settings,
            shared,
        })
    }

    /// Serves until the process ends.
    pub fn run(mut self, commands: Receiver<Command>) {
        self.shared.ready.store(true, Ordering::SeqCst);
        loop {
            if self.active.is_empty() && self.waiting.is_empty() {
                if let Some(release) = self.target.take() {
                    self.reload(release);
                }
                self.publish();
                let Ok(command) = commands.recv() else { return };
                self.handle(command);
            }
            while let Ok(command) = commands.try_recv() {
                self.handle(command);
            }
            while self.active.len() < self.settings.max_running {
                let Some(job) = self.waiting.pop_front() else { break };
                if let Some(job) = self.admit(job) {
                    self.waiting.push_front(job);
                    break;
                }
            }
            self.step();
            self.publish();
        }
    }

    fn handle(&mut self, command: Command) {
        match command {
            Command::Generate(job) if self.target.is_some() => self.refuse(&job, 409, "release_unavailable"),
            Command::Generate(job) => self.waiting.push_back(job),
            Command::Reload { release, reply } => {
                self.reloads.push(reply);
                if release.id == self.loaded.release.id {
                    // Also takes back an earlier command that is still waiting for running requests.
                    self.target = None;
                    self.end_reload(Ok(release.id.clone()));
                } else {
                    self.shared.ready.store(false, Ordering::SeqCst);
                    self.target = Some(release);
                }
            }
        }
    }

    fn publish(&self) {
        let mut counters = self.shared.counters.lock().unwrap();
        counters.running = self.active.len();
        counters.cached_blocks = self.cache.len();
    }

    fn refuse(&self, job: &Job, status: u16, code: &'static str) {
        self.shared.counters.lock().unwrap().errors += 1;
        let _ = job.events.send(Event::refusal(status, code));
    }

    /// Changes the release while nothing runs. The choice is stored before the device changes, so an engine that is
    /// killed on the way starts with the new release.
    fn reload(&mut self, release: Arc<Release>) {
        let id = release.id.clone();
        if let Err(e) = store(&self.settings.release_file, &id) {
            return self.end_reload(Err(format!("the release cannot be stored: {e}")));
        }
        match self.replace(release) {
            Ok(()) => self.end_reload(Ok(id)),
            Err(e) => fail(&format!("reload to {id}: {e}")),
        }
    }

    fn replace(&mut self, release: Arc<Release>) -> Result<(), String> {
        let blocks = self.cache.clear();
        self.dev.free(&blocks, self.epoch)?;
        self.loaded = load(&mut self.dev, &self.settings, &self.shared, release)?;
        Ok(())
    }

    /// Answers the reload commands and takes requests again.
    fn end_reload(&mut self, result: Result<String, String>) {
        self.shared.ready.store(true, Ordering::SeqCst);
        for reply in self.reloads.drain(..) {
            let _ = reply.send(result.clone());
        }
    }

    /// Starts a request. Returns it if it has to wait until a running one gives its memory back.
    fn admit(&mut self, job: Job) -> Option<Job> {
        let lora = match job.adapter.as_str() {
            "" => Some(0),
            id => self.loaded.adapters.get(id).copied(),
        };
        let lora = match lora {
            Some(lora) if job.release.id == self.loaded.release.id => lora,
            _ => {
                self.refuse(&job, 409, "release_unavailable");
                return None;
            }
        };
        // The last token of the prompt is always computed, because the first output token is sampled from it.
        let reusable = job.hashes.len().min((job.prompt.len() - 1) / BLOCK);
        let mut table = self.cache.acquire_prefix(&job.hashes[..reusable]);
        let hits = table.len();
        let blocks = (job.prompt.len() + job.max_tokens as usize - 1).div_ceil(BLOCK);
        let (handle, owned) = match self.open(&job, lora, blocks - hits) {
            Ok(opened) => opened,
            Err(e) => {
                self.cache.release(&job.hashes[..hits]);
                let full = e.code == SA_ERR_OUT_OF_MEMORY;
                if full && !self.active.is_empty() {
                    return Some(job);
                }
                eprintln!("halyard-engine: {} is not admitted: {}", job.tag, e);
                self.refuse(&job, 503, if full { "kv_exhausted" } else { "device" });
                return None;
            }
        };
        table.extend_from_slice(&owned);
        {
            let mut counters = self.shared.counters.lock().unwrap();
            counters.requests += 1;
            counters.prompt_tokens += job.prompt.len() as u64;
            counters.cache_hit_tokens += (hits * BLOCK) as u64;
        }
        let start = Event::Start { prompt_tokens: job.prompt.len(), cached_tokens: hits * BLOCK };
        let connected = job.events.send(start).is_ok();
        let seq = Seq {
            text: self.tok.stream(&job.stops),
            shared: job.hashes[..hits].to_vec(),
            prompt: job.prompt,
            hashes: job.hashes,
            max_tokens: job.max_tokens,
            events: job.events,
            handle,
            table,
            mapped: 0,
            owned,
            pos: hits * BLOCK,
            produced: 0,
            last: 0,
            finished: false,
        };
        if connected {
            self.active.push(seq);
        } else {
            self.close(seq);
        }
        None
    }

    /// Opens a sequence and allocates blocks for it. Cached blocks without users make room if there are not enough.
    fn open(&mut self, job: &Job, lora: u32, count: usize) -> Result<(u64, Vec<u32>), DeviceError> {
        let stats = self.dev.stats()?;
        let free = stats.kv_blocks_total.saturating_sub(stats.kv_blocks_allocated) as usize;
        let evicted = self.cache.evict(count.saturating_sub(free));
        self.dev.free(&evicted, self.epoch)?;
        let blocks = self.dev.alloc(count as u32)?;
        match self.dev.open_seq(&job.tag, self.loaded.model, lora, job.temperature, job.top_p, job.seed) {
            Ok(handle) => Ok((handle, blocks)),
            Err(e) => {
                let _ = self.dev.free(&blocks, self.epoch);
                Err(e)
            }
        }
    }

    /// Gives back what a sequence holds.
    fn close(&mut self, seq: Seq) {
        for result in [self.dev.close_seq(seq.handle), self.dev.free(&seq.owned, self.epoch)] {
            if let Err(e) = result {
                eprintln!("halyard-engine: the end of a sequence: {e}");
            }
        }
        self.cache.release(&seq.shared);
    }

    /// Runs one step on the device: a part of every incomplete prompt and one token for every other request.
    fn step(&mut self) {
        if self.active.is_empty() {
            return;
        }
        let mut budget = self.info.max_step_tokens as usize;
        let mut batch = StepBatch::default();
        for seq in &self.active {
            if budget == 0 {
                break;
            }
            let input = seq.input(self.settings.prefill_chunk.min(budget));
            let end = seq.pos + input.len();
            let blocks = end.div_ceil(BLOCK);
            let mut flags = 0;
            if seq.pos < seq.prompt.len() {
                flags |= PREFILL;
            }
            if end < seq.prompt.len() {
                flags |= NO_SAMPLE;
            }
            batch.seq.push(seq.handle);
            batch.flags.push(flags);
            batch.pos.push(seq.pos as u32);
            batch.n_in.push(input.len() as u32);
            batch.keep.push(seq.mapped as u32);
            batch.n_append.push((blocks - seq.mapped) as u32);
            batch.append_blocks.extend_from_slice(&seq.table[seq.mapped..blocks]);
            batch.in_tokens.extend_from_slice(input);
            budget -= input.len();
        }
        let tokens = match self.dev.step(&batch) {
            Ok(tokens) => tokens,
            Err(e) => return self.recover(e),
        };
        let mut sampled = 0;
        for ((seq, n_in), token) in self.active.iter_mut().zip(&batch.n_in).zip(&tokens) {
            seq.pos += *n_in as usize;
            seq.mapped = seq.pos.div_ceil(BLOCK);
            if seq.pos < seq.prompt.len() {
                continue;
            }
            if seq.produced == 0 {
                seq.share(&mut self.cache);
            }
            seq.emit(*token, self.info.eos);
            sampled += 1;
        }
        {
            let mut counters = self.shared.counters.lock().unwrap();
            counters.steps += 1;
            counters.completion_tokens += sampled;
        }
        let mut index = 0;
        while index < self.active.len() {
            if self.active[index].finished {
                let seq = self.active.remove(index);
                self.close(seq);
            } else {
                index += 1;
            }
        }
    }

    /// Fails the running requests after a failed step. Only a reset makes the state of the device known again, and it
    /// takes all blocks and sequences (simaccel.md Section 7).
    fn recover(&mut self, error: DeviceError) {
        eprintln!("halyard-engine: step failed: {error}");
        for seq in self.active.drain(..) {
            let _ = seq.events.send(Event::Error { status: 503, code: "device", definite: false });
        }
        self.cache.clear();
        if let Err(e) = self.reset() {
            fail(&format!("recovery: {e}"));
        }
    }

    fn reset(&mut self) -> Result<(), String> {
        self.epoch = self.dev.reset()?;
        self.loaded = load(&mut self.dev, &self.settings, &self.shared, self.loaded.release.clone())?;
        Ok(())
    }
}
