// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Continuous-batching scheduler. One thread owns the device; HTTP threads talk to it through a
//! channel and receive NDJSON event lines back.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::ffi::{Device, DeviceError, Info, StepBatch, TextStream, Tokenizer, NO_SAMPLE, PREFILL, SA_ERR_DEVICE_ERROR};
use crate::json::{quote, Value};
use crate::prefix_cache::{chain_hashes, Feed, Hash, PrefixCache, BLOCK};
use crate::template;

pub struct Job {
    pub tag: String,
    pub body: Value,
    pub events: Sender<String>,
}

pub enum Command {
    Generate(Job),
    Reload { version: String, reply: Sender<Result<String, String>> },
}

#[derive(Default, Clone)]
pub struct Counters {
    pub requests: u64,
    pub errors: u64,
    pub prompt_tokens: u64,
    pub cache_hit_tokens: u64,
    pub completion_tokens: u64,
    pub running: usize,
    pub cached_blocks: usize,
    pub kv_blocks_total: u32,
    pub steps: u64,
    pub busy_ns: u64,
}

/// State the HTTP threads read.
pub struct Shared {
    pub ready: AtomicBool,
    pub release: Mutex<String>,
    pub counters: Mutex<Counters>,
    pub feed: Arc<Mutex<Feed>>,
 pub releases:Vec<String>,
}

pub struct Settings {
    pub model_id: String,
    pub version: String,
    pub weights_root: String,
    pub adapters: HashMap<String, (String, String)>,
    pub catalog:Value,
    pub desired:std::path::PathBuf,
    pub max_running: usize,
    pub prefill_chunk: usize,
}

struct Seq {
    job: Job,
    handle: u64,
    epoch: u64,
    prompt: Vec<u32>,
    hashes: Vec<Hash>,
    table: Vec<u32>,
    owned: Vec<u32>,
    shared: Vec<Hash>,
    sent_blocks: usize,
    hit_blocks: usize,
    cacheable: bool,
    inserted: bool,
    pos: usize,
    produced: u32,
    max_tokens: u32,
    last: u32,
    text: TextStream,
    finished: bool,
}

pub fn error_line(status: u16, code: &str, definite: bool) -> String {
    format!("{{\"kind\":\"error\",\"status\":{},\"code\":{},\"definite\":{}}}", status, quote(code), definite)
}

pub struct Scheduler {
    dev: Device,
    tok: Arc<Tokenizer>,
    shared: Arc<Shared>,
    settings: Settings,
    cache: PrefixCache,
    info: Info,
    model: u32,
    lora: u32,
    epoch: u64,
    active: Vec<Seq>,
    waiting: VecDeque<Job>,
    pending_reload:Option<(String,Sender<Result<String,String>>)>,
}

impl Scheduler {
    pub fn start(mut dev: Device, tok: Arc<Tokenizer>, shared: Arc<Shared>, settings: Settings) -> Result<Scheduler, String> {
        let info = dev.info().map_err(|e| e.to_string())?;
        if info.vocab_fingerprint != tok.fingerprint() {
            return Err("device vocabulary differs from simtok-v0".into());
        }
        let epoch = dev.reset().map_err(|e| e.to_string())?;
        let cache = PrefixCache::new(0, shared.feed.clone());
        let mut s = Scheduler { dev, tok, shared, settings, cache, info, model: 0, lora: 0, epoch,
                                active: Vec::new(), waiting: VecDeque::new(),pending_reload:None };
        let version = s.settings.version.clone();
        s.load(&version)?;
        Ok(s)
    }

    fn load(&mut self, version: &str) -> Result<(), String> {
        let entry=self.settings.catalog.get("releases").as_array().iter().find(|r|r.get("version").as_str()==Some(version) || r.get("release").as_str()==Some(version)).ok_or_else(||format!("unknown release {version}"))?;
        let release=entry.get("release").as_str().unwrap().to_string();
        let version=entry.get("version").as_str().unwrap();
        let path = format!("{}/{}", self.settings.weights_root, release);
        let started = Instant::now();
        let (model, total) = self.dev.load_model(&self.settings.model_id, version, &path).map_err(|e| e.to_string())?;
        self.model = model;
        self.lora = 0;
        if let Some((lora_id, lora_version)) = self.settings.adapters.get(version).cloned() {
            let lora_path = format!("{}/{}-{}", self.settings.weights_root, lora_id, lora_version);
            self.lora = self.dev.load_lora(model, &lora_id, &lora_version, &lora_path).map_err(|e| e.to_string())?;
        }
        self.info = self.dev.info().map_err(|e| e.to_string())?;
        self.cache.capacity=self.info.kv_blocks_total as usize;
        self.settings.version=version.to_string();
        let tmp=self.settings.desired.with_extension("tmp");
        std::fs::write(&tmp,version).and_then(|_|std::fs::rename(tmp,&self.settings.desired)).map_err(|e|e.to_string())?;
        *self.shared.release.lock().unwrap() = release.clone();
        self.shared.counters.lock().unwrap().kv_blocks_total = total;
        eprintln!("halyard-engine: loaded {} ({} KV blocks) in {:?}", release, total, started.elapsed());
        Ok(())
    }

    pub fn run(mut self, rx: Receiver<Command>) {
        self.shared.ready.store(true, Ordering::SeqCst);
        loop {
            if self.active.is_empty() && self.waiting.is_empty() {
                if let Some((version,reply))=self.pending_reload.take(){ let _=reply.send(self.reload(&version)); }

                match rx.recv() {
                    Ok(cmd) => self.handle(cmd),
                    Err(_) => return,
                }
            }
            loop {
                match rx.try_recv() {
                    Ok(cmd) => self.handle(cmd),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
            while self.active.len() < self.settings.max_running {
                match self.waiting.pop_front() {
                    Some(job) => {if !self.admit(job){break}},
                    None => break,
                }
            }
            if !self.active.is_empty() {
                self.step_once();
            }
            self.publish_counters();
        }
    }

    fn handle(&mut self, cmd: Command) {
        match cmd {
            Command::Generate(job) => {if self.pending_reload.is_some(){self.reject(job,409,"release_unavailable");}else{self.waiting.push_back(job);}},
            Command::Reload { version, reply } => {
                if self.pending_reload.is_some(){let _=reply.send(Err("another reload is active".into()));}else{
                   self.shared.ready.store(false,Ordering::SeqCst);self.pending_reload=Some((version,reply));
                }
            }
        }
    }

    fn publish_counters(&mut self) {
        let mut c = self.shared.counters.lock().unwrap();
        c.running = self.active.len();
        c.cached_blocks = self.cache.len();
    }

    fn reject(&mut self, job: Job, status: u16, code: &str)->bool {
        self.shared.counters.lock().unwrap().errors += 1;
        let _ = job.events.send(error_line(status, code, true));true
    }

    fn admit(&mut self, job: Job)->bool {
        let body=job.body.clone();
        let release=self.shared.release.lock().unwrap().clone();
        if body.get("release").as_str()!=Some(release.as_str()) {return self.reject(job,409,"release_unavailable")}
        let entry=self.settings.catalog.get("releases").as_array().iter().find(|r|r.get("release").as_str()==Some(release.as_str())).unwrap();
        let template=entry.get("template").as_str().unwrap();
        let tokenizer=entry.get("tokenizer").as_str().unwrap();
        let scope=body.get("scope").as_str().unwrap_or("");
        let adapter=body.get("adapter").as_str().unwrap_or("");
        if scope.is_empty() || body.get("template").as_str()!=Some(template) || body.get("tokenizer").as_str()!=Some(tokenizer){
          return self.reject(job,400,"invalid_request")
        }
        if !adapter.is_empty() && !self.settings.catalog.get("adapters").as_array().iter().any(|a|a.get("release").as_str()==Some(adapter) && a.get("base_release").as_str()==Some(release.as_str())){return self.reject(job,409,"release_unavailable")}

        let prompt: Vec<u32> = if !body.get("prompt_token_ids").is_null() {
            body.get("prompt_token_ids").as_array().iter().filter_map(|v| v.as_u64()).map(|v| v as u32).collect()
        } else {
            match template::messages_from(body.get("messages")).and_then(|m| template::render_v2(&self.tok, &m)) {
                Ok(p) => p,
                Err(_) => return self.reject(job, 400, "invalid_request"),
            }
        };
        let max_tokens = body.get("max_tokens").as_u64().unwrap_or(64).clamp(1, 4096) as u32;
        let context = 8192usize;
        if prompt.is_empty() || prompt.len() + max_tokens as usize - 1 > context {
            return self.reject(job, 400, "context_length_exceeded");
        }
        let mut stops:Vec<String>=entry.get("default_stops").as_array().iter().map(|v|v.as_str().unwrap().to_owned()).collect();
        for s in body.get("stop").as_array().iter().filter_map(|v| v.as_str()) {
            if !stops.iter().any(|x| x == s) {
                stops.push(s.to_string());
            }
        }
        if stops.len()>4 {return self.reject(job,400,"invalid_request")}
        let temperature = body.get("temperature").as_f64().unwrap_or(0.0) as f32;
        let top_p = body.get("top_p").as_f64().unwrap_or(1.0) as f32;
        let seed = body.get("seed").as_i64().unwrap_or(0) as u64;
        let with_adapter = body.get("adapter").as_str().map(|a| !a.is_empty()).unwrap_or(false);
        let cacheable=true;
        let hashes=chain_hashes(&prompt,[&release,if adapter.is_empty(){"-"}else{adapter},template,tokenizer,scope]);
        let reusable = (prompt.len() - 1) / BLOCK;
        let hits = if cacheable { self.cache.acquire_prefix(&hashes[..hashes.len().min(reusable)]) } else { Vec::new() };
        let total_blocks = (prompt.len() + max_tokens as usize - 1 + BLOCK - 1) / BLOCK;
        let need = total_blocks - hits.len();
        if let Ok(stats)=self.dev.stats(){
          let short=need.saturating_sub((stats.kv_blocks_total-stats.kv_blocks_allocated) as usize);
          let blocks=self.cache.evict(short);
          if !blocks.is_empty(){let _=self.dev.free(&blocks,self.epoch);}
        }
        let (fresh, epoch) = match self.dev.alloc(need as u32) {
            Ok(v) => v,
            Err(e) => {
                for (h, _) in &hits {
                    self.cache.release(*h);
                }
                if e.code==crate::ffi::SA_ERR_OUT_OF_MEMORY && !self.active.is_empty(){
                  self.waiting.push_front(job);return false;
                }
                let code = if e.code == crate::ffi::SA_ERR_OUT_OF_MEMORY { "kv_exhausted" } else { "device" };
                return self.reject(job, 503, code);
            }
        };
        let lora = if with_adapter { self.lora } else { 0 };
        let handle = match self.dev.open_seq(&job.tag, self.model, lora, temperature, top_p, seed) {
            Ok(h) => h,
            Err(_) => {
                let _ = self.dev.free(&fresh, epoch);
                for (h, _) in &hits {
                    self.cache.release(*h);
                }
                return self.reject(job, 503, "device");
            }
        };
        let mut table: Vec<u32> = hits.iter().map(|(_, b)| *b).collect();
        table.extend_from_slice(&fresh);
        let hit_blocks = hits.len();
        let release = self.shared.release.lock().unwrap().clone();
        {
            let mut c = self.shared.counters.lock().unwrap();
            c.requests += 1;
            c.prompt_tokens += prompt.len() as u64;
            c.cache_hit_tokens += (hit_blocks * BLOCK) as u64;
        }
        let start = format!("{{\"kind\":\"start\",\"prompt_tokens\":{},\"cached_tokens\":{},\"release\":{}}}",
                            prompt.len(), hit_blocks * BLOCK, quote(&release));
        let text = self.tok.stream(&stops);
        let mut seq = Seq { job, handle, epoch, hashes, table, owned: fresh, shared: hits.iter().map(|(h, _)| *h).collect(),
                            sent_blocks: 0, hit_blocks, cacheable, inserted: false, pos: hit_blocks * BLOCK,
                            produced: 0, max_tokens, last: 0, text, finished: false, prompt };
        if seq.job.events.send(start).is_err() {
            seq.finished = true;
        }
        self.active.push(seq);true
    }

    fn step_once(&mut self) {
        let eos = self.info.eos;
        let mut budget = self.info.max_step_tokens as usize;
        let chunk = self.settings.prefill_chunk;
        let mut batch = StepBatch::default();
        let mut plan: Vec<(usize, usize, bool)> = Vec::new();
        for (i, s) in self.active.iter().enumerate() {
            if s.finished || budget == 0 {
                continue;
            }
            let (n_in, flags) = if s.pos < s.prompt.len() {
                let n = (s.prompt.len() - s.pos).min(chunk).min(budget);
                let last_chunk = s.pos + n == s.prompt.len();
                (n, PREFILL | if last_chunk { 0 } else { NO_SAMPLE })
            } else {
                (1, 0)
            };
            budget -= n_in;
            let needed = ((s.pos + n_in + BLOCK - 1) / BLOCK).max(s.sent_blocks);
            batch.seq.push(s.handle);
            batch.flags.push(flags);
            batch.pos.push(s.pos as u32);
            batch.n_in.push(n_in as u32);
            batch.keep.push(s.sent_blocks as u32);
            batch.n_append.push((needed - s.sent_blocks) as u32);
            batch.append_blocks.extend_from_slice(&s.table[s.sent_blocks..needed]);
            if s.pos < s.prompt.len() {
                batch.in_tokens.extend_from_slice(&s.prompt[s.pos..s.pos + n_in]);
            } else {
                batch.in_tokens.push(s.last);
            }
            plan.push((i, n_in, flags & NO_SAMPLE == 0));
        }
        if !plan.is_empty() {
            let started = Instant::now();
            match self.dev.step(&batch) {
                Ok((tokens, _)) => {
                    {
                        let mut c = self.shared.counters.lock().unwrap();
                        c.steps += 1;
                        c.busy_ns += started.elapsed().as_nanos() as u64;
                    }
                    for (k, &(i, n_in, samples)) in plan.iter().enumerate() {
                        let s = &mut self.active[i];
                        s.sent_blocks = ((s.pos + n_in + BLOCK - 1) / BLOCK).max(s.sent_blocks);
                        s.pos += n_in;
                        if s.cacheable && !s.inserted && s.pos >= s.prompt.len() {
                            s.inserted = true;
                            for b in s.hit_blocks..s.hashes.len() {
                                let block = s.table[b];
                                if self.cache.insert(s.hashes[b], block) {
                                    s.owned.retain(|x| *x != block);
                                    s.shared.push(s.hashes[b]);
                                }
                            }
                        }
                        if !samples {
                            continue;
                        }
                        let token = tokens[k];
                        s.produced += 1;
                        s.last = token;
                        let (text, finish) = if token == eos {
                            (s.text.finish(), Some("stop"))
                        } else {
                            let mut text = s.text.push(token);
                            if s.text.stopped() {
                                (text, Some("stop"))
                            } else if s.produced >= s.max_tokens {
                                text.push_str(&s.text.finish());
                                (text, Some("length"))
                            } else {
                                (text, None)
                            }
                        };
                        let line = format!("{{\"kind\":\"token\",\"index\":{},\"token_id\":{},\"text\":{}}}",
                                           s.produced - 1, token, quote(&text));
                        if s.job.events.send(line).is_err() {
                            s.finished = true;
                            continue;
                        }
                        if let Some(reason) = finish {
                            let done = format!("{{\"kind\":\"done\",\"finish_reason\":{},\"prompt_tokens\":{},\"completion_tokens\":{}}}",
                                               quote(reason), s.prompt.len(), s.produced);
                            let _ = s.job.events.send(done);
                            s.finished = true;
                        }
                    }
                    let produced: u64 = plan.iter().filter(|p| p.2).count() as u64;
                    self.shared.counters.lock().unwrap().completion_tokens += produced;
                }
                Err(e) => self.step_failed(e),
            }
        }
        let mut index = self.active.len();
        while index > 0 {
            index -= 1;
            if self.active[index].finished {
                let seq = self.active.remove(index);
                self.retire(seq);
            }
        }
    }

    fn retire(&mut self, seq: Seq) {
        let _ = self.dev.close_seq(seq.handle);
        if !seq.owned.is_empty() {
            if let Err(e) = self.dev.free(&seq.owned, seq.epoch) {
                eprintln!("halyard-engine: free {} blocks: {}", seq.owned.len(), e);
            }
        }
        for h in &seq.shared {
            self.cache.release(*h);
        }
        let evicted = self.cache.evict_to_capacity();
        if !evicted.is_empty() {
            if let Err(e) = self.dev.free(&evicted, self.epoch) {
                eprintln!("halyard-engine: evict {} blocks: {}", evicted.len(), e);
            }
        }
    }

    fn step_failed(&mut self, e: DeviceError) {
        eprintln!("halyard-engine: step failed: {}", e);
        let definite = e.definite();
        for s in self.active.iter_mut() {
            let _ = s.job.events.send(error_line(503, "device", definite && s.produced == 0));
            s.finished = true;
        }
        if e.code == SA_ERR_DEVICE_ERROR {
            match self.dev.reset() {
                Ok(epoch) => self.epoch = epoch,
                Err(err) => eprintln!("halyard-engine: reset failed: {}", err),
            }
            // All KV is gone; blocks and sequences of the old epoch are invalid.
            self.cache.clear();
            for s in self.active.iter_mut() {
                s.owned.clear();
                s.shared.clear();
            }
        }
    }

    /// The scheduler calls this only after every admitted request has retired.
    fn reload(&mut self, version: &str) -> Result<String, String> {
        self.shared.ready.store(false, Ordering::SeqCst);
        let blocks=self.cache.evict(self.cache.len());
        if !blocks.is_empty(){self.dev.free(&blocks,self.epoch).map_err(|e|e.to_string())?;}
        self.cache.clear();
        if self.lora != 0 {
            self.dev.unload_lora(self.lora).map_err(|e| e.to_string())?;
            self.lora = 0;
        }
        if self.model != 0 {
            self.dev.unload_model(self.model).map_err(|e| e.to_string())?;
            self.model = 0;
        }
        *self.shared.release.lock().unwrap()=String::new();
        self.load(version)?;
        self.shared.ready.store(true, Ordering::SeqCst);
        Ok(self.shared.release.lock().unwrap().clone())
    }
}
