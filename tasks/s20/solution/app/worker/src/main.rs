// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! A location-transparent worker for immutable WSB2 sample frames.
mod http;
mod json;
mod metrics;
mod normalize;
mod sha256;
mod shard;
mod tokenizer;

use http::{Request, Response};
use json::Value;
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::thread;
use std::time::Duration;

struct Worker {
    node: String,
    advertise: String,
    coord: String,
    root: PathBuf,
    manifest_digest: String,
    vocab_digest: String,
    normalizer: normalize::Normalizer,
    vocab: tokenizer::Vocab,
    threads: usize,
    metrics: metrics::Metrics,
    plan: RwLock<Option<Arc<Plan>>>,
    revision: Mutex<Option<Arc<Plan>>>,
}

struct Plan {
    id: String,
    shards: Vec<Vec<Arc<PackedShard>>>,
}

struct PackedShard {
    raw_digest: String,
    keeper_digest: String,
    tokens: Vec<u16>,
}

const REVISION_ROOT: &str = "/run/wren/revision";

fn usage(message: &str) -> ! {
    eprintln!("wren-worker: {}", message);
    eprintln!("usage: wren-worker --listen ADDR --advertise URL --node-id ID --dataset DIR --coordinator URL --state-dir DIR [--threads N]");
    std::process::exit(2);
}

fn parse_args() -> (String, String, String, PathBuf, String, PathBuf, usize) {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut listen = "0.0.0.0:7410".to_string();
    let mut advertise = String::new();
    let mut node_id = String::new();
    let mut dataset = PathBuf::from("/datasets/wren-corpus-v1");
    let mut coordinator = String::new();
    let mut state_dir = PathBuf::from("/data/wren/worker");
    let mut threads = 4usize;
    let mut i = 0;
    while i < args.len() {
        let value = args.get(i + 1).cloned().unwrap_or_else(|| usage(&format!("missing value for {}", args[i])));
        match args[i].as_str() {
            "--listen" => listen = value,
            "--advertise" => advertise = value,
            "--node-id" => node_id = value,
            "--dataset" => dataset = PathBuf::from(value),
            "--coordinator" => coordinator = value,
            "--state-dir" => state_dir = PathBuf::from(value),
            "--threads" => threads = value.parse().unwrap_or_else(|_| usage("--threads must be a number")),
            other => usage(&format!("unknown option {}", other)),
        }
        i += 2;
    }
    if node_id.is_empty() || coordinator.is_empty() {
        usage("--node-id and --coordinator are required");
    }
    if advertise.is_empty() {
        advertise = format!("http://{}", listen);
    }
    (listen, advertise, node_id, dataset, coordinator, state_dir, threads)
}

fn field<'a>(obj: &'a Value, key: &str) -> Result<&'a str, String> {
    obj.get(key).and_then(Value::as_str).ok_or_else(|| format!("missing {}", key))
}

fn array<'a>(obj: &'a Value, key: &str) -> Result<&'a Vec<Value>, String> {
    obj.get(key).and_then(Value::as_array).ok_or_else(|| format!("missing list {}", key))
}

fn pack(worker: &Worker, path: &Path, raw_digest: &str, keepers: &[Value]) -> Result<Vec<u16>, String> {
    let bytes = fs::read(path).map_err(|e| e.to_string())?;
    if sha256::hex(&sha256::digest(&bytes)) != raw_digest {
        return Err("shard digest mismatch".into());
    }
    let docs = shard::parse_shard(&bytes)?;
    let selected: Vec<usize> = keepers.iter().map(|d| {
        d.as_u64().map(|v| v as usize).filter(|v| *v < docs.len())
            .ok_or_else(|| "invalid keeper record".to_string())
    }).collect::<Result<_, _>>()?;
    let chunk_size = (selected.len() + worker.threads - 1) / worker.threads;
    let mut tokens = Vec::new();
    thread::scope(|scope| {
        let docs = &docs;
        let mut jobs = Vec::new();
        for chunk in selected.chunks(chunk_size.max(1)) {
            jobs.push(scope.spawn(move || {
                let mut part = Vec::new();
                for &d in chunk {
                    let text = worker.normalizer.normalize(&docs[d]);
                    part.extend(worker.vocab.encode(text.as_bytes()).into_iter().take(2048));
                    part.push(2);
                }
                part
            }));
        }
        // Join in manifest record order, independently of thread completion order.
        for job in jobs {
            tokens.extend(job.join().expect("tokenization thread"));
        }
    });
    let remainder = tokens.len() % 129;
    if remainder >= 64 {
        tokens.resize(tokens.len() + 129 - remainder, 0);
    } else {
        tokens.truncate(tokens.len() - remainder);
    }
    Ok(tokens)
}

fn load_plan(worker: &Worker, revision: Option<(&Plan, &str)>) -> Result<Option<Arc<Plan>>, String> {
    let (root, url) = match revision {
        Some((_, id)) => (Path::new(REVISION_ROOT), format!("/v1/plan?include=keepers&plan={}", id)),
        None => (worker.root.as_path(), "/v1/plan?include=keepers".to_owned()),
    };
    let (code, data) = http::call(&worker.coord, "GET", &url, "", Duration::from_secs(2))
        .map_err(|e| e.to_string())?;
    if code == 404 { return Ok(None); }
    if code != 200 { return Err(format!("plan HTTP {}", code)); }
    let payload = json::parse(std::str::from_utf8(&data).map_err(|e| e.to_string())?)?;
    let summary = payload.get("plan").ok_or("missing plan")?;
    let id = field(&payload, "plan_id")?;
    if let Some((_, requested)) = revision {
        if requested != id { return Err("unexpected revision plan".into()); }
    }
    let raw = fs::read(root.join("dataset.json")).map_err(|e| e.to_string())?;
    let manifest = json::parse(std::str::from_utf8(&raw).map_err(|e| e.to_string())?)?;
    let digest = sha256::hex(&sha256::digest(&raw));
    if field(summary, "dataset_manifest_sha256")? != digest
        || (revision.is_none() && digest != worker.manifest_digest)
        || field(summary, "vocab_sha256")? != worker.vocab_digest
        || field(summary, "normalization")? != "WNF-1" {
        return Err("wrong dataset or tokenizer identity".into());
    }
    let sources = array(&manifest, "sources")?;
    let planned = array(summary, "sources")?;
    let keepers = array(&payload, "keepers")?;
    if sources.len() != planned.len() || sources.len() != keepers.len() {
        return Err("inconsistent source count".into());
    }
    let mut shards = Vec::new();
    for (i, source) in sources.iter().enumerate() {
        let files = array(source, "shards")?;
        let info = array(&planned[i], "shards")?;
        let groups = keepers[i].as_array().ok_or("expected shard list")?;
        if files.len() != info.len() || files.len() != groups.len() {
            return Err("inconsistent shard count".into());
        }
        let mut packed = Vec::new();
        for (h, file) in files.iter().enumerate() {
            let raw_digest = field(file, "sha256")?;
            let keeper_digest = field(&info[h], "keeper_digest")?;
            // A shared filename or sid does not imply equal packed bytes. Both
            // the shard and its dedup selection must match before sharing.
            let prior = revision.and_then(|(base, _)| base.shards.get(i))
                .and_then(|s| s.get(h))
                .filter(|p| p.raw_digest == raw_digest && p.keeper_digest == keeper_digest);
            let shard = match prior {
                Some(p) => Arc::clone(p),
                None => {
                    let ids = groups[h].as_array().ok_or("expected keeper list")?;
                    let path = root.join(field(file, "path")?);
                    let tokens = pack(worker, &path, raw_digest, ids)?;
                    Arc::new(PackedShard {
                        raw_digest: raw_digest.to_owned(),
                        keeper_digest: keeper_digest.to_owned(),
                        tokens,
                    })
                }
            };
            if info[h].get("samples").and_then(Value::as_u64) != Some((shard.tokens.len() / 129) as u64) {
                return Err("sample count mismatch".into());
            }
            packed.push(shard);
        }
        shards.push(packed);
    }
    Ok(Some(Arc::new(Plan { id: id.to_owned(), shards })))
}

fn revision_plan(worker: &Worker, base: &Plan, requested: &str) -> Result<Option<Arc<Plan>>, String> {
    if requested.len() != 64 || !requested.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return Ok(None);
    }
    // B is loaded once, after a heartbeat or for the first request that needs
    // it. Requests for A neither take this lock nor wait for B's files.
    let mut slot = worker.revision.lock().unwrap();
    if slot.is_none() && Path::new(REVISION_ROOT).join("dataset.json").is_file() {
        *slot = load_plan(worker, Some((base, requested)))?;
    }
    Ok(slot.as_ref().filter(|p| p.id == requested).cloned())
}

fn capacity() -> Option<f64> {
    let stat = fs::read_to_string("/sys/fs/cgroup/cpu.max").ok()?;
    let mut words = stat.split_whitespace();
    let quota: f64 = words.next()?.parse().ok()?;
    let period: f64 = words.next()?.parse().ok()?;
    Some(quota / period)
}

/// Loads what the coordinator offers in the answer to a heartbeat: plan A, and B once it is published.
fn prepare(worker: &Worker, answer: &[u8]) {
    let Some(offer) = std::str::from_utf8(answer).ok().and_then(|text| json::parse(text).ok()) else { return };
    let current = worker.plan.read().unwrap().clone();
    let base = match current {
        Some(plan) => plan,
        None => {
            if offer.get("plan_id").is_none() { return; } // still being built
            let Ok(Some(plan)) = load_plan(worker, None) else { return };
            *worker.plan.write().unwrap() = Some(Arc::clone(&plan));
            plan
        }
    };
    if let Ok(id) = field(&offer, "revision_plan_id") {
        let _ = revision_plan(worker, &base, id); // The next heartbeat repeats what failed.
    }
}

/// Sends a heartbeat every second, and more often until the worker has a plan to serve.
fn register(worker: Arc<Worker>) {
    let mut loading: Option<thread::JoinHandle<()>> = None;
    loop {
        let body = format!(
            "{{\"id\":{},\"addr\":{},\"vocab_sha256\":{},\"normalization\":\"WNF-1\",\"manifest\":{},\"capacity\":{}}}",
            json::quote(&worker.node), json::quote(&worker.advertise), json::quote(&worker.vocab_digest),
            json::quote(&worker.manifest_digest), capacity().unwrap_or(1.0));
        match http::call(&worker.coord, "POST", "/v1/workers/register", &body, Duration::from_secs(2)) {
            // Packing a plan can take longer than the coordinator waits for a heartbeat.
            Ok((200, answer)) if loading.as_ref().map_or(true, |job| job.is_finished()) => {
                let worker = Arc::clone(&worker);
                loading = Some(thread::spawn(move || prepare(&worker, &answer)));
            }
            Ok((409, _)) => {
                *worker.plan.write().unwrap() = None;
                *worker.revision.lock().unwrap() = None;
            }
            _ => {}
        }
        let ready = worker.plan.read().unwrap().is_some();
        thread::sleep(Duration::from_millis(if ready { 1000 } else { 250 }));
    }
}

fn fetch(worker: &Worker, req: &Request) -> Response {
    let bad = || Response::error(400, "BAD_REQUEST", "expected plan and 1 to 64 decimal sample ids");
    let requested = match req.param("plan") { Some(s) if !s.is_empty() => s, _ => return bad() };
    let list = match req.param("sids") { Some(s) => s, None => return bad() };
    let ids: Vec<u64> = match list.split(',').map(|s| {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) { None } else { s.parse::<u64>().ok() }
    }).collect::<Option<Vec<_>>>() {
        Some(ids) if !ids.is_empty() && ids.len() <= 64 => ids,
        _ => return bad()
    };
    let base = match worker.plan.read().unwrap().as_ref().cloned() {
        Some(p) => p,
        None => {
            let mut r = Response::error(503, "NOT_READY", "current plan unavailable");
            r.headers.push(("Retry-After".into(), "1".into()));
            return r;
        }
    };
    let plan = if requested == base.id {
        base
    } else {
        match revision_plan(worker, &base, requested) {
            Ok(Some(p)) => p,
            Ok(None) => return Response::json(409, format!(
                "{{\"error\":\"PLAN_MISMATCH\",\"message\":\"wrong plan\",\"plan_id\":{}}}", json::quote(&base.id))),
            Err(_) => return Response::error(503, "NOT_READY", "revision unavailable")
                .with_header("Retry-After", "1"),
        }
    };
    let mut out = b"WSB2".to_vec();
    out.extend((ids.len() as u32).to_le_bytes());
    for &sid in &ids {
        let i = (sid >> 48) as usize;
        let h = ((sid >> 24) & 0xFFFFFF) as usize;
        let k = (sid & 0xFFFFFF) as usize;
        let row = plan.shards.get(i).and_then(|s| s.get(h)).and_then(|v| v.tokens.get(k*129..(k+1)*129));
        let tokens = match row {
            Some(x) => x,
            None => return Response::json(404, format!("{{\"error\":\"UNKNOWN_SAMPLE\",\"message\":\"unknown sample\",\"sid\":{}}}", sid)),
        };
        let start = out.len();
        out.extend(sid.to_le_bytes());
        out.extend(129u16.to_le_bytes());
        for v in tokens { out.extend(v.to_le_bytes()); }
        out.extend(shard::crc32(&out[start..]).to_le_bytes());
    }
    out.extend(b"WEND");
    out.extend(shard::crc32(&out).to_le_bytes());
    for sid in ids { worker.metrics.served((sid >> 48) as usize, 1); }
    Response::binary(200, "application/x-wren-samples", out).with_header("X-Wren-Plan", &plan.id)
}

fn route(worker: &Worker, request: &Request) -> Response {
    let response = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => Response::text(200, "ok\n"),
        ("GET", "/readyz") => {
            let ready = worker.plan.read().unwrap().is_some();
            Response::text(if ready {200} else {503}, if ready {"ok\n"} else {"building\n"})
        }
        ("GET", "/metrics") => Response::text(200, &worker.metrics.render()),
        ("GET", "/v1/fetch") => fetch(worker, request),
        ("POST", "/v1/tokenize") => {
            let norm = worker.normalizer.normalize(&request.body);
            let tokens: Vec<String> = worker.vocab.encode(norm.as_bytes()).iter().map(|t| t.to_string()).collect();
            Response::json(200, format!("{{\"normalized_hex\":{},\"tokens\":[{}],\"vocab_sha256\":{},\"normalization\":\"WNF-1\"}}",
                json::quote(&sha256::hex(norm.as_bytes())), tokens.join(","), json::quote(&worker.vocab_digest)))
        }
        _ => Response::error(404, "NOT_FOUND", "no such endpoint"),
    };
    worker.metrics.request(response.status);
    response
}

fn start() -> Result<(), String> {
    let (listen, advertise, node, root, coord, state, threads) = parse_args();
    fs::create_dir_all(state).map_err(|e| e.to_string())?;
    let raw = fs::read(root.join("dataset.json")).map_err(|e| e.to_string())?;
    let manifest = json::parse(std::str::from_utf8(&raw).map_err(|e| e.to_string())?)?;
    let tok = manifest.get("tokenizer").ok_or("missing tokenizer")?;
    let vocab = fs::read(root.join(field(tok, "vocab")?)).map_err(|e| e.to_string())?;
    let vocab_digest = sha256::hex(&sha256::digest(&vocab));
    if field(tok, "vocab_sha256")? != vocab_digest || field(tok, "normalization")? != "WNF-1" {
        return Err("tokenizer identity does not match vocabulary".into());
    }
    let mut names = Vec::new();
    for src in array(&manifest, "sources")? {
        names.push(field(src, "name")?.to_owned());
    }
    let worker = Arc::new(Worker { node, advertise, coord, root, threads: threads.clamp(1, 64),
        manifest_digest: sha256::hex(&sha256::digest(&raw)), vocab_digest,
        normalizer: normalize::Normalizer::builtin(),
        vocab: tokenizer::Vocab::parse(std::str::from_utf8(&vocab).map_err(|e| e.to_string())?)?,
        metrics: metrics::Metrics::new(names), plan: RwLock::new(None), revision: Mutex::new(None) });
    let listener = TcpListener::bind(listen).map_err(|e| e.to_string())?;
    let heartbeat = Arc::clone(&worker);
    thread::spawn(move || register(heartbeat));
    http::serve(listener, Arc::new(move |r: &Request| route(&worker, r)));
    Ok(())
}

fn main() {
    if let Err(error) = start() {
        eprintln!("wren-worker: {}", error);
        std::process::exit(1);
    }
}
