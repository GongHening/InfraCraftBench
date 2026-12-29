// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! halyard-engine: one process per replica, driving the node's SimAccel device.

mod ffi;
mod hash;
mod http;
mod json;
mod prefix_cache;
mod scheduler;
mod template;

use std::collections::HashMap;
use std::env;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use scheduler::{error_line, Command, Counters, Job, Scheduler, Settings, Shared};

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn number(name: &str, default: usize) -> usize {
    env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// "v1:support-r5,v2:support-r6" -> version -> (lora_id, lora_version)
fn parse_adapters(text: &str) -> HashMap<String, (String, String)> {
    let mut out = HashMap::new();
    for item in text.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((version, release)) = item.split_once(':') {
            if let Some((name, lora_version)) = release.rsplit_once('-') {
                out.insert(version.to_string(), (name.to_string(), lora_version.to_string()));
            }
        }
    }
    out
}

fn valid_tag(tag: &str) -> bool {
    !tag.is_empty()
        && tag.len() <= 64
        && tag.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:/@=+-".contains(&b))
}

fn status_of(line: &str) -> u16 {
    json::parse(line.as_bytes()).ok().and_then(|v| v.get("status").as_u64()).map(|s| s as u16).unwrap_or(503)
}

fn generate(stream: &mut TcpStream, req: &http::Request, tx: &Sender<Command>) -> std::io::Result<()> {
    let body = match json::parse(&req.body) {
        Ok(v) => v,
        Err(_) => return http::respond_json(stream, 400, &error_line(400, "invalid_request", true)),
    };
    let tag = req
        .header("x-idd-request-id")
        .map(str::to_string)
        .or_else(|| body.get("request_id").as_str().map(str::to_string))
        .unwrap_or_default();
    if !valid_tag(&tag) {
        return http::respond_json(stream, 400, &error_line(400, "invalid_request", true));
    }
    let (events_tx, events_rx) = mpsc::channel();
    if tx.send(Command::Generate(Job { tag, body, events: events_tx })).is_err() {
        return http::respond_json(stream, 503, &error_line(503, "stopped", true));
    }
    let first = match events_rx.recv() {
        Ok(line) => line,
        Err(_) => return http::respond_json(stream, 503, &error_line(503, "stopped", false)),
    };
    if first.contains("\"kind\":\"error\"") {
        return http::respond_json(stream, status_of(&first), &first);
    }
    http::start_stream(stream)?;
    writeln!(stream, "{}", first)?;
    stream.flush()?;
    for line in events_rx {
        writeln!(stream, "{}", line)?;
        stream.flush()?;
        if line.contains("\"kind\":\"done\"") || line.contains("\"kind\":\"error\"") {
            break;
        }
    }
    Ok(())
}

fn quote_hash(hash:&[u8;32])->String {
 let mut text=String::with_capacity(66);text.push('"');
 for byte in hash{use std::fmt::Write;write!(&mut text,"{byte:02x}").unwrap()}
 text.push('"');text
}
fn digest(stream: &mut TcpStream, req: &http::Request, shared: &Shared) -> std::io::Result<()> {
    let cursor: usize = req.query.get("cursor").and_then(|v| v.parse().ok()).unwrap_or(0);
    let feed = shared.feed.lock().unwrap();
    let reset=req.query.get("incarnation")!=Some(&feed.incarnation) || cursor as u64!=feed.revision;
    let stored:Vec<String>=if reset {feed.hashes.iter().map(|h|quote_hash(h)).collect()}else{Vec::new()};
    let body=format!("{{\"protocol\":\"hyd/2\",\"incarnation\":{},\"cursor\":{},\"reset\":{},\"stored\":[{}],\"removed\":[]}}",
                     json::quote(&feed.incarnation),feed.revision,reset,stored.join(","));
    drop(feed);
    http::respond_json(stream, 200, &body)
}

fn metrics(stream: &mut TcpStream, shared: &Shared) -> std::io::Result<()> {
    let c: Counters = shared.counters.lock().unwrap().clone();
    let release = shared.release.lock().unwrap().clone();
    let text = format!(
        "# TYPE halyard_engine_requests_total counter\nhalyard_engine_requests_total {}\n\
         # TYPE halyard_engine_errors_total counter\nhalyard_engine_errors_total {}\n\
         # TYPE halyard_engine_prompt_tokens_total counter\nhalyard_engine_prompt_tokens_total {}\n\
         # TYPE halyard_engine_cache_hit_tokens_total counter\nhalyard_engine_cache_hit_tokens_total {}\n\
         # TYPE halyard_engine_completion_tokens_total counter\nhalyard_engine_completion_tokens_total {}\n\
         # TYPE halyard_engine_running_sequences gauge\nhalyard_engine_running_sequences {}\n\
         # TYPE halyard_engine_cached_blocks gauge\nhalyard_engine_cached_blocks {}\n\
         # TYPE halyard_engine_kv_blocks_total gauge\nhalyard_engine_kv_blocks_total {}\n\
         # TYPE halyard_engine_steps_total counter\nhalyard_engine_steps_total {}\n\
         # TYPE halyard_engine_model_info gauge\nhalyard_engine_model_info{{model={}}} 1\n",
        c.requests, c.errors, c.prompt_tokens, c.cache_hit_tokens, c.completion_tokens, c.running,
        c.cached_blocks, c.kv_blocks_total, c.steps, json::quote(&release));
    let mut text=text;
    for name in &shared.releases{
      let loaded=*name==release;
      text.push_str(&format!("halyard_engine_resident_release{{release={}}} {}\n",json::quote(name),u8::from(loaded)));
      text.push_str(&format!("halyard_engine_cached_blocks{{release={}}} {}\n",json::quote(name),if loaded{c.cached_blocks}else{0}));
      text.push_str(&format!("halyard_engine_running_sequences{{release={}}} {}\n",json::quote(name),if loaded{c.running}else{0}));
    }
    http::respond(stream, 200, "text/plain; version=0.0.4", &[], text.as_bytes())
}

fn reload(stream: &mut TcpStream, req: &http::Request, tx: &Sender<Command>) -> std::io::Result<()> {
    let version = json::parse(&req.body).ok().and_then(|v| v.get("release").as_str().map(str::to_string));
    let version = match version {
        Some(v) if !v.is_empty() => v,
        _ => return http::respond_json(stream, 400, "{\"error\":\"release required\"}"),
    };
    let (reply_tx, reply_rx) = mpsc::channel();
    if tx.send(Command::Reload { version, reply: reply_tx }).is_err() {
        return http::respond_json(stream, 503, "{\"error\":\"scheduler stopped\"}");
    }
    match reply_rx.recv_timeout(Duration::from_secs(300)) {
        Ok(Ok(release)) => http::respond_json(stream, 200, &format!("{{\"release\":{}}}", json::quote(&release))),
        Ok(Err(message)) => http::respond_json(stream, 500, &format!("{{\"error\":{}}}", json::quote(&message))),
        Err(_) => http::respond_json(stream, 504, "{\"error\":\"reload timed out\"}"),
    }
}

fn serve(mut stream: TcpStream, tx: Sender<Command>, shared: Arc<Shared>) {
    let req = match http::read_request(&stream) {
        Ok(r) => r,
        Err(_) => {
            let _ = http::respond_json(&mut stream, 400, "{\"error\":\"bad request\"}");
            return;
        }
    };
    let result = match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/v1/generate") => generate(&mut stream, &req, &tx),
        ("GET", "/internal/v1/cache/digest") => digest(&mut stream, &req, &shared),
        ("GET", "/metrics") => metrics(&mut stream, &shared),
        ("POST", "/admin/v1/reload") => reload(&mut stream, &req, &tx),
        ("GET", "/healthz") => http::respond(&mut stream, 200, "text/plain", &[], b"ok"),
        ("GET", "/readyz") => {
            if shared.ready.load(Ordering::SeqCst) {
                http::respond(&mut stream, 200, "text/plain", &[], b"ready")
            } else {
                http::respond(&mut stream, 503, "text/plain", &[], b"loading")
            }
        }
        _ => http::respond_json(&mut stream, 404, "{\"error\":\"not found\"}"),
    };
    if let Err(e) = result {
        if e.kind() != std::io::ErrorKind::BrokenPipe && e.kind() != std::io::ErrorKind::ConnectionReset {
            eprintln!("halyard-engine: {} {}: {}", req.method, req.path, e);
        }
    }
}

fn main() {
    let socket = env::var("HALYARD_DEVICE_SOCKET").expect("HALYARD_DEVICE_SOCKET is required");
    let data_dir = var("IDD_DATA_DIR", "/data");
    let catalog=json::parse(&std::fs::read(var("HALYARD_CATALOG",".halyard-build/catalog/release-catalog.json")).expect("release catalog")).expect("catalog JSON");
    let releases=catalog.get("releases").as_array().iter().map(|v|v.get("release").as_str().unwrap().to_string()).collect();
    let desired=std::path::PathBuf::from(&data_dir).join("halyard-release");
    let version=std::fs::read_to_string(&desired).unwrap_or_else(|_|var("HALYARD_RELEASE","v1")).trim().to_owned();
    let settings = Settings { catalog, desired,
        model_id: var("HALYARD_MODEL_ID", "sim-7b"),
        version,
        weights_root: var("HALYARD_WEIGHTS_ROOT", &format!("{}/weights", data_dir)),
        adapters: parse_adapters(&var("HALYARD_ADAPTERS", "")),
        max_running: number("HALYARD_MAX_RUNNING", 24),
        prefill_chunk: number("HALYARD_PREFILL_CHUNK", 512),
    };
    let tokenizer = ffi::Tokenizer::load(&var("HALYARD_SIMTOK_MERGES", "/opt/infracraftbench/share/simtok-v0.merges"))
        .expect("simtok vocabulary");
    let tokenizer = Arc::new(tokenizer);
    let device = ffi::Device::open(&socket, number("HALYARD_STEP_DEADLINE_MS", 10000) as u32).expect("SimAccel device");
    let shared = Arc::new(Shared {
        ready: AtomicBool::new(false),
        release: Mutex::new(String::new()),
        counters: Mutex::new(Counters::default()),
        feed: Arc::new(Mutex::new(prefix_cache::Feed::new())),
        releases,
    });
    let listen = var("HALYARD_LISTEN", "0.0.0.0:8100");
    // Listen first so that health checks see the process while the model loads.
    let listener = TcpListener::bind(&listen).expect("bind engine listener");
    let (tx, rx) = mpsc::channel();
    let scheduler_shared = shared.clone();
    thread::Builder::new()
        .name("scheduler".into())
        .spawn(move || match Scheduler::start(device, tokenizer, scheduler_shared, settings) {
            Ok(s) => s.run(rx),
            Err(e) => {
                eprintln!("halyard-engine: start-up failed: {}", e);
                std::process::exit(3);
            }
        })
        .expect("scheduler thread");
    eprintln!("halyard-engine: listening on {}", listen);
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let tx = tx.clone();
                let shared = shared.clone();
                thread::spawn(move || serve(stream, tx, shared));
            }
            Err(e) => eprintln!("halyard-engine: accept: {}", e),
        }
    }
}
