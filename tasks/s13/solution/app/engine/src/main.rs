// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! halyard-engine: one process per replica, driving the node's SimAccel device.

mod catalog;
mod ffi;
mod hash;
mod http;
mod json;
mod prefix_cache;
mod protocol;
mod scheduler;

use std::io::{self, ErrorKind, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::{env, fs, thread};

use catalog::Release;
use json::quote;
use prefix_cache::Feed;
use protocol::{Event, Job};
use scheduler::{fail, Command, Counters, Scheduler, Settings, Shared};

fn required(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| fail(&format!("{name} is not set")))
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn number(name: &str, default: usize) -> usize {
    env::var(name).ok().and_then(|text| text.parse().ok()).unwrap_or(default)
}

/// Executes a request and streams its events. An error before the first token is a plain response.
fn generate(stream: &mut TcpStream, req: &http::Request, commands: &Sender<Command>, shared: &Shared)
    -> io::Result<()> {
    let (sender, events) = mpsc::channel();
    let job = if shared.ready.load(Ordering::SeqCst) {
        Job::parse(&req.body, &shared.releases, sender)
    } else {
        Err(Event::refusal(409, "release_unavailable"))
    };
    let mut event = match job {
        Ok(job) => {
            let _ = commands.send(Command::Generate(job));
            events.recv().unwrap_or(Event::Error { status: 503, code: "stopped", definite: false })
        }
        Err(refusal) => refusal,
    };
    if let Event::Error { status, .. } = event {
        return http::respond_json(stream, status, &event.line());
    }
    http::start_stream(stream)?;
    loop {
        stream.write_all(event.line().as_bytes())?;
        if event.is_last() {
            return Ok(());
        }
        let Ok(next) = events.recv() else { return Ok(()) };
        event = next;
    }
}

fn digest(stream: &mut TcpStream, req: &http::Request, shared: &Shared) -> io::Result<()> {
    let incarnation = req.query.get("incarnation").map_or("", String::as_str);
    let cursor = req.query.get("cursor").and_then(|text| text.parse().ok()).unwrap_or(0);
    let body = shared.feed.lock().unwrap().since(incarnation, cursor);
    http::respond_json(stream, 200, &body)
}

fn metrics(stream: &mut TcpStream, shared: &Shared) -> io::Result<()> {
    let c: Counters = shared.counters.lock().unwrap().clone();
    let resident = shared.resident.lock().unwrap().clone();
    let mut text = String::new();
    for (name, kind, value) in [
        ("requests_total", "counter", c.requests),
        ("errors_total", "counter", c.errors),
        ("prompt_tokens_total", "counter", c.prompt_tokens),
        ("cache_hit_tokens_total", "counter", c.cache_hit_tokens),
        ("completion_tokens_total", "counter", c.completion_tokens),
        ("steps_total", "counter", c.steps),
        ("kv_blocks_total", "gauge", u64::from(c.kv_blocks_total)),
    ] {
        text += &format!("# TYPE halyard_engine_{name} {kind}\nhalyard_engine_{name} {value}\n");
    }
    let gauges = [("resident_release", 1), ("cached_blocks", c.cached_blocks), ("running_sequences", c.running)];
    for (name, value) in gauges {
        text += &format!("# TYPE halyard_engine_{name} gauge\n");
        for release in &shared.releases {
            let value = if release.id == resident { value } else { 0 };
            text += &format!("halyard_engine_{name}{{release={}}} {value}\n", quote(&release.id));
        }
    }
    http::respond(stream, 200, "text/plain; version=0.0.4", text.as_bytes())
}

/// Changes the release and answers when it serves.
fn reload(stream: &mut TcpStream, req: &http::Request, commands: &Sender<Command>, shared: &Shared)
    -> io::Result<()> {
    let body = json::parse(&req.body).unwrap_or(json::Value::Null);
    let id = body.get("release").as_str().unwrap_or("");
    let Some(release) = shared.releases.iter().find(|release| release.id == id) else {
        return http::respond_json(stream, 400, r#"{"error":"unknown release"}"#);
    };
    let (reply, result) = mpsc::channel();
    let _ = commands.send(Command::Reload { release: release.clone(), reply });
    match result.recv() {
        Ok(Ok(serving)) => http::respond_json(stream, 200, &format!(r#"{{"release":{}}}"#, quote(&serving))),
        Ok(Err(message)) => http::respond_json(stream, 500, &format!(r#"{{"error":{}}}"#, quote(&message))),
        Err(_) => http::respond_json(stream, 503, r#"{"error":"the engine stops"}"#),
    }
}

fn serve(mut stream: TcpStream, commands: &Sender<Command>, shared: &Shared) {
    let _ = stream.set_nodelay(true); // A token must not wait until the one before has been acknowledged.
    let req = match http::read_request(&stream) {
        Ok(req) => req,
        Err(_) => {
            let _ = http::respond_json(&mut stream, 400, r#"{"error":"bad request"}"#);
            return;
        }
    };
    let result = match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/v1/generate") => generate(&mut stream, &req, commands, shared),
        ("POST", "/admin/v1/reload") => reload(&mut stream, &req, commands, shared),
        ("GET", "/internal/v1/cache/digest") => digest(&mut stream, &req, shared),
        ("GET", "/metrics") => metrics(&mut stream, shared),
        ("GET", "/healthz") => http::respond(&mut stream, 200, "text/plain", b"ok"),
        ("GET", "/readyz") => {
            let (status, text) = if shared.ready.load(Ordering::SeqCst) { (200, "ready") } else { (503, "loading") };
            http::respond(&mut stream, status, "text/plain", text.as_bytes())
        }
        _ => http::respond_json(&mut stream, 404, r#"{"error":"not found"}"#),
    };
    match result {
        Err(e) if !matches!(e.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset) => {
            eprintln!("halyard-engine: {} {}: {}", req.method, req.path, e);
        }
        _ => {}
    }
}

fn main() {
    let catalog = fs::read(var("HALYARD_CATALOG", ".halyard-build/catalog/release-catalog.json"))
        .unwrap_or_else(|e| fail(&format!("release catalog: {e}")));
    let releases = catalog::parse(&catalog).unwrap_or_else(|e| fail(&format!("release catalog: {e}")));
    let releases: Vec<Arc<Release>> = releases.into_iter().map(Arc::new).collect();
    let settings = Settings {
        weights_root: required("HALYARD_WEIGHTS_ROOT"),
        release_file: Path::new(&required("IDD_DATA_DIR")).join("halyard-release"),
        max_running: number("HALYARD_MAX_RUNNING", 24),
        prefill_chunk: number("HALYARD_PREFILL_CHUNK", 512),
    };
    // The last release that the controller has chosen, or the first one of the deployment.
    let id = fs::read_to_string(&settings.release_file).unwrap_or_else(|_| required("HALYARD_RELEASE"));
    let release = match releases.iter().find(|release| release.id == id) {
        Some(release) => release.clone(),
        None => fail(&format!("the catalog has no release {id}")),
    };
    let merges = var("HALYARD_SIMTOK_MERGES", "/opt/infracraftbench/share/simtok-v0.merges");
    let tokenizer = ffi::Tokenizer::load(&merges).unwrap_or_else(|| fail(&format!("no vocabulary in {merges}")));
    let socket = required("HALYARD_DEVICE_SOCKET");
    let deadline = number("HALYARD_STEP_DEADLINE_MS", 10000) as u32;
    let device = ffi::Device::open(&socket, deadline).unwrap_or_else(|| fail(&format!("no device at {socket}")));

    // The listener comes first, so that health checks see the process while the model loads.
    let listen = var("HALYARD_LISTEN", "0.0.0.0:8100");
    let listener = TcpListener::bind(&listen).unwrap_or_else(|e| fail(&format!("listen on {listen}: {e}")));
    let shared = Arc::new(Shared {
        releases,
        ready: AtomicBool::new(false),
        resident: Mutex::new(String::new()),
        counters: Mutex::new(Counters::default()),
        feed: Arc::new(Mutex::new(Feed::new())),
    });
    let (commands, received) = mpsc::channel();
    let state = shared.clone();
    thread::spawn(move || match Scheduler::start(device, tokenizer, state, settings, release) {
        Ok(scheduler) => scheduler.run(received),
        Err(e) => fail(&format!("start: {e}")),
    });
    for connection in listener.incoming() {
        match connection {
            Ok(stream) => {
                let (commands, shared) = (commands.clone(), shared.clone());
                thread::spawn(move || serve(stream, &commands, &shared));
            }
            Err(e) => eprintln!("halyard-engine: accept: {e}"),
        }
    }
}
