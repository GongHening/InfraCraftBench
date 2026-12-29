// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The engine's internal HTTP API (docs/architecture.md, "Engine protocol").

use std::collections::HashSet;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::ffi::Tokenizer;
use crate::http::{self, ReadError, Request};
use crate::json::{self, Obj, Value};
use crate::metrics::Metrics;
use crate::sched::{Command, Event, Sampling, Submission, RELEASE};

pub struct Shared {
    pub node: String,
    pub tx: Mutex<Sender<Command>>,
    pub tok: Arc<Mutex<Tokenizer>>,
    pub metrics: Arc<Metrics>,
    pub ready: AtomicBool,
    pub max_context: usize,
    pub pilot: bool,
    pub inflight: Mutex<HashSet<String>>,
}

impl Shared {
    fn send(&self, cmd: Command) -> bool {
        let tx = self.tx.lock().unwrap_or_else(|e| e.into_inner()).clone();
        tx.send(cmd).is_ok()
    }
}

fn error_body(code: &str, definite: bool, message: &str) -> String {
    let inner = Obj::new().str("code", code).boolean("definite", definite).str("message", message).finish();
    Obj::new().raw("error", &inner).finish()
}

pub fn handle(mut stream: TcpStream, shared: Arc<Shared>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let req = match http::read_request(&stream) {
        Ok(r) => r,
        Err(ReadError::Closed) => return,
        Err(ReadError::TooLarge) => {
            let _ = http::respond_json(&mut stream, 413, &error_body("payload_too_large", true, "body too large"));
            return;
        }
        Err(ReadError::Bad(why)) => {
            let _ = http::respond_json(&mut stream, 400, &error_body("bad_request", true, &why));
            return;
        }
        Err(ReadError::Io(_)) => return,
    };
    let _ = stream.set_read_timeout(None);
    let result = match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/healthz") => http::respond(&mut stream, 200, "text/plain", "ok"),
        ("GET", "/readyz") => {
            if shared.ready.load(Relaxed) {
                http::respond(&mut stream, 200, "text/plain", "ok")
            } else {
                http::respond(&mut stream, 503, "text/plain", "loading")
            }
        }
        ("GET", "/metrics") => http::respond(&mut stream, 200, "text/plain; version=0.0.4", &shared.metrics.render(&shared.node)),
        ("GET", "/v1/engine/state") => ask(&mut stream, &shared, |reply| Command::State(reply)),
        ("POST", "/v1/engine/flush") => ask(&mut stream, &shared, |reply| Command::Flush(reply)),
        ("POST", "/v1/engine/cancel") => cancel(&mut stream, &shared, &req),
        ("POST", "/v1/engine/generate") => generate(&mut stream, &shared, &req, false),
        ("POST", "/v1/engine/prefill") => {
            if shared.pilot {
                generate(&mut stream, &shared, &req, true)
            } else {
                http::respond_json(&mut stream, 501, &error_body("not_implemented", true, "prefill-only serving is disabled"))
            }
        }
        _ => http::respond_json(&mut stream, 404, &error_body("not_found", true, "unknown route")),
    };
    if let Err(e) = result {
        if e.kind() != std::io::ErrorKind::BrokenPipe && e.kind() != std::io::ErrorKind::ConnectionReset {
            eprintln!("engine: {} {}: {}", req.method, req.path, e);
        }
    }
}

fn ask<F: FnOnce(Sender<String>) -> Command>(stream: &mut TcpStream, shared: &Shared, make: F) -> std::io::Result<()> {
    let (reply, wait) = mpsc::channel();
    if !shared.send(make(reply)) {
        return http::respond_json(stream, 503, &error_body("stopped", true, "scheduler stopped"));
    }
    match wait.recv_timeout(Duration::from_secs(10)) {
        Ok(body) => http::respond_json(stream, 200, &body),
        Err(_) => http::respond_json(stream, 503, &error_body("timeout", false, "scheduler did not answer")),
    }
}

fn cancel(stream: &mut TcpStream, shared: &Shared, req: &Request) -> std::io::Result<()> {
    let id = match json::parse(&req.body) {
        Ok(v) => v.get("request_id").as_str().unwrap_or("").to_string(),
        Err(_) => String::new(),
    };
    if id.is_empty() {
        return http::respond_json(stream, 400, &error_body("invalid_request", true, "request_id required"));
    }
    shared.send(Command::Cancel(id));
    http::respond_json(stream, 200, "{\"cancelled\":true}")
}

fn parse_seed(v: &Value) -> Option<i64> {
    if let Some(s) = v.as_str() {
        return s.parse::<i64>().ok();
    }
    v.as_i64()
}

fn random_seed(id: &str) -> i64 {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0);
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ nanos;
    for b in id.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h as i64
}

struct Parsed {
    id: String,
    messages: Vec<(String, String)>,
    sampling: Sampling,
}

fn parse_request(body: &[u8]) -> Result<Parsed, String> {
    let v = json::parse(body).map_err(|e| e.0)?;
    if !v.is_object() {
        return Err("body must be an object".into());
    }
    let id = v.get("request_id").as_str().unwrap_or("").to_string();
    if id.is_empty() || id.len() > 64 {
        return Err("request_id".into());
    }
    let model = v.get("model").as_str().unwrap_or("");
    if model != RELEASE {
        return Err("model".into());
    }
    let mut messages = Vec::new();
    for m in v.get("messages").as_array() {
        let role = m.get("role").as_str().ok_or("role")?;
        let content = m.get("content").as_str().ok_or("content")?;
        messages.push((role.to_string(), content.to_string()));
    }
    if messages.is_empty() {
        return Err("messages".into());
    }
    let max_tokens = v.get("max_tokens").as_u64().unwrap_or(256) as usize;
    if max_tokens == 0 || max_tokens > 4096 {
        return Err("max_tokens".into());
    }
    let temperature = v.get("temperature").as_f64().unwrap_or(0.0);
    let top_p = v.get("top_p").as_f64().unwrap_or(1.0);
    if !(0.0..=2.0).contains(&temperature) || !(top_p > 0.0 && top_p <= 1.0) {
        return Err("sampling".into());
    }
    let seed_value = v.get("seed");
    let seed = if seed_value.is_null() {
        if temperature > 0.0 {
            random_seed(&id)
        } else {
            0
        }
    } else {
        parse_seed(seed_value).ok_or("seed")?
    };
    let stop: Vec<String> = v.get("stop").as_array().iter().filter_map(|s| s.as_str().map(|x| x.to_string())).collect();
    Ok(Parsed {
        id,
        messages,
        sampling: Sampling {
            temperature: temperature as f32,
            top_p: top_p as f32,
            seed: seed as u64,
            seed_signed: seed,
            max_tokens,
            stop,
        },
    })
}

fn event_line(id: &str, node: &str, ev: &Event) -> (String, bool) {
    match ev {
        Event::Start { prompt_tokens } => (
            Obj::new().str("kind", "start").str("request_id", id).num("prompt_tokens", prompt_tokens).str("release", RELEASE).str("node", node).finish(),
            false,
        ),
        Event::Token { index, token, text } => {
            (Obj::new().str("kind", "token").num("index", index).num("token_id", token).str("text", text).finish(), false)
        }
        Event::Done { finish, prompt_tokens, completion_tokens } => (
            Obj::new()
                .str("kind", "done")
                .str("finish_reason", finish)
                .num("prompt_tokens", prompt_tokens)
                .num("completion_tokens", completion_tokens)
                .finish(),
            true,
        ),
        Event::Error { code, definite, message } => {
            (Obj::new().str("kind", "error").str("code", code).boolean("definite", *definite).str("message", message).finish(), true)
        }
        Event::Handoff { json } => (Obj::new().str("kind", "handoff").raw("handoff", json).finish(), false),
    }
}

fn generate(stream: &mut TcpStream, shared: &Shared, req: &Request, handoff: bool) -> std::io::Result<()> {
    if !shared.ready.load(Relaxed) {
        return http::respond_json(stream, 503, &error_body("not_ready", true, "model loading"));
    }
    let parsed = match parse_request(&req.body) {
        Ok(p) => p,
        Err(why) => return http::respond_json(stream, 400, &error_body("invalid_request", true, &why)),
    };
    let prompt = {
        let tok = shared.tok.lock().unwrap_or_else(|e| e.into_inner());
        tok.encode_chat(&parsed.messages, shared.max_context + 1)
    };
    let prompt = match prompt {
        Some(p) => p,
        None => return http::respond_json(stream, 400, &error_body("invalid_messages", true, "unknown role")),
    };
    if prompt.len() + parsed.sampling.max_tokens > shared.max_context {
        return http::respond_json(stream, 400, &error_body("context_length_exceeded", true, "prompt and max_tokens exceed the context"));
    }
    {
        let mut inflight = shared.inflight.lock().unwrap_or_else(|e| e.into_inner());
        if !inflight.insert(parsed.id.clone()) {
            return http::respond_json(stream, 409, &error_body("request_in_progress", true, "request id in flight"));
        }
    }
    let id = parsed.id.clone();
    let result = run_stream(stream, shared, parsed, prompt, handoff);
    shared.inflight.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
    result
}

fn run_stream(stream: &mut TcpStream, shared: &Shared, parsed: Parsed, prompt: Vec<u32>, handoff: bool) -> std::io::Result<()> {
    let (events, rx) = mpsc::channel();
    let id = parsed.id.clone();
    let sub = Submission { id: parsed.id, prompt, sampling: parsed.sampling, events, arrived: Instant::now(), handoff };
    if !shared.send(Command::Submit(sub)) {
        return http::respond_json(stream, 503, &error_body("stopped", true, "scheduler stopped"));
    }
    shared.metrics.requests.fetch_add(1, Relaxed);
    // Nothing is written before the first event: a request that fails before admission is
    // answered with a plain error status, so the gateway can tell it from a broken stream.
    let first = match rx.recv() {
        Ok(ev) => ev,
        Err(_) => return http::respond_json(stream, 503, &error_body("stopped", true, "scheduler stopped")),
    };
    if let Event::Error { code, definite, message } = &first {
        let status = if *code == "overloaded" { 503 } else { 500 };
        return http::respond_json(stream, status, &error_body(code, *definite, message));
    }
    http::start_stream(stream)?;
    let (line, mut done) = event_line(&id, &shared.node, &first);
    http::write_line(stream, &line)?;
    while !done {
        let ev = match rx.recv() {
            Ok(ev) => ev,
            Err(_) => break,
        };
        let (line, end) = event_line(&id, &shared.node, &ev);
        done = end;
        http::write_line(stream, &line)?;
    }
    Ok(())
}
