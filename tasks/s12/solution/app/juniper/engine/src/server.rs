// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! HTTP surface of the engine: the private generate API used by the router, health, state, usage
//! and metrics.

use crate::adapters::release_name;
use crate::http::{self, Request};
use crate::json::{self, Value};
use crate::metrics;
use crate::scheduler::{Event, Job, Shared};
use std::io::{self, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn error_body(code: &str, message: &str) -> String {
    json::obj(vec![("error", json::obj(vec![("code", json::s(code)), ("message", json::s(message))]))]).to_json()
}

fn reject(stream: &mut TcpStream, status: u16, code: &str, message: &str, definite: bool) -> io::Result<()> {
    let body = error_body(code, message);
    let mut extra: Vec<(&str, String)> = Vec::new();
    if definite {
        extra.push(("X-Juniper-Definite", "true".to_string()));
    }
    http::respond(stream, status, "application/json", &extra, body.as_bytes())
}

fn tag_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"._:/@=+-".contains(&byte)
}

fn write_line(stream: &mut TcpStream, line: &str) -> io::Result<()> {
    stream.write_all(line.as_bytes())?;
    stream.write_all(b"\n")?;
    stream.flush()
}

fn optional_text(value: &Option<String>) -> Value {
    match value {
        Some(text) => json::s(text),
        None => Value::Null,
    }
}

pub fn serve(mut stream: TcpStream, jobs: Sender<Job>, shared: Arc<Shared>) -> io::Result<()> {
    let arrived = Instant::now();
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let request = match http::read_request(&stream) {
        Ok(request) => request,
        Err(error) => return reject(&mut stream, 400, "invalid_request", &error.to_string(), true),
    };
    let route = (request.method.clone(), request.path.clone());
    match (route.0.as_str(), route.1.as_str()) {
        ("GET", "/healthz") => http::respond(&mut stream, 200, "text/plain", &[], b"ok"),
        ("GET", "/readyz") => {
            if shared.ready.load(Ordering::SeqCst) {
                http::respond(&mut stream, 200, "application/json", &[], b"{\"ready\":true}")
            } else {
                http::respond(&mut stream, 503, "application/json", &[], b"{\"ready\":false}")
            }
        }
        ("GET", "/metrics") => {
            let body = metrics::render(&shared);
            http::respond(&mut stream, 200, "text/plain; version=0.0.4", &[], body.as_bytes())
        }
        ("GET", "/v1/state") => {
            let body = state(&shared);
            http::respond(&mut stream, 200, "application/json", &[], body.as_bytes())
        }
        ("GET", "/internal/device-usage") => {
            let expected = std::env::var("JUNIPER_USAGE_TOKEN").ok().map(|value| format!("Bearer {value}"));
            if expected.is_none() || request.header("authorization") != expected.as_deref() {
                return reject(&mut stream, 404, "not_found", "no such route", false);
            }
            let body = {
                let usage = shared.device_usage.lock().unwrap();
                let Some(usage) = usage.as_ref() else {
                    return reject(&mut stream, 503, "overloaded", "usage is starting", true);
                };
                usage.to_json()
            };
            http::respond(&mut stream, 200, "application/json", &[], body.as_bytes())
        }
        ("GET", "/v1/usage") => {
            let body = shared.usage.lock().unwrap().to_json();
            http::respond(&mut stream, 200, "application/json", &[], body.as_bytes())
        }
        ("POST", "/v1/generate") => generate(stream, request, jobs, shared, arrived),
        _ => reject(&mut stream, 404, "not_found", "no such route", false),
    }
}

/// Engine view for operators and the router: adapters and slot capacity.
fn state(shared: &Shared) -> String {
    let limits = *shared.limits.lock().unwrap();
    let table = shared.adapters.lock().unwrap();
    let adapters: Vec<Value> = table
        .adapters
        .iter()
        .map(|adapter| {
            json::obj(vec![
                ("name", json::s(&adapter.name)),
                ("release", json::s(&adapter.release)),
                ("loaded", Value::Bool(adapter.handle != 0)),
            ])
        })
        .collect();
    let cached = std::env::var_os("IDD_DATA_DIR")
        .and_then(|path| std::fs::read_dir(std::path::Path::new(&path).join("juniper/adapters")).ok())
        .into_iter().flatten().filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| json::s(&entry.file_name().to_string_lossy())).collect();
    json::obj(vec![
        ("node", json::s(&shared.node)),
        ("ready", Value::Bool(shared.ready.load(Ordering::SeqCst))),
        ("slots_total", json::n(limits.max_loras)),
        (
            "slots_free",
            json::n(metrics::adapter_capacity(limits.hbm_bytes, limits.kv_blocks_total, limits.kv_block_bytes)),
        ),
        ("adapter_bytes", json::n(16u64 * 1024 * 1024)),
        ("adapters", Value::Arr(adapters)),
        ("cached", Value::Arr(cached)),
        ("cold_blocked", Value::Bool(
            shared.protects_residency() && table.resident() >= limits.max_loras as usize
        )),
        ("queued", json::n(shared.queued.load(Ordering::SeqCst))),
        ("running", json::n(shared.running.load(Ordering::SeqCst))),
        ("step_ratio_percent", json::n(shared.step_slow.load(Ordering::Relaxed))),
    ])
    .to_json()
}

fn generate(
    mut stream: TcpStream, request: Request, jobs: Sender<Job>, shared: Arc<Shared>, arrived: Instant,
) -> io::Result<()> {
    if !shared.ready.load(Ordering::SeqCst) {
        return reject(&mut stream, 503, "overloaded", "engine is starting", true);
    }
    let tag = request.header("x-juniper-request-id").unwrap_or("").to_string();
    if tag.is_empty() || tag.len() > 64 || !tag.bytes().all(tag_byte) {
        return reject(&mut stream, 400, "invalid_request", "missing or invalid request id", true);
    }
    let body = match json::parse(&request.body) {
        Ok(value) => value,
        Err(error) => return reject(&mut stream, 400, "invalid_request", &error, true),
    };
    let mut messages: Vec<(String, String)> = Vec::new();
    for message in body.get("messages").as_array() {
        let role = message.get("role").as_str().unwrap_or("").to_string();
        let content = message.get("content").as_str().unwrap_or("").to_string();
        if content.contains('\0') {
            return reject(&mut stream, 400, "invalid_request", "NUL in message content", true);
        }
        messages.push((role, content));
    }
    if messages.is_empty() {
        return reject(&mut stream, 400, "invalid_request", "no messages", true);
    }
    let max_tokens = body.get("max_tokens").as_u64().unwrap_or(128).clamp(1, 4096) as u32;
    let temperature = body.get("temperature").as_f64().unwrap_or(0.0) as f32;
    let top_p = body.get("top_p").as_f64().unwrap_or(1.0) as f32;
    let seed = body.get("seed").as_i64().unwrap_or(0) as u64;
    let tenant = body.get("tenant").as_str().unwrap_or("").to_string();

    // The router forwards the adapter name the client used; the engine binds it to one of its
    // resident releases. Without an explicit version the registry's `latest` decides.
    let mut adapter_name: Option<String> = None;
    let mut version: Option<u32> = None;
    let mut release: Option<String> = None;
    if let Some(name) = body.get("adapter").as_str() {
        let resolved = match body.get("adapter_version").as_u64() {
            Some(explicit) => u32::try_from(explicit).ok(),
            None => shared.resolver.lock().unwrap().latest(name),
        };
        let chosen = match resolved {
            Some(chosen) => chosen,
            None => return reject(&mut stream, 404, "adapter_not_found", "unknown adapter", true),
        };
        release = Some(body.get("adapter_release").as_str()
            .map(str::to_owned).unwrap_or_else(|| release_name(name, chosen)));
        adapter_name = Some(name.to_string());
        version = Some(chosen);
    }

    let reservation = match release.as_deref().map(|release| shared.reserve(release, arrived)).transpose() {
        Ok(reservation) => reservation,
        Err(()) => return reject(&mut stream, 503, "overloaded", "adapter no longer resident on this engine", true),
    };
    let cancelled = Arc::new(AtomicBool::new(false));
    let (reply, events) = mpsc::channel::<Event>();
    let job = Job {
        tag,
        tenant,
        usage_id: body.get("usage_id").as_str().map(str::to_owned),
        adapter: adapter_name.clone(),
        version,
        release: release.clone(),
        lora: 0,
        messages,
        max_tokens,
        temperature,
        top_p,
        seed,
        reply,
        cancelled: cancelled.clone(),
        admitted: arrived,
        pin_only: false,
        interactive: body.get("stream").as_bool() == Some(true) && max_tokens <= 8,
        _reservation: reservation,
    };
    shared.queued.fetch_add(1, Ordering::SeqCst);
    if jobs.send(job).is_err() {
        shared.queued.fetch_sub(1, Ordering::SeqCst);
        return reject(&mut stream, 503, "overloaded", "scheduler stopped", true);
    }
    let first = match events.recv() {
        Ok(event) => event,
        Err(_) => return reject(&mut stream, 500, "internal", "scheduler dropped the request", false),
    };
    match first {
        Event::Start { prompt_tokens, cold } => {
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\nX-Juniper-Adapter-Cold: {cold}\r\n\r\n")?;
            let line = json::obj(vec![
                ("kind", json::s("start")),
                ("prompt_tokens", json::n(prompt_tokens)),
                ("adapter", optional_text(&adapter_name)),
                ("version", match version {
                    Some(number) => json::n(number),
                    None => Value::Null,
                }),
                ("release", optional_text(&release)),
            ])
            .to_json();
            if write_line(&mut stream, &line).is_err() {
                cancelled.store(true, Ordering::SeqCst);
                return Ok(());
            }
        }
        Event::Error { status, code, definite } => {
            return reject(&mut stream, status, &code, "request failed before it started", definite);
        }
        _ => return reject(&mut stream, 500, "internal", "unexpected scheduler event", false),
    }
    for event in events.iter() {
        let (line, last) = match event {
            Event::Token { index, token, text } => (
                json::obj(vec![
                    ("kind", json::s("token")),
                    ("index", json::n(index)),
                    ("token_id", json::n(token)),
                    ("content", json::s(&text)),
                ])
                .to_json(),
                false,
            ),
            Event::Done { finish, prompt_tokens, completion_tokens } => (
                json::obj(vec![
                    ("kind", json::s("done")),
                    ("finish_reason", json::s(finish)),
                    ("prompt_tokens", json::n(prompt_tokens)),
                    ("completion_tokens", json::n(completion_tokens)),
                ])
                .to_json(),
                true,
            ),
            Event::Error { status, code, definite } => (
                json::obj(vec![
                    ("kind", json::s("error")),
                    ("status", json::n(status)),
                    ("code", json::s(&code)),
                    ("definite", Value::Bool(definite)),
                ])
                .to_json(),
                true,
            ),
            Event::Start { .. } => continue,
        };
        if write_line(&mut stream, &line).is_err() {
            cancelled.store(true, Ordering::SeqCst);
            return Ok(());
        }
        if last {
            break;
        }
    }
    Ok(())
}
