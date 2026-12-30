// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! HTTP surface of the engine: the private generate API for the router, and state, usage, health and metrics.

use crate::adapters::AdapterRef;
use crate::admission::Reservation;
use crate::http::{self, Request};
use crate::json::{self, Value};
use crate::metrics;
use crate::scheduler::{Event, Job, Shared};
use std::io::{self, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A streaming request up to this length counts as interactive.
const INTERACTIVE_TOKENS: usize = 8;

fn reject(stream: &mut TcpStream, status: u16, code: &str, message: &str) -> io::Result<()> {
    let error = json::obj(vec![("code", json::s(code)), ("message", json::s(message))]);
    http::respond(stream, status, "application/json", &json::obj(vec![("error", error)]).to_json())
}

pub fn serve(mut stream: TcpStream, jobs: Sender<Job>, shared: Arc<Shared>) -> io::Result<()> {
    let arrived = Instant::now();
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let request = match http::read_request(&stream) {
        Ok(request) => request,
        Err(error) => return reject(&mut stream, 400, "invalid_request", &error.to_string()),
    };
    let (kind, body) = match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => ("text/plain", "ok".to_string()),
        ("GET", "/readyz") => {
            let ready = shared.ready.load(Ordering::SeqCst);
            let body = json::obj(vec![("ready", Value::Bool(ready))]).to_json();
            return http::respond(&mut stream, if ready { 200 } else { 503 }, "application/json", &body);
        }
        ("GET", "/metrics") => ("text/plain; version=0.0.4", metrics::render(&shared)),
        ("GET", "/v1/state") => ("application/json", state(&shared)),
        ("GET", "/v1/usage") => ("application/json", shared.usage.lock().unwrap().to_json()),
        ("GET", "/internal/device-usage") if authorized(&request, &shared) => {
            ("application/json", shared.device_usage.lock().unwrap().to_json())
        }
        ("POST", "/v1/generate") => return generate(stream, request, jobs, shared, arrived),
        _ => return reject(&mut stream, 404, "not_found", "no such route"),
    };
    http::respond(&mut stream, 200, kind, &body)
}

fn authorized(request: &Request, shared: &Shared) -> bool {
    request.header("authorization") == Some(format!("Bearer {}", shared.usage_token).as_str())
}

/// Engine view for operators and the router: adapters, slots and load.
fn state(shared: &Shared) -> String {
    let table = shared.adapters.lock().unwrap();
    let slots = shared.limits.lock().unwrap().max_loras as usize;
    let adapters = table
        .adapters
        .iter()
        .map(|adapter| {
            json::obj(vec![("name", json::s(&adapter.id.name)), ("release", json::s(&adapter.id.release))])
        })
        .collect();
    let cached = std::fs::read_dir(&shared.weights_dir)
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .map(|entry| json::s(&entry.file_name().to_string_lossy()))
        .collect();
    let free = slots.saturating_sub(table.adapters.len());
    json::obj(vec![
        ("node", json::s(&shared.node)),
        ("ready", Value::Bool(shared.ready.load(Ordering::SeqCst))),
        ("slots_total", json::n(slots)),
        ("slots_free", json::n(free)),
        ("adapters", Value::Arr(adapters)),
        ("cached", Value::Arr(cached)),
        ("slots_frozen", Value::Bool(free == 0 && shared.slots_frozen())),
        ("queued", json::n(shared.queued.load(Ordering::SeqCst))),
        ("running", json::n(shared.running.load(Ordering::SeqCst))),
        ("step_ratio_percent", json::n(shared.step_slow.load(Ordering::Relaxed))),
    ])
    .to_json()
}

fn tag_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"._:/@=+-".contains(&byte)
}

/// A generate request, as router/generation.go sends it.
struct Order {
    job: Job,
    /// When the client's request reached the router. Absent if a sequence for it has been open on some engine.
    unopened_since: Option<Instant>,
    events: Receiver<Event>,
    cancelled: Arc<AtomicBool>,
}

fn parse_order(request: &Request, arrived: Instant) -> Result<Order, String> {
    let tag = request.header("x-juniper-request-id").unwrap_or("");
    if tag.is_empty() || tag.len() > 64 || !tag.bytes().all(tag_byte) {
        return Err("missing or invalid request id".to_string());
    }
    let body = json::parse(&request.body)?;
    let integer = |name: &str| body.get(name).as_u64().ok_or_else(|| format!("{} must be an integer", name));
    let mut messages = Vec::new();
    for message in body.get("messages").as_array() {
        match (message.get("role").as_str(), message.get("content").as_str()) {
            (Some(role), Some(content)) if !content.contains('\0') => {
                messages.push((role.to_string(), content.to_string()));
            }
            _ => return Err("a message needs a role and a content without NUL".to_string()),
        }
    }
    let max_tokens = integer("max_tokens")? as usize;
    let generated: Option<Vec<u32>> = body
        .get("generated")
        .as_array()
        .iter()
        .map(|token| u32::try_from(token.as_u64()?).ok())
        .collect();
    let generated = generated
        .filter(|tokens| tokens.len() < max_tokens)
        .ok_or_else(|| "generated must hold fewer than max_tokens tokens".to_string())?;
    let adapter = match body.get("adapter") {
        Value::Null => None,
        adapter => Some(AdapterRef::from_json(adapter).ok_or_else(|| "malformed adapter".to_string())?),
    };
    let resumed = body.get("resumed").as_bool() == Some(true);
    let unopened_since = arrived.checked_sub(Duration::from_millis(integer("age_ms")?)).filter(|_| !resumed);
    let (reply, events) = mpsc::channel();
    let cancelled = Arc::new(AtomicBool::new(false));
    let job = Job {
        tag: tag.to_string(),
        usage_id: body.get("usage_id").as_str().map(str::to_owned),
        adapter,
        messages,
        max_tokens,
        temperature: body.get("temperature").as_f64().unwrap_or(0.0) as f32,
        top_p: body.get("top_p").as_f64().unwrap_or(1.0) as f32,
        seed: body.get("seed").as_i64().unwrap_or(0) as u64,
        generated,
        interactive: body.get("stream").as_bool() == Some(true) && max_tokens <= INTERACTIVE_TOKENS,
        cold: false,
        wait_until: arrived + Duration::from_millis(integer("wait_ms")?),
        reply,
        cancelled: cancelled.clone(),
        reservation: None,
    };
    Ok(Order { job, unopened_since, events, cancelled })
}

fn generate(
    mut stream: TcpStream, request: Request, jobs: Sender<Job>, shared: Arc<Shared>, arrived: Instant,
) -> io::Result<()> {
    let Order { mut job, unopened_since, events, cancelled } = match parse_order(&request, arrived) {
        Ok(order) => order,
        Err(error) => return reject(&mut stream, 400, "invalid_request", &error),
    };
    if let Some(id) = &job.adapter {
        job.reservation = Reservation::acquire(&shared.admissions, &id.release, unopened_since);
        if job.reservation.is_none() {
            return reject(&mut stream, 503, "no_slot", "the adapter has just been unloaded here");
        }
    }
    if jobs.send(job).is_err() {
        return reject(&mut stream, 503, "overloaded", "the scheduler has stopped");
    }
    let mut started = false;
    for event in events {
        let mut line = match event {
            Event::Start { .. } if started => continue,
            Event::Error { status, code } if !started => {
                return reject(&mut stream, status, code, "the request was not started");
            }
            event => describe(event),
        };
        line.push('\n');
        if !started {
            started = true;
            line.insert_str(0, "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n");
        }
        if stream.write_all(line.as_bytes()).is_err() {
            cancelled.store(true, Ordering::SeqCst);
            break;
        }
    }
    Ok(())
}

/// One line of the response.
fn describe(event: Event) -> String {
    let members = match event {
        Event::Start { prompt_tokens, cold } => vec![
            ("kind", json::s("start")),
            ("prompt_tokens", json::n(prompt_tokens)),
            ("cold", Value::Bool(cold)),
        ],
        Event::Token { index, token, text, finish } => vec![
            ("kind", json::s("token")),
            ("index", json::n(index)),
            ("token_id", json::n(token)),
            ("content", json::s(&text)),
            ("finish_reason", finish.map_or(Value::Null, json::s)),
        ],
        Event::Error { status, code } => vec![
            ("kind", json::s("error")),
            ("status", json::n(status)),
            ("code", json::s(code)),
        ],
    };
    json::obj(members).to_json()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn order(body: &str) -> Result<Order, String> {
        let headers = HashMap::from([("x-juniper-request-id".to_string(), "jr-1".to_string())]);
        let request = Request { method: "POST".into(), path: "/v1/generate".into(), headers, body: body.into() };
        parse_order(&request, Instant::now())
    }

    #[test]
    fn a_continued_request_brings_its_tokens() {
        let text = r#"{"messages":[{"role":"user","content":"hi"}],"max_tokens":4,"seed":"-9223372036854775808",
            "stream":true,"adapter":{"tenant":"acme","name":"guide","version":2,"release":"guide-r2"},
            "generated":[7,8,9],"resumed":true,"age_ms":0,"wait_ms":1000}"#;
        let order = order(text).unwrap();
        assert_eq!(order.job.generated, [7, 8, 9]);
        assert_eq!(order.job.seed, i64::MIN as u64);
        assert_eq!(order.job.adapter.unwrap().version, 2);
        assert!(order.job.interactive && order.unopened_since.is_none());
    }

    #[test]
    fn refuses_a_request_without_a_token_left() {
        let body = |generated: &str| {
            let messages = r#"[{"role":"user","content":"hi"}]"#;
            format!(r#"{{"messages":{messages},"max_tokens":2,"generated":[{generated}],"age_ms":0,"wait_ms":0}}"#)
        };
        assert!(order(&body("7")).is_ok_and(|order| order.unopened_since.is_some()));
        assert!(order(&body("7,8")).is_err());
        assert!(order(&body("-1")).is_err());
    }
}
