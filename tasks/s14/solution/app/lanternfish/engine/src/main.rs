// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! lf-engine: one process per device node. Serves the private dispatch protocol of the gateways
//! (`POST /v1/generate`), health, metrics and an operator view of the prefix cache.

mod cache;
mod catalog;
mod device;
mod http;
mod json;
mod metrics;
mod sched;

use std::io::{BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Sender};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use sched::{Command, Event, Request};

struct Context {
    tx: Sender<Command>,
    metrics: Arc<metrics::Metrics>,
    block_tokens: u32,
    internal_token: String,
}

fn main() {
    let cfg = sched::EngineConfig::from_env();
    let metrics = Arc::new(metrics::Metrics::new(&cfg.node));
    let (tx, rx) = mpsc::channel::<Command>();
    let (ready_tx, ready_rx) = mpsc::channel();
    {
        let cfg = cfg.clone();
        let metrics = metrics.clone();
        thread::spawn(move || sched::run(cfg, rx, ready_tx, metrics));
    }
    let summary = match ready_rx.recv() {
        Ok(Ok(summary)) => summary,
        Ok(Err(message)) => {
            eprintln!("lf-engine: {}", message);
            std::process::exit(2);
        }
        Err(_) => {
            eprintln!("lf-engine: the scheduler stopped during start-up");
            std::process::exit(2);
        }
    };
    eprintln!(
        "lf-engine: {} ready, {} blocks of {} tokens, context {}",
        cfg.node, summary.kv_blocks_total, summary.block_tokens, summary.max_context
    );
    metrics.set_device(summary.kv_blocks_total, summary.block_tokens);
    let listener = match TcpListener::bind(&cfg.listen) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("lf-engine: cannot listen on {}: {}", cfg.listen, error);
            std::process::exit(2);
        }
    };
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let ctx = Context { tx: tx.clone(), metrics: metrics.clone(), block_tokens: summary.block_tokens, internal_token: cfg.internal_token.clone() };
                thread::spawn(move || {
                    if let Err(error) = serve(stream, ctx) {
                        eprintln!("lf-engine: connection: {}", error);
                    }
                });
            }
            Err(error) => eprintln!("lf-engine: accept: {}", error),
        }
    }
}

fn error_body(code: &str, message: &str) -> String {
    format!("{{\"error\":{{\"code\":{},\"message\":{}}}}}", json::quote(code), json::quote(message))
}

fn serve(stream: TcpStream, ctx: Context) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let request = match http::read_request(&mut reader) {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => {
            let body = error_body("invalid_request", &error.to_string());
            return http::respond(&mut writer, 400, "application/json", body.as_bytes());
        }
    };
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => http::respond(&mut writer, 200, "text/plain", b"ok"),
        ("GET", "/readyz") => http::respond(&mut writer, 200, "application/json", b"{\"ready\":true}"),
        ("GET", "/metrics") => {
            let body = ctx.metrics.render();
            http::respond(&mut writer, 200, "text/plain; version=0.0.4", body.as_bytes())
        }
        ("POST", "/v1/generate") => generate(&mut writer, &request, &ctx),
        _ => http::respond(&mut writer, 404, "application/json", error_body("not_found", "no such route").as_bytes()),
    }
}

fn valid_tag(tag: &str) -> bool {
    !tag.is_empty()
        && tag.len() <= 64
        && tag.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:/@=+-".contains(&b))
}

fn bad_request(writer: &mut TcpStream, message: &str) -> std::io::Result<()> {
    http::respond(writer, 400, "application/json", error_body("invalid_request", message).as_bytes())
}

fn parse_request(request: &http::HttpRequest) -> Result<Request, String> {
    let tag = request.header("x-idd-request-id").unwrap_or("").to_string();
    if !valid_tag(&tag) {
        return Err("missing or invalid X-IDD-Request-Id".to_string());
    }
    let body = json::parse(&request.body).map_err(|e| format!("invalid JSON: {}", e))?;
    let mut messages = Vec::new();
    for message in body.get("messages").array() {
        let role = message.get("role").text().to_string();
        let content = message.get("content").text().to_string();
        if role.is_empty() || content.contains('\0') {
            return Err("invalid message".to_string());
        }
        messages.push((role, content));
    }
    if messages.is_empty() {
        return Err("messages must not be empty".to_string());
    }
    let lf = body.get("lf");
    let prompt_ref = match lf.get("prompt_ref").text() {
        "" => None,
        value => Some(value.to_string()),
    };
    let tenant = match lf.get("tenant_id") {
        json::Value::Num(s) => s.parse::<i64>().ok().filter(|id| *id > 0),
        _ => None,
    }.ok_or_else(|| "tenant_id must be a positive signed 64-bit integer".to_string())?;
    Ok(Request {
        tag,
        request_id: lf.get("request_id").text().to_string(),
        tenant: tenant as u64,
        messages,
        max_tokens: body.get("max_tokens").number(64.0) as u32,
        temperature: body.get("temperature").number(1.0) as f32,
        top_p: body.get("top_p").number(1.0) as f32,
        seed: body.get("seed").text().parse::<i64>().unwrap_or(0) as u64,
        shared: prompt_ref.zip(lf.get("prompt_version").text().parse::<u64>().ok())
            .filter(|(_, version)| *version > 0 && lf.get("shared_opt_in").as_bool(false)),
    })
}

fn reject_overload(writer: &mut TcpStream, message: &str) -> std::io::Result<()> {
    let body = format!(
        "{{\"error\":{{\"code\":\"overloaded\",\"message\":{},\"definite\":true}}}}",
        json::quote(message)
    );
    http::respond(writer, 503, "application/json", body.as_bytes())
}

fn generate(writer: &mut TcpStream, request: &http::HttpRequest, ctx: &Context) -> std::io::Result<()> {
    if !ctx.internal_token.is_empty() && request.header("x-lf-internal-token") != Some(ctx.internal_token.as_str()) {
        return http::respond(writer, 401, "application/json",
                             error_body("invalid_api_key", "invalid internal token").as_bytes());
    }
    let req = match parse_request(request) {
        Ok(req) => req,
        Err(message) => return bad_request(writer, &message),
    };
    let (reply_tx, reply_rx) = mpsc::channel::<Event>();
    if ctx.tx.send(Command::Generate(req, reply_tx)).is_err() {
        return reject_overload(writer, "scheduler stopped");
    }
    match reply_rx.recv() {
        Ok(Event::Start { prompt_tokens, cached_blocks, shared_cached_blocks, cache_owner }) => {
            http::start_stream(writer, "application/x-ndjson")?;
            let line = format!(
                "{{\"kind\":\"start\",\"prompt_tokens\":{},\"cached_blocks\":{},\"shared_cached_blocks\":{},\"cache_owner\":{},\"block_tokens\":{}}}\n",
                prompt_tokens, cached_blocks, shared_cached_blocks, cache_owner, ctx.block_tokens
            );
            writer.write_all(line.as_bytes())?;
            writer.flush()?;
        }
        Ok(Event::Error { status: 503, code: "overloaded", message }) => {
            return reject_overload(writer, &message);
        }
        Ok(Event::Error { status, code, message }) => {
            return http::respond(writer, status, "application/json", error_body(code, &message).as_bytes());
        }
        Ok(_) | Err(_) => {
            return http::respond(writer, 500, "application/json", error_body("internal", "scheduler protocol").as_bytes());
        }
    }
    for event in reply_rx.iter() {
        let (line, last) = match event {
            Event::Token { index, token_id, text } => (
                format!("{{\"kind\":\"token\",\"index\":{},\"token_id\":{},\"text\":{}}}\n", index, token_id, json::quote(&text)),
                false,
            ),
            Event::Done { prompt_tokens, completion_tokens, finish_reason, hit_blocks, cache_owner } => (
                format!(
                    "{{\"kind\":\"done\",\"prompt_tokens\":{},\"completion_tokens\":{},\"finish_reason\":{},\"cache\":{{\"hit_blocks\":{},\"owner_tenant\":{}}}}}\n",
                    prompt_tokens,
                    completion_tokens,
                    json::quote(finish_reason),
                    hit_blocks,
                    cache_owner
                ),
                true,
            ),
            Event::Error { status, code, message } => (
                format!("{{\"kind\":\"error\",\"status\":{},\"code\":{},\"message\":{}}}\n", status, json::quote(code), json::quote(&message)),
                true,
            ),
            Event::Start { .. } => continue,
        };
        writer.write_all(line.as_bytes())?;
        writer.flush()?;
        if last {
            break;
        }
    }
    Ok(())
}
