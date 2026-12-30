// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! lf-engine: one process per device node. Serves the private dispatch protocol of the gateways
//! (`POST /v1/generate`), health and metrics.

mod cache;
mod device;
mod http;
mod json;
mod metrics;
mod policy;
mod queue;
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
    if !cfg.control_url.is_empty() {
        policy::watch(&cfg.control_url, &cfg.internal_token, tx.clone());
    }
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

/// Answer with an error. Every status but 500 vouches that the request had no effect on the device.
fn fail(writer: &mut TcpStream, status: u16, code: &str, message: &str) -> std::io::Result<()> {
    let body = format!(
        "{{\"error\":{{\"code\":{},\"message\":{},\"definite\":{}}}}}",
        json::quote(code),
        json::quote(message),
        status != 500
    );
    http::respond(writer, status, "application/json", body.as_bytes())
}

fn serve(stream: TcpStream, ctx: Context) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    // Every line of a stream is a message of its own.
    stream.set_nodelay(true)?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let request = match http::read_request(&mut reader) {
        Ok(Some(request)) => request,
        Ok(None) => return Ok(()),
        Err(error) => return fail(&mut writer, 400, "invalid_request", &error.to_string()),
    };
    match (request.method.as_str(), request.path.as_str()) {
        ("GET", "/healthz") => http::respond(&mut writer, 200, "text/plain", b"ok"),
        ("GET", "/readyz") => http::respond(&mut writer, 200, "application/json", b"{\"ready\":true}"),
        ("GET", "/metrics") => {
            let body = ctx.metrics.render();
            http::respond(&mut writer, 200, "text/plain; version=0.0.4", body.as_bytes())
        }
        ("POST", "/v1/generate") => generate(&mut writer, &request, &ctx),
        _ => fail(&mut writer, 404, "not_found", "no such route"),
    }
}

fn valid_tag(tag: &str) -> bool {
    !tag.is_empty()
        && tag.len() <= 64
        && tag.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:/@=+-".contains(&b))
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
    let tenant = match lf.get("tenant_id") {
        json::Value::Num(s) => s.parse::<i64>().ok().filter(|id| *id > 0),
        _ => None,
    }.ok_or_else(|| "tenant_id must be a positive signed 64-bit integer".to_string())?;
    let version = lf.get("prompt_version").text().parse::<u64>().unwrap_or(0);
    let shared = if version > 0 && lf.get("shared_opt_in").as_bool(false) {
        Some((lf.get("prompt_ref").text().to_string(), version))
    } else {
        None
    };
    Ok(Request {
        tag,
        tenant: tenant as u64,
        messages,
        max_tokens: body.get("max_tokens").number(64.0) as u32,
        temperature: body.get("temperature").number(1.0) as f32,
        top_p: body.get("top_p").number(1.0) as f32,
        seed: body.get("seed").text().parse::<i64>().unwrap_or(0) as u64,
        shared,
    })
}

fn generate(writer: &mut TcpStream, request: &http::HttpRequest, ctx: &Context) -> std::io::Result<()> {
    if !ctx.internal_token.is_empty() && request.header("x-lf-internal-token") != Some(ctx.internal_token.as_str()) {
        return fail(writer, 401, "invalid_api_key", "invalid internal token");
    }
    let req = match parse_request(request) {
        Ok(req) => req,
        Err(message) => return fail(writer, 400, "invalid_request", &message),
    };
    let (reply_tx, reply_rx) = mpsc::channel::<Event>();
    if ctx.tx.send(Command::Generate(req, reply_tx)).is_err() {
        return fail(writer, 503, "overloaded", "scheduler stopped");
    }
    match reply_rx.recv() {
        Ok(Event::Started { prompt_tokens, cached_blocks, shared_cached_blocks }) => {
            http::start_stream(writer, "application/x-ndjson")?;
            let line = format!(
                "{{\"kind\":\"start\",\"prompt_tokens\":{},\"cached_blocks\":{},\"shared_cached_blocks\":{},\"block_tokens\":{}}}\n",
                prompt_tokens, cached_blocks, shared_cached_blocks, ctx.block_tokens
            );
            writer.write_all(line.as_bytes())?;
        }
        Ok(Event::Refused { status, code, message }) => return fail(writer, status, code, &message),
        Ok(Event::Failed { message }) => return fail(writer, 500, "internal", &message),
        Ok(_) | Err(_) => return fail(writer, 500, "internal", "scheduler protocol"),
    }
    for event in reply_rx.iter() {
        let (line, last) = match event {
            Event::Token { index, token_id, text } => (
                format!("{{\"kind\":\"token\",\"index\":{},\"token_id\":{},\"text\":{}}}\n", index, token_id, json::quote(&text)),
                false,
            ),
            Event::Done { prompt_tokens, completion_tokens, finish_reason } => (
                format!(
                    "{{\"kind\":\"done\",\"prompt_tokens\":{},\"completion_tokens\":{},\"finish_reason\":{}}}\n",
                    prompt_tokens,
                    completion_tokens,
                    json::quote(finish_reason)
                ),
                true,
            ),
            Event::Failed { message } => (format!("{{\"kind\":\"error\",\"message\":{}}}\n", json::quote(&message)), true),
            Event::Started { .. } | Event::Refused { .. } => continue,
        };
        writer.write_all(line.as_bytes())?;
        if last {
            break;
        }
    }
    Ok(())
}
