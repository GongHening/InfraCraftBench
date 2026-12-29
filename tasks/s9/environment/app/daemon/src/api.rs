// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Local API (engines, operators, controller) and peer API handlers.

use std::fmt::Write as _;
use std::fs::File;
use std::sync::Arc;
use std::thread;

use crate::fetch;
use crate::http::{Body, Handler, Request, Response};
use crate::json::{self, Value};
use crate::state::{key, Daemon, Phase};

fn safe_component(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('.') && !s.contains('\\')
}

pub fn local_handler(d: Arc<Daemon>) -> Handler {
    Arc::new(move |req: Request| route_local(&d, req))
}

pub fn peer_handler(d: Arc<Daemon>) -> Handler {
    Arc::new(move |req: Request| route_peer(&d, req))
}

fn body_json(req: &Request) -> Result<Value, Response> {
    let text = String::from_utf8(req.body.clone()).map_err(|_| Response::error(400, "INVALID_ARGUMENT", "body is not UTF-8"))?;
    json::parse(&text).map_err(|e| Response::error(400, "INVALID_ARGUMENT", &e))
}

fn route_local(d: &Arc<Daemon>, req: Request) -> Response {
    let path = req.path.clone();
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (req.method.as_str(), parts.as_slice()) {
        ("GET", ["healthz"]) => Response::json(
            200,
            json::object(vec![("node", json::string(&d.cfg.node_id)), ("ready", Value::Bool(true))]).encode(),
        ),
        ("GET", ["metrics"]) => Response::bytes(200, "text/plain; version=0.0.4", metrics_text(d).into_bytes()),
        ("POST", ["v1", "announce"]) => {
            let body = match body_json(&req) {
                Ok(b) => b,
                Err(r) => return r,
            };
            let (rollout, model, version) = match (body.str_field("rollout"), body.str_field("model"), body.str_field("version")) {
                (Some(r), Some(m), Some(v)) if safe_component(&m) && safe_component(&v) => (r, m, v),
                _ => return Response::error(400, "INVALID_ARGUMENT", "rollout, model and version are required"),
            };
            let result = fetch::announce(d, &rollout, &model, &version);
            Response::json(202, json::object(vec![("result", json::string(result))]).encode())
        }
        ("GET", ["v1", "versions", model, version]) => version_status(d, model, version),
        ("POST", ["v1", "versions", model, version, "repair"]) => {
            if d.phase(model, version) != Some(Phase::Ready) {
                return Response::error(404, "NOT_FOUND", "version is not on this node");
            }
            let (d2, m, v) = (d.clone(), model.to_string(), version.to_string());
            thread::spawn(move || fetch::repair(d2, m, v));
            Response::json(202, "{\"result\":\"repairing\"}".to_string())
        }
        ("POST", ["v1", "pins"]) => {
            let body = match body_json(&req) {
                Ok(b) => b,
                Err(r) => return r,
            };
            let (model, version, holder) = match (body.str_field("model"), body.str_field("version"), body.str_field("holder")) {
                (Some(m), Some(v), Some(h)) if !h.is_empty() => (m, v, h),
                _ => return Response::error(400, "INVALID_ARGUMENT", "model, version and holder are required"),
            };
            if d.phase(&model, &version) != Some(Phase::Ready) {
                return Response::error(404, "NOT_FOUND", "version is not ready on this node");
            }
            d.pins.lock().unwrap().add(&holder, &model, &version);
            let reply = json::object(vec![
                ("holder", json::string(&holder)),
                ("model", json::string(&model)),
                ("version", json::string(&version)),
            ]);
            Response::json(201, reply.encode())
        }
        ("GET", ["v1", "pins"]) => {
            let entries: Vec<Value> = d
                .pins
                .lock()
                .unwrap()
                .entries()
                .into_iter()
                .map(|(holder, version)| json::object(vec![("holder", Value::Str(holder)), ("version", Value::Str(version))]))
                .collect();
            Response::json(200, json::object(vec![("pins", Value::Array(entries))]).encode())
        }
        ("DELETE", ["v1", "pins", holder]) => {
            if d.pins.lock().unwrap().remove_holder(holder) {
                Response::empty(204)
            } else {
                Response::error(404, "NOT_FOUND", "no pins for holder")
            }
        }
        _ => Response::error(404, "NOT_FOUND", "no route"),
    }
}

fn version_status(d: &Daemon, model: &str, version: &str) -> Response {
    d.touch(model, version);
    let versions = d.versions.lock().unwrap();
    match versions.get(&key(model, version)) {
        None => Response::error(404, "NOT_FOUND", "unknown version"),
        Some(v) => {
            let path = d.store.version_dir(model, version).to_string_lossy().into_owned();
            let body = json::object(vec![
                ("model", json::string(model)),
                ("version", json::string(version)),
                ("state", json::string(v.phase.name())),
                ("path", Value::Str(path)),
                ("bytes_done", Value::Int(v.bytes_done as i64)),
                ("bytes_total", Value::Int(v.bytes_total as i64)),
            ]);
            Response::json(200, body.encode())
        }
    }
}

fn metrics_text(d: &Daemon) -> String {
    let node = &d.cfg.node_id;
    let mut out = String::new();
    let counters = d.counters.lock().unwrap();
    let _ = writeln!(out, "# TYPE brambled_download_mb counter\nbrambled_download_mb{{node=\"{}\"}} {}", node, counters.downloaded_mb);
    let _ = writeln!(out, "# TYPE brambled_peer_served_mb counter\nbrambled_peer_served_mb{{node=\"{}\"}} {}", node, counters.peer_served_mb);
    let _ = writeln!(out, "# TYPE brambled_retries counter\nbrambled_retries{{node=\"{}\"}} {}", node, counters.retries);
    let _ = writeln!(out, "# TYPE brambled_evictions counter\nbrambled_evictions{{node=\"{}\"}} {}", node, counters.evictions);
    drop(counters);
    let used_mb = d.store.used_bytes() as f64 / 1_000_000.0;
    let _ = writeln!(out, "# TYPE brambled_cache_used_mb gauge\nbrambled_cache_used_mb{{node_id=\"{}\"}} {}", node, used_mb);
    let (mut downloading, mut ready, mut failed) = (0, 0, 0);
    for v in d.versions.lock().unwrap().values() {
        match v.phase {
            Phase::Downloading => downloading += 1,
            Phase::Ready => ready += 1,
            Phase::Failed => failed += 1,
        }
    }
    let _ = writeln!(out, "# TYPE brambled_jobs gauge");
    let _ = writeln!(out, "brambled_jobs{{state=\"downloading\"}} {}\nbrambled_jobs{{state=\"ready\"}} {}\nbrambled_jobs{{state=\"failed\"}} {}", downloading, ready, failed);
    let _ = writeln!(out, "# TYPE brambled_pins gauge\nbrambled_pins{{node=\"{}\"}} {}", node, d.pins.lock().unwrap().count());
    out
}

fn parse_range(header: Option<&str>, len: u64) -> Option<Result<(u64, u64), ()>> {
    let spec = header?.strip_prefix("bytes=")?;
    let (a, b) = spec.split_once('-')?;
    let start: u64 = match a.parse() {
        Ok(v) => v,
        Err(_) => return Some(Err(())),
    };
    let end: u64 = if b.is_empty() { len.saturating_sub(1) } else { b.parse().unwrap_or(u64::MAX).min(len.saturating_sub(1)) };
    if start >= len || end < start {
        return Some(Err(()));
    }
    Some(Ok((start, end - start + 1)))
}

fn route_peer(d: &Arc<Daemon>, req: Request) -> Response {
    let path = req.path.clone();
    let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
    match (req.method.as_str(), parts.as_slice()) {
        ("GET", ["healthz"]) => Response::json(200, "{\"ready\":true}".to_string()),
        ("GET", ["v1", "peer", model, version, file]) => {
            if !(safe_component(model) && safe_component(version) && safe_component(file)) {
                return Response::error(400, "INVALID_ARGUMENT", "bad path component");
            }
            let location = d.store.version_dir(model, version).join(file);
            let handle = match File::open(&location) {
                Ok(f) => f,
                Err(_) => return Response::error(404, "NOT_FOUND", "file not cached here"),
            };
            let len = match handle.metadata() {
                Ok(m) => m.len(),
                Err(_) => return Response::error(404, "NOT_FOUND", "file not cached here"),
            };
            let (status, offset, count) = match parse_range(req.header("Range"), len) {
                None => (200, 0, len),
                Some(Ok((offset, count))) => (206, offset, count),
                Some(Err(())) => return Response::error(416, "INVALID_ARGUMENT", "unsatisfiable range"),
            };
            d.counters.lock().unwrap().peer_served_mb += count as f64 / (1024.0 * 1024.0);
            let mut headers = vec![("Content-Type".to_string(), "application/octet-stream".to_string())];
            if status == 206 {
                headers.push(("Content-Range".to_string(), format!("bytes {}-{}/{}", offset, offset + count - 1, len)));
            }
            Response { status, headers, body: Body::File { file: handle, offset, len: count } }
        }
        _ => Response::error(404, "NOT_FOUND", "no route"),
    }
}
