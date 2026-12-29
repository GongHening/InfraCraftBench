// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Download jobs: one job per announced model version.

use std::collections::VecDeque;
use std::fs::File;
use std::io::{self, Read};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::http;
use crate::json::{self, Value};
use crate::peers;
use crate::sha256;
use crate::state::{key, now_ms, Daemon, Phase, VersionState};

#[derive(Clone, Debug)]
pub struct FileSpec {
    pub name: String,
    pub bytes: u64,
    pub sha256: String,
}

pub fn node_headers(d: &Daemon) -> Vec<(String, String)> {
    vec![("X-Node-Id".to_string(), d.cfg.node_id.clone())]
}

pub fn parse_manifest(text: &str) -> Result<Vec<FileSpec>, String> {
    let v = json::parse(text)?;
    let files = v.get("files").and_then(|f| f.as_array()).ok_or("manifest without files")?;
    let mut out = Vec::new();
    for f in files {
        out.push(FileSpec {
            name: f.str_field("name").ok_or("file without name")?,
            bytes: f.get("bytes").and_then(|b| b.as_i64()).ok_or("file without bytes")? as u64,
            sha256: f.str_field("sha256").unwrap_or_default(),
        });
    }
    Ok(out)
}

fn fetch_manifest(d: &Daemon, model: &str, version: &str) -> Result<(String, Vec<FileSpec>), String> {
    let path = format!("/v1/models/{}/versions/{}/manifest", model, version);
    let mut last = String::from("no attempt");
    for attempt in 0..=d.cfg.max_retries {
        if attempt > 0 {
            thread::sleep(Duration::from_millis(d.cfg.retry_delay_ms));
        }
        let mut body = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(d.cfg.file_timeout_secs);
        match http::exchange("GET", &d.cfg.origin_url, &path, &node_headers(d), &[], &mut body, deadline) {
            Ok((resp, _)) if resp.status == 200 => {
                let text = String::from_utf8(body).map_err(|e| e.to_string())?;
                let files = parse_manifest(&text)?;
                return Ok((text, files));
            }
            Ok((resp, _)) => last = format!("origin status {}", resp.status),
            Err(e) => last = e.to_string(),
        }
    }
    Err(format!("manifest {}/{}: {}", model, version, last))
}

/// Handles an announcement. Returns a short description for the controller.
pub fn announce(d: &Arc<Daemon>, rollout: &str, model: &str, version: &str) -> &'static str {
    let mut versions = d.versions.lock().unwrap();
    let k = key(model, version);
    let current = versions.get(&k).map(|v| (v.phase.clone(), v.bytes_total));
    match current {
        Some((Phase::Downloading, _)) => "downloading",
        Some((Phase::Ready, bytes)) => {
            drop(versions);
            let (d2, r, m, v) = (d.clone(), rollout.to_string(), model.to_string(), version.to_string());
            thread::spawn(move || report(&d2, &r, &m, &v, "ready", bytes));
            "ready"
        }
        _ => {
            versions.insert(
                k,
                VersionState {
                    model: model.to_string(),
                    version: version.to_string(),
                    rollout: rollout.to_string(),
                    phase: Phase::Downloading,
                    bytes_done: 0,
                    bytes_total: 0,
                    last_access_ms: now_ms(),
                },
            );
            drop(versions);
            let (d2, r, m, v) = (d.clone(), rollout.to_string(), model.to_string(), version.to_string());
            thread::spawn(move || run_job(d2, r, m, v));
            "started"
        }
    }
}

fn set_phase(d: &Daemon, model: &str, version: &str, phase: Phase) {
    if let Some(v) = d.versions.lock().unwrap().get_mut(&key(model, version)) {
        v.phase = phase;
    }
}

fn run_job(d: Arc<Daemon>, rollout: String, model: String, version: String) {
    let (manifest_text, files) = match fetch_manifest(&d, &model, &version) {
        Ok(m) => m,
        Err(e) => {
            eprintln!("brambled: {}", e);
            set_phase(&d, &model, &version, Phase::Failed);
            report(&d, &rollout, &model, &version, "failed", 0);
            return;
        }
    };
    let total: u64 = files.iter().map(|f| f.bytes).sum();
    if let Some(v) = d.versions.lock().unwrap().get_mut(&key(&model, &version)) {
        v.bytes_total = total;
    }
    report(&d, &rollout, &model, &version, "downloading", 0);
    let queue = Arc::new(Mutex::new(files.into_iter().collect::<VecDeque<FileSpec>>()));
    let failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let mut workers = Vec::new();
    for _ in 0..d.cfg.parallel_files {
        let (d, queue, failure) = (d.clone(), queue.clone(), failure.clone());
        let (model, version) = (model.clone(), version.clone());
        workers.push(thread::spawn(move || loop {
            if failure.lock().unwrap().is_some() {
                return;
            }
            let spec = match queue.lock().unwrap().pop_front() {
                Some(s) => s,
                None => return,
            };
            if let Err(e) = download_file(&d, &model, &version, &spec) {
                *failure.lock().unwrap() = Some(e);
                return;
            }
        }));
    }
    for w in workers {
        let _ = w.join();
    }
    if let Some(e) = failure.lock().unwrap().clone() {
        eprintln!("brambled: job {}/{} failed: {}", model, version, e);
        set_phase(&d, &model, &version, Phase::Failed);
        report(&d, &rollout, &model, &version, "failed", 0);
        return;
    }
    if let Err(e) = d.store.write_manifest(&model, &version, manifest_text.as_bytes()) {
        eprintln!("brambled: manifest write: {}", e);
        set_phase(&d, &model, &version, Phase::Failed);
        report(&d, &rollout, &model, &version, "failed", 0);
        return;
    }
    set_phase(&d, &model, &version, Phase::Ready);
    report(&d, &rollout, &model, &version, "ready", total);
}

fn download_file(d: &Daemon, model: &str, version: &str, spec: &FileSpec) -> Result<(), String> {
    let mut last = String::new();
    for attempt in 0..=d.cfg.max_retries {
        if attempt > 0 {
            d.counters.lock().unwrap().retries += 1;
            thread::sleep(Duration::from_millis(d.cfg.retry_delay_ms));
        }
        let fetched = if d.cfg.peer_assist {
            peers::fetch_via_peers(d, model, version, spec).or_else(|_| fetch_from_origin(d, model, version, spec))
        } else {
            fetch_from_origin(d, model, version, spec)
        };
        match fetched {
            Ok(n) => {
                if n != spec.bytes {
                    last = format!("{}: got {} of {} bytes", spec.name, n, spec.bytes);
                    continue;
                }
                verify_part(d, model, version, spec);
                d.store.publish_file(model, version, &spec.name).map_err(|e| e.to_string())?;
                if let Some(v) = d.versions.lock().unwrap().get_mut(&key(model, version)) {
                    v.bytes_done += n;
                }
                return Ok(());
            }
            Err(e) => {
                last = format!("{}: {}", spec.name, e);
                let _ = std::fs::remove_file(d.store.part_path(model, version, &spec.name));
            }
        }
    }
    Err(format!("gave up after {} attempts ({})", d.cfg.max_retries + 1, last))
}

fn fetch_from_origin(d: &Daemon, model: &str, version: &str, spec: &FileSpec) -> Result<u64, String> {
    let path = format!("/v1/models/{}/versions/{}/files/{}", model, version, spec.name);
    let mut file = d.store.create_part(model, version, &spec.name).map_err(|e| e.to_string())?;
    let deadline = Instant::now() + Duration::from_secs(d.cfg.file_timeout_secs);
    let (resp, n) = http::exchange("GET", &d.cfg.origin_url, &path, &node_headers(d), &[], &mut file, deadline)
        .map_err(|e| e.to_string())?;
    d.add_downloaded(n);
    if resp.status != 200 {
        return Err(format!("origin status {}", resp.status));
    }
    Ok(n)
}

pub fn hash_file(path: &std::path::Path) -> io::Result<String> {
    let mut f = File::open(path)?;
    let mut h = sha256::Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(sha256::hex(&h.finish()))
}

fn verify_part(d: &Daemon, model: &str, version: &str, spec: &FileSpec) {
    if !d.cfg.verify_downloads {
        return;
    }
    // TODO(ops-311): fail the job instead of warning once origin hashes are trusted.
    match hash_file(&d.store.part_path(model, version, &spec.name)) {
        Ok(h) if h == spec.sha256 => {}
        Ok(h) => eprintln!("brambled: WARNING {} sha256 {} != manifest {}", spec.name, h, spec.sha256),
        Err(e) => eprintln!("brambled: WARNING cannot hash {}: {}", spec.name, e),
    }
}

/// Re-downloads every file of a version directly into the version directory.
pub fn repair(d: Arc<Daemon>, model: String, version: String) {
    let files = match d.store.read_manifest(&model, &version).map_err(|e| e.to_string()).and_then(|t| parse_manifest(&t)) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("brambled: repair {}/{}: {}", model, version, e);
            return;
        }
    };
    for spec in files {
        if d.store.file_size(&model, &version, &spec.name) == Some(spec.bytes) && !d.cfg.verify_downloads {
            continue;
        }
        let path = format!("/v1/models/{}/versions/{}/files/{}", model, version, spec.name);
        let mut file = match d.store.open_for_repair(&model, &version, &spec.name) {
            Ok(f) => f,
            Err(e) => {
                eprintln!("brambled: repair open {}: {}", spec.name, e);
                continue;
            }
        };
        let deadline = Instant::now() + Duration::from_secs(d.cfg.file_timeout_secs);
        match http::exchange("GET", &d.cfg.origin_url, &path, &node_headers(&d), &[], &mut file, deadline) {
            Ok((_, n)) => d.add_downloaded(n),
            Err(e) => eprintln!("brambled: repair {}: {}", spec.name, e),
        }
    }
}

pub fn report(d: &Daemon, rollout: &str, model: &str, version: &str, state: &str, bytes: u64) {
    let body = json::object(vec![
        ("node", json::string(&d.cfg.node_id)),
        ("rollout", json::string(rollout)),
        ("model", json::string(model)),
        ("version", json::string(version)),
        ("state", json::string(state)),
        ("bytes", Value::Int(bytes as i64)),
    ])
    .encode();
    if let Err(e) = http::call("POST", &d.cfg.controller_url, "/v1/reports", body.as_bytes(), Duration::from_secs(10)) {
        eprintln!("brambled: report to controller failed: {}", e);
    }
}
