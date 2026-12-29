// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! brambled: node-local model weight cache daemon.

mod api;
mod config;
mod evict;
mod fetch;
mod http;
mod json;
mod peers;
mod sha256;
mod state;
mod store;

use std::env;
use std::net::TcpListener;
use std::process;
use std::sync::Arc;
use std::thread;

use config::Config;
use state::{key, now_ms, Daemon, Phase, VersionState};
use store::Store;

fn usage() -> ! {
    eprintln!("usage: brambled --config FILE");
    process::exit(2);
}

/// Rebuilds the in-memory view from the cache directory after a restart.
fn recover(d: &Arc<Daemon>) {
    let removed = d.store.clear_partials();
    if removed > 0 {
        eprintln!("brambled: removed {} partial download(s)", removed);
    }
    for found in d.store.scan() {
        // A version directory only appears once a file finished downloading, so
        // everything found here is usable; damaged files are repaired below.
        let mut needs_repair = false;
        if found.has_manifest {
            if let Ok(files) = d.store.read_manifest(&found.model, &found.version).map_err(|e| e.to_string()).and_then(|t| fetch::parse_manifest(&t)) {
                needs_repair = files.iter().any(|f| d.store.file_size(&found.model, &found.version, &f.name) != Some(f.bytes));
            }
        }
        d.versions.lock().unwrap().insert(
            key(&found.model, &found.version),
            VersionState {
                model: found.model.clone(),
                version: found.version.clone(),
                rollout: "recovered".to_string(),
                phase: Phase::Ready,
                bytes_done: found.bytes,
                bytes_total: found.bytes,
                last_access_ms: now_ms(),
            },
        );
        if needs_repair {
            eprintln!("brambled: repairing {}/{} in place", found.model, found.version);
            let (d2, m, v) = (d.clone(), found.model.clone(), found.version.clone());
            thread::spawn(move || fetch::repair(d2, m, v));
        }
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut config_path = None;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--config" if i + 1 < args.len() => {
                config_path = Some(args[i + 1].clone());
                i += 2;
            }
            _ => usage(),
        }
    }
    let path = config_path.unwrap_or_else(|| usage());
    let cfg = match Config::load(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("brambled: {}", e);
            process::exit(2);
        }
    };
    let store = match Store::new(&cfg.cache_dir) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("brambled: cache dir {}: {}", cfg.cache_dir.display(), e);
            process::exit(2);
        }
    };
    let daemon = Arc::new(Daemon::new(cfg, store));
    recover(&daemon);
    let local = TcpListener::bind(&daemon.cfg.listen).unwrap_or_else(|e| {
        eprintln!("brambled: bind {}: {}", daemon.cfg.listen, e);
        process::exit(2);
    });
    let peer = TcpListener::bind(&daemon.cfg.peer_listen).unwrap_or_else(|e| {
        eprintln!("brambled: bind {}: {}", daemon.cfg.peer_listen, e);
        process::exit(2);
    });
    eprintln!(
        "brambled: node {} local {} peer {} cache {} ({} MB)",
        daemon.cfg.node_id,
        daemon.cfg.listen,
        daemon.cfg.peer_listen,
        daemon.cfg.cache_dir.display(),
        daemon.cfg.cache_capacity_mb
    );
    let evictor = daemon.clone();
    thread::spawn(move || evict::run(evictor));
    let peer_handler = api::peer_handler(daemon.clone());
    thread::spawn(move || http::serve(peer, peer_handler));
    http::serve(local, api::local_handler(daemon));
}
