// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! fennel-engine: serves sim-7b-v1 on one SimAccel device, for whole requests or for one side of
//! a disaggregated one (docs/architecture.md).
//!
//! Environment (set by deploy/node_launch.py):
//!   FENNEL_NODE            node name, used in metrics and registration
//!   FENNEL_DEVICE_SOCKET   SimAccel socket from the inventory
//!   FENNEL_WEIGHTS_DIR     downloaded weights directory below $IDD_DATA_DIR
//!   FENNEL_LISTEN          bind address (default 0.0.0.0:9100)
//!   FENNEL_ADVERTISE       host:port that the gateway uses to reach this engine
//!   FENNEL_CONTROL_URL     control plane base URL; FENNEL_INTERNAL_TOKEN its token
//!   FENNEL_MERGES          simtok vocabulary (default /opt/infracraftbench/share/simtok-v0.merges)

mod api;
mod control;
mod ffi;
mod handoff;
mod http;
mod json;
mod kv;
mod metrics;
mod sched;

use std::collections::HashSet;
use std::net::TcpListener;
use std::process;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use ffi::{Device, Tokenizer};
use sched::{Scheduler, Setup, MODEL_FAMILY, MODEL_VERSION};

fn env(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.to_string())
}

fn fatal(what: &str) -> ! {
    eprintln!("engine: fatal: {}", what);
    process::exit(1);
}

/// simaccel.md Section 7.2: handshake, Reset, load the model if needed, verify the vocabulary.
fn start_device(socket: &str, weights: &str, fingerprint: u64) -> (Device, ffi::FxInfo) {
    let dev = Device::open(socket).unwrap_or_else(|e| fatal(&format!("connect {}: {}", socket, e.message)));
    let first = dev.info(MODEL_FAMILY, MODEL_VERSION).unwrap_or_else(|e| fatal(&format!("GetDeviceInfo: {}", e.message)));
    if first.vocab_fingerprint != fingerprint {
        fatal("device vocabulary differs from simtok-v0.merges");
    }
    if let Err(e) = dev.reset() {
        fatal(&format!("Reset: {}", e.message));
    }
    let mut attempts = 0;
    loop {
        let info = dev.info(MODEL_FAMILY, MODEL_VERSION).unwrap_or_else(|e| fatal(&format!("GetDeviceInfo: {}", e.message)));
        if info.model_loaded == 1 {
            return (dev, info);
        }
        if weights.is_empty() {
            fatal("FENNEL_WEIGHTS_DIR is not set and the model is not loaded");
        }
        match dev.load_model(MODEL_FAMILY, MODEL_VERSION, weights) {
            Ok(()) => {}
            Err(e) => {
                attempts += 1;
                eprintln!("engine: LoadModel failed ({}): {}", attempts, e.message);
                if attempts >= 5 {
                    fatal("model load keeps failing");
                }
                thread::sleep(Duration::from_secs(1));
            }
        }
    }
}

fn main() {
    let node = env("FENNEL_NODE", "n0");
    let socket = env("FENNEL_DEVICE_SOCKET", "/run/idd/simaccel-0.sock");
    let weights = env("FENNEL_WEIGHTS_DIR", "");
    let listen = env("FENNEL_LISTEN", "0.0.0.0:9100");
    let advertise = env("FENNEL_ADVERTISE", &listen);
    let control_url = env("FENNEL_CONTROL_URL", "");
    let token = env("FENNEL_INTERNAL_TOKEN", "");
    let merges = env("FENNEL_MERGES", "/opt/infracraftbench/share/simtok-v0.merges");

    let tok = Tokenizer::load(&merges).unwrap_or_else(|e| fatal(&format!("load {}: {}", merges, e.message)));
    let (dev, info) = start_device(&socket, &weights, tok.fingerprint());
    eprintln!(
        "engine: {} ready: block_tokens={} kv_blocks={} max_context={} kv_transfer={}",
        node, info.block_tokens, info.kv_blocks_total, info.max_context, info.kv_transfer
    );

    let tok = Arc::new(Mutex::new(tok));
    let metrics = Arc::new(metrics::Metrics::new());
    let (tx, rx) = mpsc::channel();
    let setup = Setup { node: node.clone(), weights_dir: weights, socket };
    let scheduler = Scheduler::new(dev, info, tok.clone(), metrics.clone(), setup);
    thread::Builder::new().name("scheduler".into()).spawn(move || scheduler.run(rx)).expect("spawn scheduler");

    // Bound before the registration: requests may arrive right after the first heartbeat.
    let listener = TcpListener::bind(&listen).unwrap_or_else(|e| fatal(&format!("bind {}: {}", listen, e)));
    control::spawn(
        control::ControlConfig {
            base: control_url,
            token,
            node: node.clone(),
            advertise,
            block_tokens: info.block_tokens,
            kv_blocks_total: info.kv_blocks_total,
        },
        tx.clone(),
        metrics.clone(),
    );

    let shared = Arc::new(api::Shared {
        node,
        tx: Mutex::new(tx),
        tok,
        metrics,
        ready: AtomicBool::new(false),
        max_context: info.max_context as usize,
        inflight: Mutex::new(HashSet::new()),
    });
    shared.ready.store(true, Relaxed);
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                let shared = shared.clone();
                if let Err(e) = thread::Builder::new().spawn(move || api::handle(stream, shared)) {
                    eprintln!("engine: cannot spawn connection thread: {}", e);
                }
            }
            Err(e) => eprintln!("engine: accept: {}", e),
        }
    }
}
