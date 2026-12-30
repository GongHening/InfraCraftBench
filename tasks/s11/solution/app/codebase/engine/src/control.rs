// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Registration with the control plane and the serving-config watcher.
//!
//! Every second the engine announces itself with a heartbeat and reads its serving parameters; a
//! new version is handed to the scheduler as a Config command.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::http;
use crate::json::{self, Obj};
use crate::metrics::Metrics;
use crate::sched::{Command, ServingParams};

pub struct ControlConfig {
    pub base: String,
    pub token: String,
    pub node: String,
    pub advertise: String,
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
}

const HEARTBEAT: Duration = Duration::from_secs(1);

pub fn spawn(cfg: ControlConfig, tx: Sender<Command>, metrics: Arc<Metrics>) {
    if cfg.base.is_empty() {
        eprintln!("engine: FENNEL_CONTROL_URL not set; running unregistered");
        return;
    }
    thread::Builder::new()
        .name("control".into())
        .spawn(move || run(cfg, tx, metrics))
        .expect("spawn control thread");
}

fn run(cfg: ControlConfig, tx: Sender<Command>, metrics: Arc<Metrics>) {
    let mut applied_version = 0u64;
    loop {
        let beat = Obj::new()
            .str("node", &cfg.node)
            .str("address", &cfg.advertise)
            .boolean("ready", true)
            .num("running", metrics.running.load(Relaxed))
            .num("waiting", metrics.waiting.load(Relaxed))
            .num("free_blocks", metrics.free_blocks.load(Relaxed))
            .num("block_tokens", cfg.block_tokens)
            .num("kv_blocks_total", cfg.kv_blocks_total)
            .num("config_version", metrics.config_version.load(Relaxed))
            .finish();
        if let Err(e) = http::call(&cfg.base, "POST", "/internal/v1/heartbeat", &cfg.token, Some(&beat), Duration::from_secs(2)) {
            eprintln!("engine: heartbeat failed: {}", e);
        }
        let path = format!("/internal/v1/serving-config?node={}", cfg.node);
        match http::call(&cfg.base, "GET", &path, &cfg.token, None, Duration::from_secs(2)) {
            Ok(resp) if resp.status == 200 => match json::parse(&resp.body) {
                Ok(doc) => {
                    let version = doc.get("version").as_u64().unwrap_or(0);
                    if version != applied_version {
                        let params = ServingParams {
                            version,
                            role: doc.get("role").as_str().unwrap_or("colocated").to_string(),
                            chunk_tokens: doc.get("prefill_chunk_tokens").as_u64().unwrap_or(512) as usize,
                            max_running: doc.get("max_running").as_u64().unwrap_or(48) as usize,
                        };
                        if tx.send(Command::Config(params)).is_err() {
                            return;
                        }
                        applied_version = version;
                    }
                }
                Err(e) => eprintln!("engine: bad serving config: {}", e.0),
            },
            Ok(resp) => eprintln!("engine: serving config status {}", resp.status),
            Err(e) => eprintln!("engine: serving config poll failed: {}", e),
        }
        thread::sleep(HEARTBEAT);
    }
}
