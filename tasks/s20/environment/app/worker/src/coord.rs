// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Registration and heartbeat loop against wren-coord.
//!
//! The coordinator hands out shard assignments in heartbeat responses. Each
//! assignment is packed on its own thread and appended to the source buffer.

use crate::http;
use crate::json::{self, Value};
use crate::metrics::Metrics;
use crate::packer::Packer;
use crate::stream::Streams;
use crate::Config;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const HEARTBEAT: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_secs(10);

struct Assignment {
    source: usize,
    shard: usize,
    path: String,
}

fn parse_assignments(body: &Value) -> Vec<Assignment> {
    let mut result = Vec::new();
    if let Some(items) = body.get("assign").and_then(|v| v.as_array()) {
        for item in items {
            let source = item.get("source").and_then(|v| v.as_u64());
            let shard = item.get("shard").and_then(|v| v.as_u64());
            let path = item.get("path").and_then(|v| v.as_str());
            if let (Some(source), Some(shard), Some(path)) = (source, shard, path) {
                result.push(Assignment { source: source as usize, shard: shard as usize, path: path.to_string() });
            }
        }
    }
    result
}

fn register(config: &Config) -> bool {
    let body = format!(
        "{{\"id\":{},\"addr\":{},\"tokenizer\":\"wren-tok-v2\",\"threads\":{}}}",
        json::quote(&config.node_id),
        json::quote(&config.advertise),
        config.threads
    );
    match http::call(&config.coordinator, "POST", "/v1/workers/register", &body, TIMEOUT) {
        Ok((200, _)) => true,
        Ok((status, payload)) => {
            eprintln!("wren-worker: registration rejected ({}): {}", status, String::from_utf8_lossy(&payload));
            false
        }
        Err(error) => {
            eprintln!("wren-worker: coordinator unreachable: {}", error);
            false
        }
    }
}

fn start_pack(config: &Arc<Config>, packer: &Arc<Packer>, streams: &Arc<Streams>, metrics: &Arc<Metrics>,
              job: Assignment) {
    let path = config.dataset.join(&job.path);
    let packer = Arc::clone(packer);
    let streams = Arc::clone(streams);
    let metrics = Arc::clone(metrics);
    thread::spawn(move || match packer.pack(job.source, job.shard, &path) {
        Ok(packed) => {
            metrics.packed(packed.duplicates);
            streams.push(packed);
        }
        Err(error) => eprintln!("wren-worker: packing {} failed: {}", path.display(), error),
    });
}

/// Runs forever: (re)register, then heartbeat every five seconds.
pub fn run(config: Arc<Config>, packer: Arc<Packer>, streams: Arc<Streams>, metrics: Arc<Metrics>) {
    loop {
        if !register(&config) {
            thread::sleep(HEARTBEAT);
            continue;
        }
        eprintln!("wren-worker: registered {} at {}", config.node_id, config.coordinator);
        loop {
            thread::sleep(HEARTBEAT);
            let completed: Vec<String> =
                streams.take_completed().iter().map(|(i, h)| format!("[{},{}]", i, h)).collect();
            let buffered: Vec<String> = streams.buffered().iter().map(|n| n.to_string()).collect();
            let body = format!(
                "{{\"buffered\":[{}],\"done\":[{}],\"served\":{}}}",
                buffered.join(","),
                completed.join(","),
                metrics.served_total()
            );
            let path = format!("/v1/workers/{}/heartbeat", config.node_id);
            match http::call(&config.coordinator, "POST", &path, &body, TIMEOUT) {
                Ok((200, payload)) => {
                    let text = String::from_utf8_lossy(&payload).into_owned();
                    match json::parse(&text) {
                        Ok(value) => {
                            for job in parse_assignments(&value) {
                                start_pack(&config, &packer, &streams, &metrics, job);
                            }
                        }
                        Err(error) => eprintln!("wren-worker: bad heartbeat response: {}", error),
                    }
                }
                Ok((404, _)) => break, // coordinator forgot us (restart): register again
                Ok((status, _)) => eprintln!("wren-worker: heartbeat status {}", status),
                Err(error) => eprintln!("wren-worker: heartbeat failed: {}", error),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_assignment_list() {
        let value = json::parse(r#"{"assign":[{"source":1,"shard":4,"path":"sources/b/b-1.wrs"},{"source":"x"}]}"#)
            .unwrap();
        let jobs = parse_assignments(&value);
        assert_eq!(jobs.len(), 1);
        assert_eq!((jobs[0].source, jobs[0].shard), (1, 4));
        assert_eq!(jobs[0].path, "sources/b/b-1.wrs");
    }
}
