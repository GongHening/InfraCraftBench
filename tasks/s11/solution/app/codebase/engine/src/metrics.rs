// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Engine metrics in the Prometheus text format (observability.md Section 1).

use std::fmt::Write as _;
use std::collections::BTreeMap;
use crate::ffi::DevResult;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

const STEP_BUCKETS_MS: [f64; 10] = [5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 10000.0];

struct Histogram {
    counts: [u64; 10],
    sum: f64,
    count: u64,
}

const TRANSFER_BOUNDS: [f64; 10] = [0.005, 0.01, 0.025, 0.05, 0.10, 0.25, 0.5, 1.0, 2.5, 10.0];

pub struct Metrics {
    pub exports_open: AtomicU64,
    bytes: AtomicU64,
    transfers: Mutex<BTreeMap<&'static str, u64>>,
    fallbacks: Mutex<BTreeMap<&'static str, u64>>,
    transfer_seconds: Mutex<Histogram>,
    pub running: AtomicU64,
    pub waiting: AtomicU64,
    pub free_blocks: AtomicU64,
    pub config_version: AtomicU64,
    pub steps: AtomicU64,
    pub tokens: AtomicU64,
    pub preemptions: AtomicU64,
    pub recoveries: AtomicU64,
    pub requests: AtomicU64,
    step_ms: Mutex<Histogram>,
}

impl Metrics {
    pub fn new() -> Metrics {
        Metrics {
            exports_open: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            transfers: Mutex::new(["applied", "link_down", "unknown_export", "aborted", "cancelled"].map(|k| (k, 0)).into()),
            fallbacks: Mutex::new(["link_down", "export_lost", "prefill_unavailable", "decode_failed", "limit"].map(|k| (k, 0)).into()),
            transfer_seconds: Mutex::new(Histogram { counts: [0; 10], sum: 0.0, count: 0 }),
            running: AtomicU64::new(0),
            waiting: AtomicU64::new(0),
            free_blocks: AtomicU64::new(0),
            config_version: AtomicU64::new(0),
            steps: AtomicU64::new(0),
            tokens: AtomicU64::new(0),
            preemptions: AtomicU64::new(0),
            recoveries: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            step_ms: Mutex::new(Histogram { counts: [0; 10], sum: 0.0, count: 0 }),
        }
    }

    pub fn observe_step(&self, d: Duration) {
        self.steps.fetch_add(1, Relaxed);
        let ms = d.as_secs_f64() * 1000.0;
        let mut h = self.step_ms.lock().unwrap_or_else(|e| e.into_inner());
        for (i, le) in STEP_BUCKETS_MS.iter().enumerate() {
            if ms <= *le {
                h.counts[i] += 1;
            }
        }
        h.sum += ms;
        h.count += 1;
    }

    pub fn fallback(&self, reason: &'static str) {
        *self.fallbacks.lock().unwrap().entry(reason).or_default() += 1;
    }

    pub fn observe_import(&self, result: &DevResult<(u64, u64)>) {
        let outcome = match result {
            Ok((ns, bytes)) => {
                self.bytes.fetch_add(*bytes, Relaxed);
                let seconds = *ns as f64 / 1e9;
                let mut h = self.transfer_seconds.lock().unwrap();
                for (i, bound) in TRANSFER_BOUNDS.iter().enumerate() {
                    if seconds <= *bound { h.counts[i] += 1; }
                }
                h.count += 1;
                h.sum += seconds;
                "applied"
            }
            Err(e) if e.code == 13 => "link_down",
            Err(e) if e.reason == 51 => "unknown_export",
            Err(e) if matches!(e.code, 7 | 8 | 11) => "aborted",
            Err(e) if matches!(e.code, 101 | 102) => "cancelled",
            Err(_) => return,
        };
        *self.transfers.lock().unwrap().entry(outcome).or_default() += 1;
    }

    pub fn render(&self, node: &str) -> String {
        let mut out = String::new();
        let _ = writeln!(out, "# TYPE fennel_kv_transfer_bytes_total counter\nfennel_kv_transfer_bytes_total{{node=\"{}\"}} {}", node, self.bytes.load(Relaxed));
        for (name, label, values) in [("fennel_kv_transfers_total", "outcome", &self.transfers),
                                      ("fennel_pd_fallbacks_total", "reason", &self.fallbacks)] {
            let _ = writeln!(out, "# TYPE {} counter", name);
            for (key, value) in values.lock().unwrap().iter() {
                let _ = writeln!(out, "{}{{node=\"{}\",{}=\"{}\"}} {}", name, node, label, key, value);
            }
        }
        let h = self.transfer_seconds.lock().unwrap();
        let name = "fennel_kv_transfer_seconds";
        let _ = writeln!(out, "# TYPE {} histogram", name);
        for (i, le) in TRANSFER_BOUNDS.iter().enumerate() {
            let _ = writeln!(out, "{}_bucket{{node=\"{}\",le=\"{}\"}} {}", name, node, le, h.counts[i]);
        }
        let _ = writeln!(out, "{}_bucket{{node=\"{}\",le=\"+Inf\"}} {}", name, node, h.count);
        let _ = writeln!(out, "{}_sum{{node=\"{}\"}} {}\n{}_count{{node=\"{}\"}} {}", name, node, h.sum, name, node, h.count);
        let gauges = [
            ("fennel_kv_exports_open", "Exports awaiting destination acknowledgement.", &self.exports_open),
            ("fennel_engine_running", "Sequences in the running batch.", &self.running),
            ("fennel_engine_waiting", "Requests waiting for admission.", &self.waiting),
            ("fennel_engine_kv_free_blocks", "Free KV blocks known to the engine.", &self.free_blocks),
            ("fennel_engine_config_version", "Serving config version applied by the engine.", &self.config_version),
        ];
        for (name, help, value) in gauges.iter() {
            let _ = writeln!(out, "# HELP {} {}\n# TYPE {} gauge\n{}{{node=\"{}\"}} {}", name, help, name, name, node, value.load(Relaxed));
        }
        let counters = [
            ("fennel_engine_steps_total", "Completed Steps.", &self.steps),
            ("fennel_engine_generated_tokens_total", "Sampled tokens streamed.", &self.tokens),
            ("fennel_engine_preemptions_total", "Sequences preempted for recomputation.", &self.preemptions),
            ("fennel_engine_recoveries_total", "Device recoveries (Reset and reload).", &self.recoveries),
            ("fennel_engine_requests_total", "Generate requests accepted.", &self.requests),
        ];
        for (name, help, value) in counters.iter() {
            let _ = writeln!(out, "# HELP {} {}\n# TYPE {} counter\n{}{{node=\"{}\"}} {}", name, help, name, name, node, value.load(Relaxed));
        }
        let h = self.step_ms.lock().unwrap_or_else(|e| e.into_inner());
        let _ = writeln!(out, "# HELP fennel_engine_step_ms Wall time of Step calls in milliseconds.\n# TYPE fennel_engine_step_ms histogram");
        for (i, le) in STEP_BUCKETS_MS.iter().enumerate() {
            let _ = writeln!(out, "fennel_engine_step_ms_bucket{{node=\"{}\",le=\"{}\"}} {}", node, le, h.counts[i]);
        }
        let _ = writeln!(out, "fennel_engine_step_ms_bucket{{node=\"{}\",le=\"+Inf\"}} {}", node, h.count);
        let _ = writeln!(out, "fennel_engine_step_ms_sum{{node=\"{}\"}} {:.3}", node, h.sum);
        let _ = writeln!(out, "fennel_engine_step_ms_count{{node=\"{}\"}} {}", node, h.count);
        out
    }
}
