// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Worker counters and Prometheus text rendering.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub struct Metrics {
    sources: Vec<String>,
    served: Vec<AtomicU64>,
    requests: Mutex<BTreeMap<u16, u64>>,
    packed_shards: AtomicU64,
    duplicates: AtomicU64,
}

impl Metrics {
    pub fn new(sources: Vec<String>) -> Metrics {
        let served = sources.iter().map(|_| AtomicU64::new(0)).collect();
        Metrics {
            sources,
            served,
            requests: Mutex::new(BTreeMap::new()),
            packed_shards: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
        }
    }

    pub fn served(&self, source: usize, count: usize) {
        if let Some(counter) = self.served.get(source) {
            counter.fetch_add(count as u64, Ordering::Relaxed);
        }
    }

    pub fn served_total(&self) -> u64 {
        self.served.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }

    pub fn request(&self, status: u16) {
        *self.requests.lock().unwrap().entry(status).or_insert(0) += 1;
    }

    pub fn packed(&self, duplicates: usize) {
        self.packed_shards.fetch_add(1, Ordering::Relaxed);
        self.duplicates.fetch_add(duplicates as u64, Ordering::Relaxed);
    }

    pub fn render(&self) -> String {
        let mut out = String::new();
        out.push_str("# HELP wren_worker_samples_served_total Samples handed to trainers.\n# TYPE wren_worker_samples_served_total counter\n");
        for (name, counter) in self.sources.iter().zip(&self.served) {
            let _ = writeln!(out, "wren_worker_samples_served_total{{source=\"{}\"}} {}", name, counter.load(Ordering::Relaxed));
        }
        out.push_str("# TYPE wren_worker_requests_total counter\n");
        for (code, count) in self.requests.lock().unwrap().iter() {
            let _ = writeln!(out, "wren_worker_requests_total{{code=\"{}\"}} {}", code, count);
        }
        out.push_str("# TYPE wren_worker_packed_shards_total counter\n");
        let _ = writeln!(out, "wren_worker_packed_shards_total {}", self.packed_shards.load(Ordering::Relaxed));
        out.push_str("# TYPE wren_worker_duplicates_dropped_total counter\n");
        let _ = writeln!(out, "wren_worker_duplicates_dropped_total {}", self.duplicates.load(Ordering::Relaxed));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_counters() {
        let m = Metrics::new(vec!["web".to_string(), "code".to_string()]);
        m.served(1, 4);
        m.request(200);
        m.request(200);
        let text = m.render();
        assert!(text.contains("wren_worker_samples_served_total{source=\"code\"} 4"));
        assert!(text.contains("wren_worker_requests_total{code=\"200\"} 2"));
        assert_eq!(m.served_total(), 4);
    }
}
