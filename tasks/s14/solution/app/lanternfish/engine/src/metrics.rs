// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Prometheus text exposition for the engine port.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

#[derive(Default)]
struct Inner {
    requests: BTreeMap<String, u64>,
    hit_tokens: BTreeMap<(u64, &'static str), u64>,
    owner_entries: BTreeMap<u64, u64>,
    shared_entries: u64,
    lookups: u64,
    steps: u64,
    step_seconds: f64,
    step_entries: u64,
    kv_blocks_total: u32,
    block_tokens: u32,
    free_blocks: u64,
    waiting: u64,
    running: u64,
    evicted_blocks: u64,
}

pub struct Metrics {
    node: String,
    inner: Mutex<Inner>,
}

impl Metrics {
    pub fn new(node: &str) -> Metrics {
        Metrics { node: node.to_string(), inner: Mutex::new(Inner::default()) }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    pub fn set_device(&self, kv_blocks_total: u32, block_tokens: u32) {
        let mut inner = self.lock();
        inner.kv_blocks_total = kv_blocks_total;
        inner.block_tokens = block_tokens;
    }

    pub fn inc_request(&self, outcome: &str) {
        let mut inner = self.lock();
        let outcome = if outcome == "cancelled" { "error" } else { outcome };
        *inner.requests.entry(outcome.to_string()).or_insert(0) += 1;
    }

    pub fn cache_lookup(&self, tenant: u64, private_tokens: usize, shared_tokens: usize) {
        let mut inner = self.lock();
        inner.lookups += 1;
        *inner.hit_tokens.entry((tenant, "tenant")).or_default() += private_tokens as u64;
        *inner.hit_tokens.entry((tenant, "shared")).or_default() += shared_tokens as u64;
    }

    pub fn set_cache(&self, owners: BTreeMap<u64, u64>, evicted_blocks: u64) {
        let mut inner = self.lock();
        inner.owner_entries = owners;
        inner.evicted_blocks = evicted_blocks;
    }

    pub fn set_shared_cache(&self, unreferenced: usize) {
        self.lock().shared_entries = unreferenced as u64;
    }

    pub fn observe_step(&self, elapsed: Duration, entries: usize) {
        let mut inner = self.lock();
        inner.steps += 1;
        inner.step_seconds += elapsed.as_secs_f64();
        inner.step_entries += entries as u64;
    }

    pub fn set_queue(&self, waiting: usize, running: usize, free_blocks: usize) {
        let mut inner = self.lock();
        inner.waiting = waiting as u64;
        inner.running = running as u64;
        inner.free_blocks = free_blocks as u64;
    }

    pub fn render(&self) -> String {
        let inner = self.lock();
        let node = &self.node;
        let mut out = String::new();
        let _ = writeln!(out, "# HELP lf_engine_requests_total Generate requests by outcome.");
        let _ = writeln!(out, "# TYPE lf_engine_requests_total counter");
        for (outcome, value) in &inner.requests {
            let _ = writeln!(out, "lf_engine_requests_total{{device=\"{}\",outcome=\"{}\"}} {}", node, outcome, value);
        }
        let _ = writeln!(out, "# TYPE lf_engine_cache_lookups_total counter");
        let _ = writeln!(out, "lf_engine_cache_lookups_total{{device=\"{}\"}} {}", node, inner.lookups);
        let _ = writeln!(out, "# TYPE lf_cache_hit_tokens_total counter");
        for ((tenant, namespace), value) in &inner.hit_tokens {
            let _ = writeln!(out, "lf_cache_hit_tokens_total{{tenant=\"{}\",namespace=\"{}\"}} {}", tenant, namespace, value);
        }
        let _ = writeln!(out, "# TYPE lf_cache_blocks gauge");
        for (owner, value) in &inner.owner_entries {
            let _ = writeln!(out, "lf_cache_blocks{{tenant=\"{}\",namespace=\"tenant\"}} {}", owner, value);
        }
        let _ = writeln!(out, "lf_cache_blocks{{tenant=\"none\",namespace=\"shared\"}} {}", inner.shared_entries);
        let _ = writeln!(out, "# TYPE lf_engine_cache_evicted_blocks_total counter");
        let _ = writeln!(out, "lf_engine_cache_evicted_blocks_total{{device=\"{}\"}} {}", node, inner.evicted_blocks);
        let _ = writeln!(out, "# TYPE lf_engine_steps_total counter");
        let _ = writeln!(out, "lf_engine_steps_total{{device=\"{}\"}} {}", node, inner.steps);
        let _ = writeln!(out, "# TYPE lf_engine_step_seconds_total counter");
        let _ = writeln!(out, "lf_engine_step_seconds_total{{device=\"{}\"}} {:.6}", node, inner.step_seconds);
        let _ = writeln!(out, "# TYPE lf_engine_step_entries_total counter");
        let _ = writeln!(out, "lf_engine_step_entries_total{{device=\"{}\"}} {}", node, inner.step_entries);
        let _ = writeln!(out, "# TYPE lf_engine_kv_blocks gauge");
        let _ = writeln!(out, "lf_engine_kv_blocks{{device=\"{}\",outcome=\"ok\"}} {}", node, inner.kv_blocks_total);
        let _ = writeln!(out, "# TYPE lf_engine_free_blocks gauge");
        let _ = writeln!(out, "lf_engine_free_blocks{{device=\"{}\"}} {}", node, inner.free_blocks);
        let _ = writeln!(out, "# TYPE lf_engine_waiting gauge");
        let _ = writeln!(out, "lf_engine_waiting{{device=\"{}\"}} {}", node, inner.waiting);
        let _ = writeln!(out, "# TYPE lf_engine_running gauge");
        let _ = writeln!(out, "lf_engine_running{{device=\"{}\"}} {}", node, inner.running);
        let _ = writeln!(out, "# TYPE lf_engine_block_tokens gauge");
        let _ = writeln!(out, "lf_engine_block_tokens{{device=\"{}\"}} {}", node, inner.block_tokens);
        out
    }
}
