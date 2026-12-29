// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Prometheus text exposition of the engine.

use crate::scheduler::Shared;
use std::fmt::Write;
use std::sync::atomic::Ordering;

/// Weights of sim-7b in HBM and of one adapter (simaccel.md section 2.1).
const MODEL_BYTES: u64 = 14_495_514_624;
const ADAPTER_BYTES: u64 = 128 * 1024 * 1024;

/// Adapter capacity left on the device: HBM that neither the model nor the KV pool uses.
pub fn adapter_capacity(hbm_bytes: u64, kv_blocks_total: u32, kv_block_bytes: u64) -> u64 {
    let pool = kv_blocks_total as u64 * kv_block_bytes;
    hbm_bytes.saturating_sub(pool).saturating_sub(MODEL_BYTES) / ADAPTER_BYTES
}

pub fn render(shared: &Shared) -> String {
    let limits = *shared.limits.lock().unwrap();
    let table = shared.adapters.lock().unwrap();
    let totals = shared.usage.lock().unwrap().totals();
    let node = &shared.node;
    let mut out = String::new();
    let _ = writeln!(out, "# TYPE juniper_engine_queued gauge");
    let _ = writeln!(out, "juniper_engine_queued{{node=\"{}\"}} {}", node, shared.queued.load(Ordering::Relaxed));
    let _ = writeln!(out, "# TYPE juniper_engine_running gauge");
    let _ = writeln!(out, "juniper_engine_running{{node=\"{}\"}} {}", node, shared.running.load(Ordering::Relaxed));
    let _ = writeln!(out, "# TYPE juniper_engine_steps_total counter");
    let _ = writeln!(out, "juniper_engine_steps_total{{node=\"{}\"}} {}", node, shared.steps.load(Ordering::Relaxed));
    let _ = writeln!(out, "# TYPE juniper_engine_resets_total counter");
    let _ = writeln!(out, "juniper_engine_resets_total{{node=\"{}\"}} {}", node, shared.resets.load(Ordering::Relaxed));
    let _ = writeln!(out, "# TYPE juniper_engine_tokens_total counter");
    let _ = writeln!(out, "juniper_engine_tokens_total{{node=\"{}\"}} {}", node, shared.tokens.load(Ordering::Relaxed));
    let _ = writeln!(out, "# TYPE juniper_engine_completion_tokens_total counter");
    let _ = writeln!(out, "juniper_engine_completion_tokens_total{{node=\"{}\"}} {}", node, totals.completion_tokens);
    let _ = writeln!(out, "# TYPE juniper_lora_slots_total gauge");
    let _ = writeln!(out, "juniper_lora_slots_total{{node=\"{}\"}} {}", node, limits.max_loras);
    let _ = writeln!(out, "# TYPE juniper_lora_slots_free gauge");
    let _ = writeln!(
        out,
        "juniper_lora_slots_free{{node=\"{}\"}} {}",
        node,
        adapter_capacity(limits.hbm_bytes, limits.kv_blocks_total, limits.kv_block_bytes)
    );
    let _ = writeln!(out, "# TYPE juniper_lora_loads_total counter");
    let _ = writeln!(out, "juniper_lora_loads_total{{node=\"{}\"}} {}", node, table.load_attempts);
    let _ = writeln!(out, "# TYPE juniper_lora_load_failures_total counter");
    let _ = writeln!(out, "juniper_lora_load_failures_total{{node=\"{}\"}} {}", node, table.load_failures);
    let _ = writeln!(out, "# TYPE juniper_lora_loaded gauge");
    let used = table.resident();
    let _ = writeln!(out, "# TYPE juniper_adapter_slots gauge");
    let _ = writeln!(out, "juniper_adapter_slots{{device={:?},state=\"used\"}} {}", node, used);
    let _ = writeln!(out, "juniper_adapter_slots{{device={:?},state=\"free\"}} {}", node, (limits.max_loras as usize).saturating_sub(used));
    let _ = writeln!(out, "# TYPE juniper_adapter_loads_total counter");
    let _ = writeln!(out, "juniper_adapter_loads_total{{device={:?},outcome=\"ok\"}} {}", node, table.actual_loads);
    let _ = writeln!(out, "juniper_adapter_loads_total{{device={:?},outcome=\"failed\"}} {}", node, table.actual_failures);
    let _ = writeln!(out, "# TYPE juniper_adapter_resident gauge");
    for adapter in &table.adapters {
        if adapter.handle != 0 {
            let _ = writeln!(out, "juniper_adapter_resident{{device={:?},tenant={:?},adapter={:?},version=\"{}\",release={:?}}} 1",
                node, adapter.tenant, adapter.name, adapter.public_version, adapter.release);
        }
        let _ = writeln!(
            out,
            "juniper_lora_loaded{{node=\"{}\",name=\"{}\"}} {}",
            node,
            adapter.name,
            if adapter.handle != 0 { 1 } else { 0 }
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::adapter_capacity;

    #[test]
    fn capacity_of_a_full_pool_is_zero() {
        // 24 GiB device with sim-7b: 1344 blocks of 8 MiB.
        assert_eq!(adapter_capacity(25_769_803_776, 1344, 8_388_608), 0);
    }
}
