// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Prometheus text exposition of the engine.

use crate::scheduler::Shared;
use std::fmt::{Display, Write};
use std::sync::atomic::Ordering;

/// One metric with a sample per label set.
fn family<V: Display>(out: &mut String, name: &str, kind: &str, samples: impl IntoIterator<Item = (String, V)>) {
    let _ = writeln!(out, "# TYPE {} {}", name, kind);
    for (labels, value) in samples {
        let _ = writeln!(out, "{}{{{}}} {}", name, labels, value);
    }
}

pub fn render(shared: &Shared) -> String {
    let table = shared.adapters.lock().unwrap();
    let slots = shared.limits.lock().unwrap().max_loras as usize;
    let completion_tokens = shared.usage.lock().unwrap().totals().completion_tokens;
    let used = table.adapters.len();
    let free = slots.saturating_sub(used);
    let node = format!("node={:?}", shared.node);
    let device = format!("device={:?}", shared.node);
    let mut out = String::new();
    for (name, kind, value) in [
        ("juniper_engine_queued", "gauge", shared.queued.load(Ordering::Relaxed) as u64),
        ("juniper_engine_running", "gauge", shared.running.load(Ordering::Relaxed) as u64),
        ("juniper_engine_steps_total", "counter", shared.steps.load(Ordering::Relaxed)),
        ("juniper_engine_resets_total", "counter", shared.resets.load(Ordering::Relaxed)),
        ("juniper_engine_tokens_total", "counter", shared.tokens.load(Ordering::Relaxed)),
        ("juniper_engine_completion_tokens_total", "counter", completion_tokens),
        ("juniper_lora_slots_total", "gauge", slots as u64),
        ("juniper_lora_slots_free", "gauge", free as u64),
        ("juniper_lora_loads_total", "counter", table.load_calls),
        ("juniper_lora_load_failures_total", "counter", table.failed_calls),
    ] {
        family(&mut out, name, kind, [(node.clone(), value)]);
    }
    let slots_in = |state: &str, count: usize| (format!("{},state={:?}", device, state), count);
    family(&mut out, "juniper_adapter_slots", "gauge", [slots_in("used", used), slots_in("free", free)]);
    let loads = |outcome: &str, count: u64| (format!("{},outcome={:?}", device, outcome), count);
    let counts = [loads("ok", table.loads_ok), loads("failed", table.loads_failed)];
    family(&mut out, "juniper_adapter_loads_total", "counter", counts);
    // The catalog names an adapter that was left by an earlier process.
    let resident = table.adapters.iter().map(|adapter| &adapter.id).filter(|id| id.version != 0).map(|id| {
        let labels = format!(
            "{},tenant={:?},adapter={:?},version=\"{}\",release={:?}",
            device, id.tenant, id.name, id.version, id.release
        );
        (labels, 1)
    });
    family(&mut out, "juniper_adapter_resident", "gauge", resident);
    out
}

#[cfg(test)]
mod tests {
    use super::family;

    #[test]
    fn a_family_has_one_type_line() {
        let mut out = String::new();
        family(&mut out, "slots", "gauge", [("state=\"used\"".to_string(), 3), ("state=\"free\"".to_string(), 5)]);
        assert_eq!(out, "# TYPE slots gauge\nslots{state=\"used\"} 3\nslots{state=\"free\"} 5\n");
    }
}
