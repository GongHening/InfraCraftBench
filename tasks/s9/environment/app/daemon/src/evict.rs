// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Background LRU eviction of whole version directories.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crate::state::{key, Daemon, Phase, VersionState};

pub fn run(d: Arc<Daemon>) {
    loop {
        thread::sleep(Duration::from_secs(d.cfg.evict_interval_secs));
        let n = evict_once(&d);
        if n > 0 {
            eprintln!("brambled: evicted {} version(s)", n);
        }
    }
}

/// Evicts least recently used ready versions until the cache fits again.
pub fn evict_once(d: &Daemon) -> usize {
    let capacity = d.cfg.capacity_bytes();
    let mut used = d.store.used_bytes();
    if used <= capacity {
        return 0;
    }
    let mut candidates: Vec<VersionState> =
        d.versions.lock().unwrap().values().filter(|v| v.phase == Phase::Ready).cloned().collect();
    candidates.sort_by_key(|v| v.last_access_ms);
    let mut evicted = 0;
    for v in candidates {
        if used <= capacity {
            break;
        }
        let k = key(&v.model, &v.version);
        if d.pins.lock().unwrap().is_pinned(&k) {
            continue;
        }
        match d.store.remove_version(&v.model, &v.version) {
            Ok(()) => {
                d.versions.lock().unwrap().remove(&k);
                d.counters.lock().unwrap().evictions += 1;
                evicted += 1;
                used = d.store.used_bytes();
            }
            Err(e) => eprintln!("brambled: evict {}: {}", k, e),
        }
    }
    evicted
}
