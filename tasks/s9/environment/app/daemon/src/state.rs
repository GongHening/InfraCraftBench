// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Shared daemon state: known versions, pins and counters.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::config::Config;
use crate::store::Store;

#[derive(Clone, Debug, PartialEq)]
pub enum Phase {
    Downloading,
    Ready,
    Failed,
}

impl Phase {
    pub fn name(&self) -> &'static str {
        match self {
            Phase::Downloading => "downloading",
            Phase::Ready => "ready",
            Phase::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug)]
pub struct VersionState {
    pub model: String,
    pub version: String,
    pub rollout: String,
    pub phase: Phase,
    pub bytes_done: u64,
    pub bytes_total: u64,
    /// Milliseconds since the epoch of the last engine access (LRU input).
    pub last_access_ms: u64,
}

pub fn key(model: &str, version: &str) -> String {
    format!("{}/{}", model, version)
}

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Pins keep a version on disk while an engine uses it.
#[derive(Default)]
pub struct Pins {
    by_holder: HashMap<String, HashSet<String>>,
}

impl Pins {
    pub fn add(&mut self, holder: &str, model: &str, version: &str) {
        self.by_holder.entry(holder.to_string()).or_default().insert(format!("{}:{}", model, version));
    }

    pub fn remove_holder(&mut self, holder: &str) -> bool {
        self.by_holder.remove(holder).is_some()
    }

    pub fn is_pinned(&self, version_key: &str) -> bool {
        self.by_holder.values().any(|set| set.contains(version_key))
    }

    pub fn count(&self) -> usize {
        self.by_holder.values().map(|s| s.len()).sum()
    }

    pub fn entries(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (holder, set) in &self.by_holder {
            for k in set {
                out.push((holder.clone(), k.clone()));
            }
        }
        out.sort();
        out
    }
}

#[derive(Default)]
pub struct Counters {
    pub downloaded_mb: f64,
    pub peer_served_mb: f64,
    pub retries: u64,
    pub evictions: u64,
}

pub struct Daemon {
    pub cfg: Config,
    pub store: Store,
    pub versions: Mutex<HashMap<String, VersionState>>,
    pub pins: Mutex<Pins>,
    pub counters: Mutex<Counters>,
}

impl Daemon {
    pub fn new(cfg: Config, store: Store) -> Daemon {
        Daemon {
            cfg,
            store,
            versions: Mutex::new(HashMap::new()),
            pins: Mutex::new(Pins::default()),
            counters: Mutex::new(Counters::default()),
        }
    }

    pub fn phase(&self, model: &str, version: &str) -> Option<Phase> {
        self.versions.lock().unwrap().get(&key(model, version)).map(|v| v.phase.clone())
    }

    pub fn touch(&self, model: &str, version: &str) {
        if let Some(v) = self.versions.lock().unwrap().get_mut(&key(model, version)) {
            v.last_access_ms = now_ms();
        }
    }

    pub fn add_downloaded(&self, bytes: u64) {
        self.counters.lock().unwrap().downloaded_mb += bytes as f64 / (1024.0 * 1024.0);
    }
}
