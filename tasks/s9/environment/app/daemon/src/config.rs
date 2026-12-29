// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Daemon configuration, rendered from the inventory by scripts/render_config.py.

use std::fs;
use std::path::PathBuf;

use crate::json::{self, Value};

#[derive(Clone, Debug)]
pub struct PeerRef {
    pub id: String,
    pub addr: String,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub node_id: String,
    pub listen: String,
    pub peer_listen: String,
    pub cache_dir: PathBuf,
    /// Cache budget in MB as configured by ops (see capacity_bytes).
    pub cache_capacity_mb: u64,
    pub origin_url: String,
    pub controller_url: String,
    pub peer_assist: bool,
    pub peers: Vec<PeerRef>,
    pub file_timeout_secs: u64,
    pub max_retries: u32,
    pub retry_delay_ms: u64,
    pub parallel_files: usize,
    pub verify_downloads: bool,
    pub evict_interval_secs: u64,
}

fn required(v: &Value, key: &str) -> Result<String, String> {
    v.str_field(key).ok_or_else(|| format!("config: missing string {}", key))
}

fn number(v: &Value, key: &str, default: i64) -> Result<i64, String> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(default),
        Some(x) => x.as_i64().ok_or_else(|| format!("config: {} must be an integer", key)),
    }
}

impl Config {
    pub fn load(path: &str) -> Result<Config, String> {
        let text = fs::read_to_string(path).map_err(|e| format!("config {}: {}", path, e))?;
        let v = json::parse(&text)?;
        let mut peers = Vec::new();
        if let Some(items) = v.get("peers").and_then(|p| p.as_array()) {
            for item in items {
                peers.push(PeerRef { id: required(item, "id")?, addr: required(item, "addr")? });
            }
        }
        let cfg = Config {
            node_id: required(&v, "node_id")?,
            listen: required(&v, "listen")?,
            peer_listen: required(&v, "peer_listen")?,
            cache_dir: PathBuf::from(required(&v, "cache_dir")?),
            cache_capacity_mb: number(&v, "cache_capacity_mb", 20480)?.max(0) as u64,
            origin_url: required(&v, "origin_url")?,
            controller_url: required(&v, "controller_url")?,
            peer_assist: v.get("peer_assist").and_then(|b| b.as_bool()).unwrap_or(false),
            peers,
            file_timeout_secs: number(&v, "file_timeout_secs", 30)?.max(1) as u64,
            max_retries: number(&v, "max_retries", 6)?.max(0) as u32,
            retry_delay_ms: number(&v, "retry_delay_ms", 2000)?.max(0) as u64,
            parallel_files: number(&v, "parallel_files", 4)?.max(1) as usize,
            verify_downloads: v.get("verify_downloads").and_then(|b| b.as_bool()).unwrap_or(false),
            evict_interval_secs: number(&v, "evict_interval_secs", 10)?.max(1) as u64,
        };
        Ok(cfg)
    }

    /// Bytes the cache may hold. Ops sizes caches in decimal MB like the disks.
    pub fn capacity_bytes(&self) -> u64 {
        self.cache_capacity_mb * 1_000_000
    }
}
