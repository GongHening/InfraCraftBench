// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Engine configuration from the environment that deploy.py and node_engine.py prepare.

use std::env;
use std::path::PathBuf;
use std::str::FromStr;

#[derive(Clone, Debug)]
pub struct Config {
    pub node: String,
    pub socket: String,
    pub listen: String,
    pub model_dir: String,
    pub model_version: String,
    pub data_dir: PathBuf,
    /// The helper that owns the node's weight cache (registry/syncer.py).
    pub fetcher: String,
    pub registry_url: String,
    /// Shared secret of the services of this deployment.
    pub usage_token: String,
    pub max_running: usize,
    pub prefill_chunk: usize,
    pub watchdog_factor: f64,
    pub watchdog_margin_ns: f64,
}

fn required(name: &str) -> Result<String, String> {
    match env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => Err(format!("{} is required", name)),
    }
}

fn optional<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match env::var(name) {
        Ok(value) if !value.is_empty() => {
            value.parse::<T>().map_err(|_| format!("{} has an invalid value: {}", name, value))
        }
        _ => Ok(default),
    }
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        let config = Config {
            node: required("JUNIPER_NODE")?,
            socket: required("JUNIPER_DEVICE_SOCKET")?,
            listen: optional("JUNIPER_LISTEN", "0.0.0.0:8100".to_string())?,
            model_dir: required("JUNIPER_MODEL_DIR")?,
            model_version: optional("JUNIPER_MODEL_VERSION", "v1".to_string())?,
            data_dir: PathBuf::from(required("IDD_DATA_DIR")?),
            fetcher: required("JUNIPER_FETCH_ADAPTER")?,
            registry_url: required("JUNIPER_REGISTRY_URL")?,
            usage_token: required("JUNIPER_USAGE_TOKEN")?,
            max_running: optional("JUNIPER_MAX_RUNNING", 48usize)?,
            prefill_chunk: optional("JUNIPER_PREFILL_CHUNK", 2048usize)?,
            watchdog_factor: optional("JUNIPER_WATCHDOG_FACTOR", 1.25f64)?,
            watchdog_margin_ns: optional("JUNIPER_WATCHDOG_MARGIN_NS", 1.0e6f64)?,
        };
        // A Step has one token of each decoder, and prefills use what is left of the chunk.
        if config.max_running == 0 || config.prefill_chunk <= config.max_running {
            return Err("JUNIPER_MAX_RUNNING must be positive and below JUNIPER_PREFILL_CHUNK".to_string());
        }
        Ok(config)
    }
}
