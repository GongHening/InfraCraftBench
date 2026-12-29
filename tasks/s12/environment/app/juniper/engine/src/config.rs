// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Engine configuration from the environment that deploy/node_engine.py prepares.

use std::env;
use std::str::FromStr;

#[derive(Clone, Debug)]
pub struct StaticAdapter {
    pub name: String,
    pub release: String,
    pub path: String,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub node: String,
    pub socket: String,
    pub listen: String,
    pub model_dir: String,
    pub model_version: String,
    pub registry_url: String,
    pub static_adapters: Vec<StaticAdapter>,
    pub max_running: usize,
    pub prefill_chunk: usize,
    pub watchdog_factor: f64,
    pub watchdog_margin_ns: f64,
    pub resolve_ttl_ms: u64,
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
        let static_adapters = parse_static(&env::var("JUNIPER_STATIC_ADAPTERS").unwrap_or_default())?;
        let config = Config {
            node: required("JUNIPER_NODE")?,
            socket: required("JUNIPER_DEVICE_SOCKET")?,
            listen: optional("JUNIPER_LISTEN", "0.0.0.0:8100".to_string())?,
            model_dir: required("JUNIPER_MODEL_DIR")?,
            model_version: optional("JUNIPER_MODEL_VERSION", "v1".to_string())?,
            registry_url: required("JUNIPER_REGISTRY_URL")?,
            static_adapters,
            max_running: optional("JUNIPER_MAX_RUNNING", 48usize)?,
            prefill_chunk: optional("JUNIPER_PREFILL_CHUNK", 2048usize)?,
            watchdog_factor: optional("JUNIPER_WATCHDOG_FACTOR", 1.25f64)?,
            watchdog_margin_ns: optional("JUNIPER_WATCHDOG_MARGIN_NS", 1.0e6f64)?,
            resolve_ttl_ms: optional("JUNIPER_RESOLVE_TTL_MS", 30000u64)?,
        };
        if config.max_running == 0 || config.prefill_chunk == 0 {
            return Err("JUNIPER_MAX_RUNNING and JUNIPER_PREFILL_CHUNK must be positive".to_string());
        }
        Ok(config)
    }
}

/// `name=release=/abs/path;...`, written by deploy/node_engine.py from the registry's static list.
pub fn parse_static(spec: &str) -> Result<Vec<StaticAdapter>, String> {
    let mut out = Vec::new();
    for item in spec.split(';').map(str::trim).filter(|item| !item.is_empty()) {
        let mut parts = item.splitn(3, '=');
        let name = parts.next().unwrap_or("").to_string();
        let release = parts.next().unwrap_or("").to_string();
        let path = parts.next().unwrap_or("").to_string();
        if name.is_empty() || release.is_empty() || !path.starts_with('/') {
            return Err(format!("bad JUNIPER_STATIC_ADAPTERS entry: {}", item));
        }
        out.push(StaticAdapter { name, release, path });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::parse_static;

    #[test]
    fn parses_static_adapter_list() {
        let parsed = parse_static("summarizer=summarizer-v1=/data/juniper/adapters/summarizer-v1; sql-helper=sql-helper-v1=/d/x").unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[1].release, "sql-helper-v1");
        assert!(parse_static("broken").is_err());
    }
}
