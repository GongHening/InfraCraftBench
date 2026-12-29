// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Version lookups against the adapter registry, cached per adapter name.

use crate::http;
use crate::json;
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub struct Resolver {
    base: String,
    ttl: Duration,
    cache: HashMap<String, (u32, Instant)>,
}

impl Resolver {
    pub fn new(base: &str, ttl_ms: u64) -> Resolver {
        Resolver {
            base: base.trim_end_matches('/').to_string(),
            ttl: Duration::from_millis(ttl_ms),
            cache: HashMap::new(),
        }
    }

    /// The version that `latest` of `name` points at, as the registry reported it within the
    /// cache lifetime. A registry outage falls back to the last known answer.
    pub fn latest(&mut self, name: &str) -> Option<u32> {
        if let Some((version, at)) = self.cache.get(name) {
            if at.elapsed() < self.ttl {
                return Some(*version);
            }
        }
        let path = format!("/internal/v1/resolve?name={}", name);
        match http::get(&self.base, &path, Duration::from_millis(1500)) {
            Ok((200, body)) => {
                let value = json::parse(&body).ok()?;
                let version = value.get("version").as_u64()? as u32;
                self.cache.insert(name.to_string(), (version, Instant::now()));
                Some(version)
            }
            Ok((status, _)) => {
                if status != 404 {
                    eprintln!("juniper-engine: registry answered {} for {}", status, name);
                }
                None
            }
            Err(error) => {
                eprintln!("juniper-engine: registry lookup failed: {}", error);
                self.cache.get(name).map(|(version, _)| *version)
            }
        }
    }
}
