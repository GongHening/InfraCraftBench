// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Follows the registry's catalog: which versions are deleted and which are pinned.
//!
//! The poll that brings the news also carries the load lease of registry/leases.py. Adapters may be loaded only while
//! the lease lasts and only when the news that came with it has been applied. That is what lets the registry
//! acknowledge a deletion: from then on no engine starts a load of the version.

use crate::adapters::AdapterRef;
use crate::config::Config;
use crate::http;
use crate::json::{self, Value};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const POLL_TIMEOUT: Duration = Duration::from_secs(2);
const RETRY_PAUSE: Duration = Duration::from_millis(100);

pub struct Version {
    pub id: AdapterRef,
    pub deleted: bool,
    pub pinned: bool,
    /// The node that keeps the pinned version loaded.
    pub pin_node: Option<String>,
}

pub struct Inventory {
    pub revision: u64,
    pub versions: Vec<Version>,
}

struct Reply {
    revision: u64,
    lease: Duration,
    /// Absent when the revision is the one that the poll reported as applied.
    versions: Option<Vec<Version>>,
}

#[derive(Default)]
struct State {
    inventory: Option<Inventory>,
    announced: u64,
    applied: u64,
    lease_end: Option<Instant>,
}

#[derive(Default)]
pub struct Catalog {
    state: Mutex<State>,
    applied: Condvar,
}

impl Catalog {
    /// Starts to follow the registry on a thread of its own.
    pub fn follow(config: &Config) -> Arc<Catalog> {
        let catalog = Arc::new(Catalog::default());
        let follower = catalog.clone();
        let config = config.clone();
        thread::spawn(move || follower.run(&config));
        catalog
    }

    /// An inventory that has not been applied yet. Report it with `mark_applied` when it is.
    pub fn take(&self) -> Option<Inventory> {
        self.state.lock().unwrap().inventory.take()
    }

    pub fn mark_applied(&self, revision: u64) {
        self.state.lock().unwrap().applied = revision;
        self.applied.notify_all();
    }

    /// Whether a LoadLoRA may start now.
    pub fn may_load(&self) -> bool {
        let state = self.state.lock().unwrap();
        state.applied == state.announced && state.lease_end.is_some_and(|end| Instant::now() < end)
    }

    fn receive(&self, sent: Instant, reply: Reply) {
        let mut state = self.state.lock().unwrap();
        state.announced = reply.revision;
        state.lease_end = Some(sent + reply.lease);
        state.inventory = reply.versions.map(|versions| Inventory { revision: reply.revision, versions });
    }

    fn run(&self, config: &Config) {
        let mut reachable = true;
        loop {
            let applied = {
                let state = self.state.lock().unwrap();
                self.applied.wait_while(state, |state| state.applied != state.announced).unwrap().applied
            };
            let sent = Instant::now();
            match poll(config, applied) {
                Ok(reply) => {
                    self.receive(sent, reply);
                    reachable = true;
                }
                Err(error) => {
                    if reachable {
                        eprintln!("juniper-engine: catalog: {}", error);
                    }
                    reachable = false;
                    thread::sleep(RETRY_PAUSE);
                }
            }
        }
    }
}

fn poll(config: &Config, applied: u64) -> Result<Reply, String> {
    let path = format!("/internal/v2/engine-inventory?node={}&applied={}", config.node, applied);
    let (status, body) = http::get(&config.registry_url, &path, POLL_TIMEOUT, &config.usage_token)?;
    if status != 200 {
        return Err(format!("the registry answered {}", status));
    }
    parse(&json::parse(&body)?)
        .filter(|reply| reply.revision == applied || reply.versions.is_some())
        .ok_or_else(|| "malformed inventory".to_string())
}

fn parse(reply: &Value) -> Option<Reply> {
    let versions = match reply.get("releases") {
        Value::Null => None,
        rows => Some(rows.as_array().iter().map(parse_version).collect::<Option<Vec<Version>>>()?),
    };
    Some(Reply {
        revision: reply.get("revision").as_u64()?,
        lease: Duration::from_millis(reply.get("lease_ms").as_u64()?),
        versions,
    })
}

fn parse_version(row: &Value) -> Option<Version> {
    Some(Version {
        id: AdapterRef::from_json(row)?,
        deleted: row.get("deleted").as_bool()?,
        pinned: row.get("pinned").as_bool()?,
        pin_node: row.get("pin_node").as_str().map(str::to_owned),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(text: &str) -> Reply {
        parse(&json::parse(text.as_bytes()).unwrap()).unwrap()
    }

    #[test]
    fn news_stop_loads_until_they_are_applied() {
        let catalog = Catalog::default();
        assert!(!catalog.may_load());
        let news = r#"{"revision":7,"lease_ms":60000,"releases":[{"tenant":"acme","name":"guide","version":2,
            "release":"guide-r2","deleted":true,"pinned":false,"pin_node":null}]}"#;
        catalog.receive(Instant::now(), reply(news));
        assert!(!catalog.may_load());
        let inventory = catalog.take().unwrap();
        assert!(inventory.versions[0].deleted && inventory.versions[0].id.release == "guide-r2");
        assert!(!catalog.may_load());
        catalog.mark_applied(inventory.revision);
        assert!(catalog.may_load());
    }

    #[test]
    fn a_lease_counts_from_the_sending_of_the_poll() {
        let catalog = Catalog::default();
        catalog.mark_applied(7);
        let unchanged = || reply(r#"{"revision":7,"lease_ms":0}"#);
        catalog.receive(Instant::now() + Duration::from_secs(60), unchanged());
        assert!(catalog.may_load() && catalog.take().is_none());
        catalog.receive(Instant::now(), unchanged());
        assert!(!catalog.may_load());
    }
}
