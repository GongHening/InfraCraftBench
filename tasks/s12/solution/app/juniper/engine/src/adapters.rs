// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The adapter set of this engine. Juniper 1.x serves the static adapters of its node
//! configuration: each is loaded once at start-up (and again after a device recovery) and stays
//! resident, so a request only has to find the handle of its adapter.

use crate::config::StaticAdapter;
use crate::device::Device;

#[derive(Clone, Debug)]
pub struct Adapter {
    pub name: String,
    pub tenant: String,
    pub public_version: u32,
    pub release: String,
    pub lora_id: String,
    pub version: String,
    pub path: String,
    pub handle: u32,
}

#[derive(Default)]
pub struct AdapterTable {
    pub adapters: Vec<Adapter>,
    pub load_attempts: u64,
    pub load_failures: u64,
    pub actual_loads: u64,
    pub actual_failures: u64,
}

/// A device release is `<lora_id>-<version>`, cut at its last hyphen (simaccel.md section 2.1).
pub fn counts_as_failure(error: &crate::device::DeviceError) -> bool {
    use crate::device::*;
    error.reason == REASON_BAD_WEIGHTS || matches!(error.code, ERR_ABORTED | ERR_DEVICE_ERROR)
}

pub fn split_release(release: &str) -> Option<(String, String)> {
    let at = release.rfind('-')?;
    if at == 0 || at + 1 >= release.len() {
        return None;
    }
    Some((release[..at].to_string(), release[at + 1..].to_string()))
}

/// Registry convention for the release of an adapter version.
pub fn release_name(adapter: &str, version: u32) -> String {
    format!("{}-v{}", adapter, version)
}

impl AdapterTable {
    pub fn from_static(items: &[StaticAdapter]) -> AdapterTable {
        let mut table = AdapterTable::default();
        for item in items {
            match split_release(&item.release) {
                Some((lora_id, version)) => table.adapters.push(Adapter {
                    name: item.name.clone(),
                    tenant: "acme".to_owned(),
                    public_version: version.trim_start_matches('v').parse().unwrap_or(1),
                    release: item.release.clone(),
                    lora_id,
                    version,
                    path: item.path.clone(),
                    handle: 0,
                }),
                None => eprintln!("juniper-engine: ignoring adapter {} with malformed release {}", item.name, item.release),
            }
        }
        table
    }

    /// Loads every configured adapter that the device offers.
    pub fn load_all(&mut self, device: &mut Device) {
        for adapter in self.adapters.iter_mut() {
            if !device.may_offer_release(&adapter.release) {
                eprintln!(
                    "juniper-engine: adapter {} ({}) is not offered by the device; it stays unavailable",
                    adapter.name, adapter.release
                );
                adapter.handle = 0;
                continue;
            }
            self.load_attempts += 1;
            match device.load_lora(&adapter.lora_id, &adapter.version, &adapter.path) {
                Ok((handle, already, _free)) => {
                    adapter.handle = handle;
                    self.actual_loads += u64::from(!already);
                }
                Err(error) => {
                    self.load_failures += 1;
                    self.actual_failures += u64::from(counts_as_failure(&error));
                    adapter.handle = 0;
                    eprintln!("juniper-engine: loading {} failed: {}", adapter.release, error.message);
                }
            }
        }
    }

    pub fn by_release(&self, release: &str) -> Option<&Adapter> {
        self.adapters.iter().find(|adapter| adapter.release == release && adapter.handle != 0)
    }

    pub fn by_name(&self, name: &str) -> Option<&Adapter> {
        self.adapters.iter().find(|adapter| adapter.name == name && adapter.handle != 0)
    }

    pub fn resident(&self) -> usize {
        self.adapters.iter().filter(|adapter| adapter.handle != 0).count()
    }
}

#[cfg(test)]
mod tests {
    use super::{release_name, split_release};

    #[test]
    fn splits_at_the_last_hyphen() {
        assert_eq!(split_release("sql-helper-v1"), Some(("sql-helper".to_string(), "v1".to_string())));
        assert_eq!(split_release("plain"), None);
        assert_eq!(release_name("summarizer", 1), "summarizer-v1");
    }
}
