// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The adapters that are loaded on the device.

use crate::device::{DeviceError, ERR_ABORTED, ERR_DEVICE_ERROR, REASON_BAD_WEIGHTS};
use crate::json::Value;
use std::time::Instant;

/// One adapter version: its public name within a tenant and the device release that it is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterRef {
    pub tenant: String,
    pub name: String,
    pub version: u32,
    pub release: String,
}

impl AdapterRef {
    /// The registry's inventory and the router's requests describe an adapter by the same members.
    pub fn from_json(value: &Value) -> Option<AdapterRef> {
        Some(AdapterRef {
            tenant: value.get("tenant").as_str()?.to_owned(),
            name: value.get("name").as_str()?.to_owned(),
            version: u32::try_from(value.get("version").as_u64()?).ok()?,
            release: value.get("release").as_str()?.to_owned(),
        })
    }

    /// An adapter that was found on the device, with version 0. The next inventory names it.
    pub fn unnamed(release: String) -> AdapterRef {
        AdapterRef { tenant: String::new(), name: release.clone(), version: 0, release }
    }
}

#[derive(Clone, Debug)]
pub struct Adapter {
    pub id: AdapterRef,
    pub handle: u32,
    pub used: Instant,
}

/// The loaded adapters and the LoadLoRA calls since the process started.
#[derive(Default)]
pub struct AdapterTable {
    pub adapters: Vec<Adapter>,
    pub load_calls: u64,
    pub failed_calls: u64,
    /// Loads that the device started, by outcome. A refused call starts none.
    pub loads_ok: u64,
    pub loads_failed: u64,
}

impl AdapterTable {
    /// The device handle of a loaded release, which counts as used now.
    pub fn use_handle(&mut self, release: &str) -> Option<u32> {
        let adapter = self.adapters.iter_mut().find(|adapter| adapter.id.release == release)?;
        adapter.used = Instant::now();
        Some(adapter.handle)
    }

    pub fn insert(&mut self, id: AdapterRef, handle: u32) {
        self.adapters.push(Adapter { id, handle, used: Instant::now() });
    }

    pub fn remove(&mut self, release: &str) {
        self.adapters.retain(|adapter| adapter.id.release != release);
    }

    pub fn count_load(&mut self, already_loaded: bool) {
        self.load_calls += 1;
        self.loads_ok += u64::from(!already_loaded);
    }

    pub fn count_failure(&mut self, error: &DeviceError) {
        let started = error.reason == REASON_BAD_WEIGHTS || matches!(error.code, ERR_ABORTED | ERR_DEVICE_ERROR);
        self.load_calls += 1;
        self.failed_calls += 1;
        self.loads_failed += u64::from(started);
    }
}

/// (lora_id, version) of a device release, which is cut at its last hyphen (simaccel.md section 2.1).
pub fn split_release(release: &str) -> Option<(&str, &str)> {
    release.rsplit_once('-').filter(|(lora_id, version)| !lora_id.is_empty() && !version.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::device::ERR_BUSY;

    #[test]
    fn splits_at_the_last_hyphen() {
        assert_eq!(split_release("sql-helper-v1"), Some(("sql-helper", "v1")));
        assert_eq!(split_release("plain"), None);
        assert_eq!(split_release("-v1"), None);
    }

    #[test]
    fn counts_only_loads_that_the_device_started() {
        let mut table = AdapterTable::default();
        let failure = |code, reason| DeviceError { code, reason, message: String::new() };
        table.count_load(false);
        table.count_load(true);
        table.count_failure(&failure(ERR_BUSY, 0));
        table.count_failure(&failure(ERR_ABORTED, 0));
        assert_eq!((table.load_calls, table.failed_calls), (4, 2));
        assert_eq!((table.loads_ok, table.loads_failed), (1, 1));
    }
}
