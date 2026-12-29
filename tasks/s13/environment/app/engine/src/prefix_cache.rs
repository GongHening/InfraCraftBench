// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Block-level prefix cache, key schema hyk/1 (shared with the router's affinity hashing).
//!
//! A full 16-token block of a prompt is identified by the FNV-1a 64 chain over the token ids of
//! the prompt up to the end of that block. The cache maps a chain hash to the physical block that
//! holds its KV; running sequences hold references, unreferenced blocks are evicted LRU when the
//! cache is above its configured capacity. Hashes are published to the router's digest feed.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

pub const BLOCK: usize = 16;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// hyk/1 chain hashes of the first `blocks` full blocks.
pub fn chain_hashes(tokens: &[u32], blocks: usize) -> Vec<u64> {
    let n = blocks.min(tokens.len() / BLOCK);
    let mut out = Vec::with_capacity(n);
    let mut h = FNV_OFFSET;
    for b in 0..n {
        for t in &tokens[b * BLOCK..(b + 1) * BLOCK] {
            for byte in t.to_le_bytes() {
                h ^= byte as u64;
                h = h.wrapping_mul(FNV_PRIME);
            }
        }
        out.push(h);
    }
    out
}

struct Entry {
    block: u32,
    refs: u32,
    last_used: u64,
}

pub struct PrefixCache {
    entries: HashMap<u64, Entry>,
    capacity: usize,
    clock: u64,
    published: HashSet<u64>,
    feed: Arc<Mutex<Vec<u64>>>,
}

impl PrefixCache {
    pub fn new(capacity: usize, feed: Arc<Mutex<Vec<u64>>>) -> Self {
        PrefixCache { entries: HashMap::new(), capacity, clock: 0, published: HashSet::new(), feed }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Longest cached prefix of `hashes`; takes a reference on every returned block.
    pub fn acquire_prefix(&mut self, hashes: &[u64]) -> Vec<(u64, u32)> {
        self.clock += 1;
        let mut out = Vec::new();
        for h in hashes {
            match self.entries.get_mut(h) {
                Some(entry) => {
                    entry.refs += 1;
                    entry.last_used = self.clock;
                    out.push((*h, entry.block));
                }
                None => break,
            }
        }
        out
    }

    /// Offers a freshly written block. Returns true when the cache took the block over; the
    /// offering sequence then holds one reference instead of owning the block.
    pub fn insert(&mut self, hash: u64, block: u32) -> bool {
        if self.entries.contains_key(&hash) {
            return false;
        }
        self.clock += 1;
        self.entries.insert(hash, Entry { block, refs: 1, last_used: self.clock });
        if self.published.insert(hash) {
            if let Ok(mut feed) = self.feed.lock() {
                feed.push(hash);
            }
        }
        true
    }

    /// Drops one reference taken by acquire_prefix or insert.
    pub fn release(&mut self, hash: u64) {
        self.clock += 1;
        if let Some(entry) = self.entries.get_mut(&hash) {
            entry.refs = entry.refs.saturating_sub(1);
            entry.last_used = self.clock;
        }
    }

    /// Evicts unreferenced entries, least recently used first, until the cache fits its capacity.
    /// Returns the blocks the caller must free on the device.
    pub fn evict_to_capacity(&mut self) -> Vec<u32> {
        if self.entries.len() <= self.capacity {
            return Vec::new();
        }
        let mut idle: Vec<(u64, u64)> = self
            .entries
            .iter()
            .filter(|(_, e)| e.refs == 0)
            .map(|(h, e)| (e.last_used, *h))
            .collect();
        idle.sort_unstable();
        let excess = self.entries.len() - self.capacity;
        let mut freed = Vec::new();
        for (_, h) in idle.into_iter().take(excess) {
            if let Some(entry) = self.entries.remove(&h) {
                freed.push(entry.block);
            }
        }
        freed
    }

    /// After the device dropped every sequence (Reset during a reload), no reference survives.
    pub fn drop_references(&mut self) {
        for entry in self.entries.values_mut() {
            entry.refs = 0;
        }
    }

    /// Forgets everything (device fault: all KV is gone).
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_is_prefix_stable() {
        let tokens: Vec<u32> = (0..40).collect();
        let a = chain_hashes(&tokens, 10);
        let b = chain_hashes(&tokens[..32], 10);
        assert_eq!(a.len(), 2);
        assert_eq!(a, b);
    }

    #[test]
    fn eviction_skips_referenced_blocks() {
        let feed = Arc::new(Mutex::new(Vec::new()));
        let mut cache = PrefixCache::new(1, feed.clone());
        assert!(cache.insert(1, 10));
        assert!(cache.insert(2, 20));
        cache.release(1);
        assert_eq!(cache.evict_to_capacity(), vec![10]);
        assert_eq!(cache.len(), 1);
        assert_eq!(feed.lock().unwrap().len(), 2);
    }

    #[test]
    fn prefix_stops_at_first_miss() {
        let mut cache = PrefixCache::new(8, Arc::new(Mutex::new(Vec::new())));
        cache.insert(1, 10);
        cache.insert(3, 30);
        assert_eq!(cache.acquire_prefix(&[1, 2, 3]), vec![(1, 10)]);
    }
}
