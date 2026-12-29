// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Prefix cache of full KV blocks.
//!
//! A full prompt block is identified by a chained block key: the key of block `j` folds the key
//! of block `j - 1` and the token ids of block `j`, so equal prompt prefixes produce equal key
//! chains and share physical blocks. Keys are 32 bits wide to keep the index compact (the cache
//! holds at most a few thousand blocks per device). Entries are reference counted while running
//! sequences map them, and unreferenced entries are evicted least recently used first when the
//! scheduler needs blocks.

use std::collections::{BTreeMap, HashMap};

pub const ROOT_KEY: u32 = 0;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Key of one full block given the key of its parent block.
pub fn block_key(parent: u32, tokens: &[u32]) -> u32 {
    let mut h = FNV_OFFSET;
    for byte in parent.to_le_bytes() {
        h ^= byte as u64;
        h = h.wrapping_mul(FNV_PRIME);
    }
    for token in tokens {
        for byte in token.to_le_bytes() {
            h ^= byte as u64;
            h = h.wrapping_mul(FNV_PRIME);
        }
    }
    ((h >> 32) ^ h) as u32
}

/// Keys of the first `blocks` full blocks of `tokens`.
pub fn chain_keys(tokens: &[u32], block_tokens: usize, blocks: usize) -> Vec<u32> {
    let mut keys = Vec::with_capacity(blocks);
    let mut parent = ROOT_KEY;
    for j in 0..blocks {
        let key = block_key(parent, &tokens[j * block_tokens..(j + 1) * block_tokens]);
        keys.push(key);
        parent = key;
    }
    keys
}

#[derive(Debug, Clone)]
pub struct Entry {
    pub block: u32,
    /// Tenant whose request computed the block (reported to billing for cache-hit credits).
    pub owner: u64,
    pub refs: u32,
    pub last_used: u64,
    pub root: u32,
    pub depth: u32,
}

#[derive(Debug, Default)]
pub struct Lookup {
    pub blocks: Vec<u32>,
    pub keys: Vec<u32>,
    pub owner: u64,
}

pub struct PrefixCache {
    entries: HashMap<u32, Entry>,
    clock: u64,
    pub hit_blocks: u64,
    pub lookups: u64,
    pub evicted: u64,
}

impl PrefixCache {
    pub fn new() -> PrefixCache {
        PrefixCache { entries: HashMap::new(), clock: 0, hit_blocks: 0, lookups: 0, evicted: 0 }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Longest cached prefix of `keys`; every returned entry is pinned until `release`.
    pub fn lookup(&mut self, keys: &[u32]) -> Lookup {
        self.lookups += 1;
        self.clock += 1;
        let now = self.clock;
        let mut found = Lookup::default();
        for key in keys {
            match self.entries.get_mut(key) {
                Some(entry) => {
                    entry.refs += 1;
                    entry.last_used = now;
                    found.blocks.push(entry.block);
                    found.keys.push(*key);
                    found.owner = entry.owner;
                }
                None => break,
            }
        }
        self.hit_blocks += found.blocks.len() as u64;
        found
    }

    pub fn release(&mut self, keys: &[u32]) {
        for key in keys {
            if let Some(entry) = self.entries.get_mut(key) {
                entry.refs = entry.refs.saturating_sub(1);
            }
        }
    }

    /// Adds a block computed by a finished request. Returns false if the key is already cached;
    /// the caller then frees its own copy of the block.
    pub fn insert(&mut self, key: u32, block: u32, owner: u64, root: u32, depth: u32) -> bool {
        if self.entries.contains_key(&key) {
            return false;
        }
        self.clock += 1;
        let entry = Entry { block, owner, refs: 0, last_used: self.clock, root, depth };
        self.entries.insert(key, entry);
        true
    }

    /// Evicts unreferenced entries, least recently used first (deeper blocks first among equally
    /// old ones), until `needed` blocks are returned. Returns the physical blocks to free.
    pub fn evict(&mut self, needed: usize) -> Vec<u32> {
        let mut candidates: Vec<(u64, u32, u32)> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.refs == 0)
            .map(|(key, entry)| (entry.last_used, entry.depth, *key))
            .collect();
        candidates.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        let mut freed = Vec::new();
        for (_, _, key) in candidates {
            if freed.len() >= needed {
                break;
            }
            if let Some(entry) = self.entries.remove(&key) {
                freed.push(entry.block);
            }
        }
        self.evicted += freed.len() as u64;
        freed
    }

    /// Drops every unreferenced entry.
    pub fn flush(&mut self) -> Vec<u32> {
        let all = self.entries.len();
        self.evict(all)
    }

    pub fn entries_by_owner(&self) -> BTreeMap<u64, u64> {
        let mut owners = BTreeMap::new();
        for entry in self.entries.values() {
            *owners.entry(entry.owner).or_insert(0u64) += 1;
        }
        owners
    }

    pub fn snapshot(&self) -> Vec<(u32, Entry)> {
        let mut rows: Vec<(u32, Entry)> = self.entries.iter().map(|(key, entry)| (*key, entry.clone())).collect();
        rows.sort_by(|a, b| a.1.last_used.cmp(&b.1.last_used));
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(seed: u32, n: usize) -> Vec<u32> {
        (0..n as u32).map(|i| 16 + (seed.wrapping_mul(2654435761).wrapping_add(i * 40503) % 32000)).collect()
    }

    #[test]
    fn equal_prefixes_share_keys() {
        let a = tokens(1, 64);
        let mut b = a.clone();
        b[50] = 99;
        let ka = chain_keys(&a, 16, 4);
        let kb = chain_keys(&b, 16, 4);
        assert_eq!(ka[..3], kb[..3]);
        assert_ne!(ka[3], kb[3]);
    }

    #[test]
    fn lookup_stops_at_first_miss_and_pins() {
        let mut cache = PrefixCache::new();
        let keys = chain_keys(&tokens(2, 48), 16, 3);
        assert!(cache.insert(keys[0], 10, 7, keys[0], 0));
        assert!(cache.insert(keys[2], 12, 7, keys[0], 2));
        let hit = cache.lookup(&keys);
        assert_eq!(hit.blocks, vec![10]);
        assert!(cache.evict(10).is_empty() || cache.len() == 1);
        cache.release(&hit.keys);
    }

    #[test]
    fn evicts_least_recently_used() {
        let mut cache = PrefixCache::new();
        assert!(cache.insert(1, 100, 1, 1, 0));
        assert!(cache.insert(2, 101, 1, 2, 0));
        let hit = cache.lookup(&[1]);
        cache.release(&hit.keys);
        assert_eq!(cache.evict(1), vec![101]);
        assert!(!cache.insert(1, 102, 2, 1, 0));
        assert_eq!(cache.flush(), vec![100]);
    }
}
