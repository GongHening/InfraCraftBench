// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Full KV blocks of finished sequences, indexed by tenant and verified token prefix.
//!
//! Requests read a chain of blocks from its beginning, so a block is worth nothing without the blocks before it.
//! Every access gives all blocks that it covers the same age. No block is therefore older than a block behind it,
//! and eviction, oldest first and deepest first among equals, always shortens a chain from its end.

use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub struct BlockKey {
    tenant: u64,
    block_tokens: usize,
    tokens: Arc<[u32]>,
    end: usize,
    digest: u64,
}

impl Hash for BlockKey {
    fn hash<H: Hasher>(&self, h: &mut H) {
        self.tenant.hash(h);
        self.block_tokens.hash(h);
        self.digest.hash(h);
        self.end.hash(h);
    }
}

impl PartialEq for BlockKey {
    fn eq(&self, other: &Self) -> bool {
        self.tenant == other.tenant
            && self.block_tokens == other.block_tokens
            && self.tokens[..self.end] == other.tokens[..other.end]
    }
}
impl Eq for BlockKey {}

pub fn chain_keys(tenant: u64, tokens: &[u32], block_tokens: usize) -> Vec<BlockKey> {
    let source: Arc<[u32]> = Arc::from(tokens);
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    tokens.chunks_exact(block_tokens).enumerate().map(|(index, block)| {
        block.hash(&mut hasher);
        BlockKey { tenant, block_tokens, tokens: source.clone(), end: (index + 1) * block_tokens, digest: hasher.finish() }
    }).collect()
}

struct Entry {
    block: u32,
    /// Running sequences that read the block. Only an entry without any can be evicted.
    refs: u32,
    last_used: u64,
}

#[derive(Default)]
pub struct Lookup {
    pub blocks: Vec<u32>,
    pub keys: Vec<BlockKey>,
}

#[derive(Default)]
pub struct PrefixCache {
    entries: HashMap<BlockKey, Entry>,
    clock: u64,
    pub evicted: u64,
}

impl PrefixCache {
    pub fn new() -> Self {
        Self::default()
    }

    /// The cached beginning of a chain. Its entries stay until they are released.
    pub fn lookup(&mut self, keys: &[BlockKey]) -> Lookup {
        self.clock += 1;
        let mut found = Lookup::default();
        for key in keys {
            let Some(entry) = self.entries.get_mut(key) else { break };
            entry.refs += 1;
            entry.last_used = self.clock;
            found.blocks.push(entry.block);
            found.keys.push(key.clone());
        }
        found
    }

    pub fn release(&mut self, keys: &[BlockKey]) {
        for key in keys {
            if let Some(entry) = self.entries.get_mut(key) {
                entry.refs -= 1;
            }
        }
    }

    /// Keep the blocks of a chain. Returns those that the cache does not take because it holds other copies.
    pub fn store(&mut self, keys: &[BlockKey], blocks: &[u32]) -> Vec<u32> {
        self.clock += 1;
        let mut redundant = Vec::new();
        for (key, block) in keys.iter().zip(blocks) {
            if let Some(entry) = self.entries.get_mut(key) {
                entry.last_used = self.clock;
                if entry.block != *block {
                    redundant.push(*block);
                }
            } else {
                self.entries.insert(key.clone(), Entry { block: *block, refs: 0, last_used: self.clock });
            }
        }
        redundant
    }

    /// Take up to `needed` unreferenced blocks from one tenant, and never from another.
    pub fn evict(&mut self, tenant: u64, needed: usize) -> Vec<u32> {
        let mut candidates: Vec<_> = self.entries.iter()
            .filter(|(k, e)| k.tenant == tenant && e.refs == 0)
            .map(|(k, e)| (e.last_used, std::cmp::Reverse(k.end), k.clone())).collect();
        candidates.sort_unstable_by_key(|(age, depth, _)| (*age, *depth));
        let mut freed = Vec::new();
        for (_, _, k) in candidates.into_iter().take(needed) {
            if let Some(entry) = self.entries.remove(&k) { freed.push(entry.block); }
        }
        self.evicted += freed.len() as u64;
        freed
    }

    /// Reduce the unreferenced blocks of a tenant to its quota.
    pub fn trim(&mut self, tenant: u64, quota: usize) -> Vec<u32> {
        let held = self.entries.iter().filter(|(k, e)| k.tenant == tenant && e.refs == 0).count();
        if held <= quota {
            return Vec::new();
        }
        self.evict(tenant, held - quota)
    }

    /// The number of unreferenced blocks of every tenant that has any.
    pub fn entries_by_owner(&self) -> BTreeMap<u64, u64> {
        let mut owners = BTreeMap::new();
        for (key, entry) in &self.entries {
            if entry.refs == 0 { *owners.entry(key.tenant).or_default() += 1; }
        }
        owners
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_prefixes_share_keys() {
        let a: Vec<_> = (0..64).collect();
        let mut b = a.clone();
        b[50] = 99;
        let ka = chain_keys(7, &a, 16);
        let kb = chain_keys(7, &b, 16);
        assert_eq!(ka[..3], kb[..3]);
        assert_ne!(ka[3], kb[3]);
        assert_ne!(ka, chain_keys(8, &a, 16));
    }

    #[test]
    fn block_layout_is_part_of_the_key() {
        let tokens: Vec<_> = (0..32).collect();
        let narrow = chain_keys(7, &tokens, 8);
        let wide = chain_keys(7, &tokens, 16);
        assert_ne!(narrow[1], wide[0]);
    }

    #[test]
    fn lookup_stops_at_first_miss_and_pins() {
        let mut cache = PrefixCache::new();
        let keys = chain_keys(7, &(0..48).collect::<Vec<_>>(), 16);
        assert!(cache.store(&keys[..1], &[10]).is_empty());
        assert!(cache.store(&keys[2..], &[12]).is_empty());
        let hit = cache.lookup(&keys);
        assert_eq!(hit.blocks, vec![10]);
        assert_eq!(cache.evict(7, 10), vec![12]);
        cache.release(&hit.keys);
        assert_eq!(cache.evict(7, 10), vec![10]);
    }

    #[test]
    fn evicts_least_recently_used_in_scope() {
        let mut cache = PrefixCache::new();
        let first = chain_keys(1, &[1, 2], 2);
        let second = chain_keys(1, &[2, 3], 2);
        cache.store(&first, &[100]);
        cache.store(&second, &[101]);
        let hit = cache.lookup(&first);
        cache.release(&hit.keys);
        assert!(cache.evict(2, 1).is_empty());
        assert_eq!(cache.evict(1, 1), vec![101]);
        assert_eq!(cache.store(&first, &[102]), vec![102]);
        assert_eq!(cache.evict(1, 1), vec![100]);
    }

    #[test]
    fn a_quota_keeps_the_beginning_of_the_newest_chains() {
        let mut cache = PrefixCache::new();
        let old = chain_keys(1, &[1, 2, 3, 4], 1);
        let new = chain_keys(1, &[5, 6, 7, 8], 1);
        cache.store(&old, &[10, 11, 12, 13]);
        cache.store(&new, &[20, 21, 22, 23]);
        assert_eq!(cache.trim(1, 5), vec![13, 12, 11]);
        assert!(cache.trim(1, 5).is_empty());
        assert_eq!(cache.trim(1, 2), vec![10, 23, 22]);
        assert_eq!(cache.lookup(&new).blocks, vec![20, 21]);
    }

    #[test]
    fn a_longer_prompt_keeps_the_beginning_that_it_extends() {
        let mut cache = PrefixCache::new();
        let keys = chain_keys(1, &[1, 2, 3, 4, 5, 6], 1);
        cache.store(&keys[..3], &[10, 11, 12]);
        let hit = cache.lookup(&keys);
        assert_eq!(hit.blocks, vec![10, 11, 12]);
        assert!(cache.store(&keys, &[10, 11, 12, 13, 14, 15]).is_empty());
        cache.release(&hit.keys);
        assert_eq!(cache.trim(1, 4), vec![15, 14]);
        assert_eq!(cache.lookup(&keys).blocks, vec![10, 11, 12, 13]);
    }

    #[test]
    fn further_copies_of_a_block_are_returned() {
        let mut cache = PrefixCache::new();
        let keys = chain_keys(1, &[1, 2, 3], 1);
        cache.store(&keys[..2], &[10, 11]);
        assert_eq!(cache.store(&keys, &[20, 21, 22]), vec![20, 21]);
        assert_eq!(cache.lookup(&keys).blocks, vec![10, 11, 22]);
    }
}
