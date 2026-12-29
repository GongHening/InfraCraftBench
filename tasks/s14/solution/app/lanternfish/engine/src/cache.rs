// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Full KV blocks, indexed by tenant and verified token prefix.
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

#[derive(Clone, Debug)]
pub struct Entry {
    pub block: u32,
    pub refs: u32,
    pub last_used: u64,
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

    pub fn insert(&mut self, key: BlockKey, block: u32) -> bool {
        if self.entries.contains_key(&key) { return false; }
        self.clock += 1;
        self.entries.insert(key, Entry { block, refs: 0, last_used: self.clock });
        true
    }

    /// The caller can reclaim only its own unpinned entries.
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

    pub fn free_count(&self, tenant: u64) -> usize {
        self.entries.iter().filter(|(k, e)| k.tenant == tenant && e.refs == 0).count()
    }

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
        assert!(cache.insert(keys[0].clone(), 10));
        assert!(cache.insert(keys[2].clone(), 12));
        let hit = cache.lookup(&keys);
        assert_eq!(hit.blocks, vec![10]);
        assert_eq!(cache.evict(7, 10), vec![12]);
        cache.release(&hit.keys);
        assert_eq!(cache.evict(7, 10), vec![10]);
    }

    #[test]
    fn evicts_least_recently_used_in_scope() {
        let mut cache = PrefixCache::new();
        let first = chain_keys(1, &[1,2], 2);
        let second = chain_keys(1, &[2,3], 2);
        assert!(cache.insert(first[0].clone(), 100));
        assert!(cache.insert(second[0].clone(), 101));
        let hit = cache.lookup(&first);
        cache.release(&hit.keys);
        assert!(cache.evict(2, 1).is_empty());
        assert_eq!(cache.evict(1, 1), vec![101]);
        assert!(!cache.insert(first[0].clone(), 102));
        assert_eq!(cache.evict(1, 1), vec![100]);
    }
}
