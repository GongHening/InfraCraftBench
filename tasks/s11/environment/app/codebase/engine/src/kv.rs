// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! KV block bookkeeping of one device: a reserve of allocated blocks and a prefix cache.
//!
//! The reserve is a stack: blocks handed back are the first ones handed out again, which keeps
//! the device's block digest cache warm (simaccel.md Section 3.6). Cached prefix blocks are
//! reference counted; entries with no reference are evicted least recently used first when the
//! reserve cannot be refilled.

use std::collections::HashMap;

use crate::ffi::{DevError, DevResult, Device, SA_ERR_OUT_OF_MEMORY};

const REFILL: usize = 64;
const HIGH_WATER: usize = 192;

struct CacheEntry {
    block: u32,
    refs: u32,
    last_used: u64,
}

pub struct KvManager {
    pub block_tokens: usize,
    pub epoch: u64,
    reserve: Vec<u32>,
    cache: HashMap<u64, CacheEntry>,
    tick: u64,
    device_free: u32,
    pub hits: u64,
    pub misses: u64,
}

pub fn block_hashes(tokens: &[u32], block_tokens: usize) -> Vec<u64> {
    let mut out = Vec::with_capacity(tokens.len() / block_tokens.max(1));
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for chunk in tokens.chunks(block_tokens) {
        if chunk.len() < block_tokens {
            break;
        }
        for t in chunk {
            for b in t.to_le_bytes() {
                h ^= b as u64;
                h = h.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        out.push(h);
    }
    out
}

impl KvManager {
    pub fn new(block_tokens: usize, epoch: u64, device_free: u32) -> KvManager {
        KvManager { block_tokens, epoch, reserve: Vec::new(), cache: HashMap::new(), tick: 0, device_free, hits: 0, misses: 0 }
    }

    /// Forget everything: after a Reset every block id belongs to the new epoch's free list.
    pub fn reset(&mut self, epoch: u64, device_free: u32) {
        self.epoch = epoch;
        self.reserve.clear();
        self.cache.clear();
        self.device_free = device_free;
    }

    pub fn reserve_len(&self) -> usize {
        self.reserve.len()
    }

    pub fn cached_blocks(&self) -> usize {
        self.cache.len()
    }

    pub fn free_estimate(&self) -> usize {
        self.reserve.len() + self.device_free as usize + self.cache.values().filter(|e| e.refs == 0).count()
    }

    /// Hands out `n` blocks, refilling the reserve from the device and evicting unreferenced
    /// cache entries when the device has no free block. `None` when even that is not enough.
    pub fn take(&mut self, dev: &Device, n: usize) -> DevResult<Option<Vec<u32>>> {
        if self.reserve.len() < n {
            let want = (n - self.reserve.len()).max(REFILL);
            match self.refill(dev, want) {
                Ok(()) => {}
                Err(e) if e.code == SA_ERR_OUT_OF_MEMORY => {
                    let missing = n - self.reserve.len().min(n);
                    self.evict(dev, missing)?;
                    if self.reserve.len() < n {
                        let exact = n - self.reserve.len();
                        match self.refill(dev, exact) {
                            Ok(()) => {}
                            Err(e) if e.code == SA_ERR_OUT_OF_MEMORY => return Ok(None),
                            Err(e) => return Err(e),
                        }
                    }
                }
                Err(e) => return Err(e),
            }
        }
        if self.reserve.len() < n {
            return Ok(None);
        }
        let at = self.reserve.len() - n;
        let mut out = self.reserve.split_off(at);
        out.reverse();
        Ok(Some(out))
    }

    fn refill(&mut self, dev: &Device, n: usize) -> DevResult<()> {
        let (blocks, free, epoch) = dev.alloc(n as u32)?;
        if epoch != self.epoch {
            // The device was reset behind our back; the caller recovers.
            return Err(DevError { code: crate::ffi::SA_ERR_STALE_EPOCH, reason: 0, definite: true, message: "epoch changed".into() });
        }
        self.device_free = free;
        self.reserve.extend(blocks);
        Ok(())
    }

    /// Blocks that are no longer used by any sequence go back on top of the reserve.
    pub fn give_back(&mut self, blocks: &[u32]) {
        self.reserve.extend_from_slice(blocks);
    }

    /// Returns surplus reserve blocks to the device in one call.
    pub fn trim(&mut self, dev: &Device) -> DevResult<()> {
        if self.reserve.len() <= HIGH_WATER {
            return Ok(());
        }
        let surplus = self.reserve.split_off(HIGH_WATER);
        self.device_free = dev.free(&surplus, self.epoch)?;
        Ok(())
    }

    /// Count reusable prefix blocks that are already excluded from free_estimate.
    /// Evictable prefix hits still use one unit of the free budget when claimed.
    pub fn pinned_prefix_blocks(&self, hashes: &[u64], limit: usize) -> usize {
        hashes.iter()
            .take(limit)
            .map_while(|hash| self.cache.get(hash))
            .filter(|entry| entry.refs != 0)
            .count()
    }

    /// Longest cached run of full prompt blocks, at most `limit` blocks. Takes a reference on each.
    pub fn lookup(&mut self, hashes: &[u64], limit: usize) -> Vec<u32> {
        self.tick += 1;
        let mut out = Vec::new();
        for h in hashes.iter().take(limit) {
            match self.cache.get_mut(h) {
                Some(entry) => {
                    entry.refs += 1;
                    entry.last_used = self.tick;
                    out.push(entry.block);
                }
                None => break,
            }
        }
        if out.is_empty() {
            self.misses += 1;
        } else {
            self.hits += 1;
        }
        out
    }

    /// Drops the references that `lookup` took for the first `n` hashes.
    pub fn unref(&mut self, hashes: &[u64], n: usize) {
        for h in hashes.iter().take(n) {
            if let Some(entry) = self.cache.get_mut(h) {
                entry.refs = entry.refs.saturating_sub(1);
            }
        }
    }

    /// Offers the full prompt blocks of a finished sequence to the cache. Returns the blocks
    /// the cache did not keep (already cached under the same prefix), which the caller frees.
    pub fn insert(&mut self, hashes: &[u64], blocks: &[u32]) -> Vec<u32> {
        self.tick += 1;
        let mut rejected = Vec::new();
        for (h, b) in hashes.iter().zip(blocks.iter()) {
            match self.cache.get(h) {
                Some(entry) if entry.block == *b => {}
                Some(_) => rejected.push(*b),
                None => {
                    self.cache.insert(*h, CacheEntry { block: *b, refs: 0, last_used: self.tick });
                }
            }
        }
        rejected
    }

    /// Evicts unreferenced entries, least recently used first, until `want` blocks were
    /// returned to the reserve (or nothing is left to evict).
    pub fn evict(&mut self, _dev: &Device, want: usize) -> DevResult<usize> {
        let mut candidates: Vec<(u64, u64)> = self.cache.iter().filter(|(_, e)| e.refs == 0).map(|(h, e)| (e.last_used, *h)).collect();
        candidates.sort();
        let mut freed = 0;
        for (_, h) in candidates {
            if freed >= want {
                break;
            }
            if let Some(entry) = self.cache.remove(&h) {
                self.reserve.push(entry.block);
                freed += 1;
            }
        }
        Ok(freed)
    }

    /// Drops every unreferenced cache entry and returns the whole reserve to the device.
    pub fn flush(&mut self, dev: &Device) -> DevResult<usize> {
        let all = self.cache.len();
        self.evict(dev, all)?;
        let blocks = std::mem::take(&mut self.reserve);
        let n = blocks.len();
        if !blocks.is_empty() {
            self.device_free = dev.free(&blocks, self.epoch)?;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::block_hashes;

    #[test]
    fn hashes_cover_full_blocks_only() {
        let tokens: Vec<u32> = (0..70).collect();
        assert_eq!(block_hashes(&tokens, 32).len(), 2);
        let other: Vec<u32> = (0..64).collect();
        assert_eq!(block_hashes(&tokens, 32), block_hashes(&other, 32));
        let mut changed = other.clone();
        changed[3] = 999;
        assert_ne!(block_hashes(&changed, 32)[1], block_hashes(&other, 32)[1]);
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[test]
    fn only_a_pinned_contiguous_prefix_reduces_additional_admission_blocks() {
        let mut kv = KvManager::new(4, 1, 0);
        assert!(kv.insert(&[11, 22, 33], &[1, 2, 3]).is_empty());
        assert_eq!(kv.free_estimate(), 3);
        assert_eq!(kv.pinned_prefix_blocks(&[11, 22, 33], 3), 0);

        assert_eq!(kv.lookup(&[11, 22, 33], 2), vec![1, 2]);
        assert_eq!(kv.free_estimate(), 1);
        assert_eq!(kv.pinned_prefix_blocks(&[11, 22, 33], 3), 2);
        assert_eq!(kv.pinned_prefix_blocks(&[11, 22, 33], 1), 1);
        assert_eq!(kv.pinned_prefix_blocks(&[99, 22, 33], 3), 0);
        assert_eq!(kv.pinned_prefix_blocks(&[11, 99, 22], 3), 1);
        assert_eq!(kv.hits, 1);

        kv.unref(&[11, 22], 2);
        assert_eq!(kv.free_estimate(), 3);
        assert_eq!(kv.pinned_prefix_blocks(&[11, 22, 33], 3), 0);
    }
}
