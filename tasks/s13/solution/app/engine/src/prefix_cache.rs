// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The KV blocks of finished prompts, which later prompts with the same beginning reuse, and the feed that tells the
//! router about them (cache-keys.md).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use crate::hash::sha256;
use crate::json::quote;

/// Tokens in a KV block.
pub const BLOCK: usize = 16;

/// Changes that the feed remembers. For a receiver that has missed more of them the whole set is the shorter answer.
const HISTORY: usize = 4096;

/// Names a block together with its domain and everything before it.
pub type Hash = [u8; 32];

/// The hashes of the full blocks of a prompt. The domain is release, adapter, template, tokenizer and scope.
pub fn chain_hashes(tokens: &[u32], domain: [&str; 5]) -> Vec<Hash> {
    let mut parent = sha256(format!("hyk/2\0{}", domain.join("\0")).as_bytes());
    let mut hashes = Vec::with_capacity(tokens.len() / BLOCK);
    let mut input = [0u8; 32 + 4 * BLOCK];
    for block in tokens.chunks_exact(BLOCK) {
        input[..32].copy_from_slice(&parent);
        for (bytes, token) in input[32..].chunks_exact_mut(4).zip(block) {
            bytes.copy_from_slice(&token.to_le_bytes());
        }
        parent = sha256(&input);
        hashes.push(parent);
    }
    hashes
}

/// The digest feed of this engine process.
pub struct Feed {
    incarnation: String,
    cursor: u64, // number of changes so far
    stored: HashSet<Hash>,
    recent: VecDeque<Hash>, // what the last changes were about
}

impl Feed {
    pub fn new() -> Feed {
        let id = std::fs::read_to_string("/proc/sys/kernel/random/uuid").expect("random id");
        Feed { incarnation: id.trim().to_string(), cursor: 0, stored: HashSet::new(), recent: VecDeque::new() }
    }

    fn change(&mut self, hash: Hash, stored: bool) {
        if stored {
            self.stored.insert(hash);
        } else {
            self.stored.remove(&hash);
        }
        if self.recent.len() == HISTORY {
            self.recent.pop_front();
        }
        self.recent.push_back(hash);
        self.cursor += 1;
    }

    /// Everything is gone. Without a history all receivers get the new set.
    fn clear(&mut self) {
        self.stored.clear();
        self.recent.clear();
        self.cursor += 1;
    }

    /// The answer to a receiver that knows the changes of an incarnation up to a cursor.
    pub fn since(&self, incarnation: &str, cursor: u64) -> String {
        let missed = self.cursor.wrapping_sub(cursor);
        let reset = incarnation != self.incarnation || missed > self.recent.len() as u64;
        let changed: HashSet<&Hash> = if reset {
            self.stored.iter().collect()
        } else {
            self.recent.iter().rev().take(missed as usize).collect()
        };
        let (stored, removed): (Vec<&Hash>, Vec<&Hash>) =
            changed.into_iter().partition(|hash| self.stored.contains(*hash));
        format!(
            r#"{{"protocol":"hyd/2","incarnation":{},"cursor":{},"reset":{},"stored":[{}],"removed":[{}]}}"#,
            quote(&self.incarnation), self.cursor, reset, hex_list(&stored), hex_list(&removed)
        )
    }
}

fn hex_list(hashes: &[&Hash]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(67 * hashes.len());
    for hash in hashes {
        if !text.is_empty() {
            text.push(',');
        }
        text.push('"');
        for &byte in hash.iter() {
            text.push(DIGITS[usize::from(byte >> 4)] as char);
            text.push(DIGITS[usize::from(byte & 15)] as char);
        }
        text.push('"');
    }
    text
}

struct Entry {
    block: u32,
    users: usize,  // running sequences that map the block
    released: u64, // when the last one has ended
}

/// The cached blocks of the loaded release. Every change goes to the feed as well.
pub struct PrefixCache {
    entries: HashMap<Hash, Entry>,
    clock: u64,
    feed: Arc<Mutex<Feed>>,
}

impl PrefixCache {
    pub fn new(feed: Arc<Mutex<Feed>>) -> PrefixCache {
        PrefixCache { entries: HashMap::new(), clock: 0, feed }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Finds the longest cached prefix and keeps its blocks until they are released.
    pub fn acquire_prefix(&mut self, chain: &[Hash]) -> Vec<u32> {
        let mut blocks = Vec::new();
        for hash in chain {
            let Some(entry) = self.entries.get_mut(hash) else { break };
            entry.users += 1;
            blocks.push(entry.block);
        }
        blocks
    }

    /// Takes over a block from a sequence that goes on to use it. Returns false if its content is cached already.
    pub fn insert(&mut self, hash: Hash, block: u32) -> bool {
        if self.entries.contains_key(&hash) {
            return false;
        }
        self.entries.insert(hash, Entry { block, users: 1, released: 0 });
        self.feed.lock().unwrap().change(hash, true);
        true
    }

    /// Ends the use of blocks of one chain. Its end counts as released first, because it cannot be found any more once
    /// the beginning has been evicted.
    pub fn release(&mut self, chain: &[Hash]) {
        for hash in chain.iter().rev() {
            self.clock += 1;
            if let Some(entry) = self.entries.get_mut(hash) {
                entry.users -= 1;
                entry.released = self.clock;
            }
        }
    }

    /// Removes up to count blocks without users, those first that have been unused for the longest time.
    pub fn evict(&mut self, count: usize) -> Vec<u32> {
        if count == 0 {
            return Vec::new();
        }
        let idle = self.entries.iter().filter(|(_, entry)| entry.users == 0);
        let mut idle: Vec<(u64, Hash)> = idle.map(|(hash, entry)| (entry.released, *hash)).collect();
        idle.sort_unstable();
        idle.truncate(count);
        let mut feed = self.feed.lock().unwrap();
        let mut blocks = Vec::with_capacity(idle.len());
        for (_, hash) in idle {
            if let Some(entry) = self.entries.remove(&hash) {
                blocks.push(entry.block);
                feed.change(hash, false);
            }
        }
        blocks
    }

    /// Forgets everything and returns the blocks.
    pub fn clear(&mut self) -> Vec<u32> {
        self.feed.lock().unwrap().clear();
        self.entries.drain().map(|(_, entry)| entry.block).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json::{self, Value};

    fn cache() -> (PrefixCache, Arc<Mutex<Feed>>) {
        let feed = Arc::new(Mutex::new(Feed::new()));
        (PrefixCache::new(feed.clone()), feed)
    }

    /// Asks the feed and returns the answer with the numbers of stored and removed blocks.
    fn poll(feed: &Mutex<Feed>, incarnation: &str, cursor: u64) -> (Value, usize, usize) {
        let answer = json::parse(feed.lock().unwrap().since(incarnation, cursor).as_bytes()).unwrap();
        let (stored, removed) = (answer.get("stored").as_array().len(), answer.get("removed").as_array().len());
        (answer, stored, removed)
    }

    #[test]
    fn hashes_depend_on_the_domain_and_on_full_blocks() {
        let tokens: Vec<u32> = (0..40).collect();
        let domain = ["sim-7b-v1", "-", "hy-chat/1", "simtok-v0", "acme"];
        let hashes = chain_hashes(&tokens, domain);
        assert_eq!(hashes.len(), 2);
        assert_eq!(hashes, chain_hashes(&tokens[..32], domain));
        assert_eq!(
            hex_list(&[&hashes[1]]),
            "\"4eb144b6bf60123bddf0c7525747012ea6da55898fe7df1b3b8c7d1f1357b6fc\""
        );
        assert_ne!(hashes, chain_hashes(&tokens, ["sim-7b-v1", "-", "hy-chat/1", "simtok-v0", "globex"]));
    }

    #[test]
    fn eviction_spares_used_blocks_and_starts_at_the_end_of_a_chain() {
        let (mut cache, _) = cache();
        let chain: [Hash; 3] = [[1; 32], [2; 32], [3; 32]];
        for (block, hash) in chain.iter().enumerate() {
            assert!(cache.insert(*hash, block as u32));
        }
        assert!(!cache.insert(chain[0], 9));
        cache.release(&chain[..2]);
        assert_eq!(cache.evict(1), [1]);
        assert_eq!(cache.acquire_prefix(&chain), [0]);
        assert!(cache.evict(3).is_empty());
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn feed_sends_the_changes_or_the_whole_set() {
        let (mut cache, feed) = cache();
        cache.insert([1; 32], 10);
        cache.insert([2; 32], 20);
        let (answer, stored, removed) = poll(&feed, "", 0);
        assert_eq!((answer.get("reset"), stored, removed), (&Value::Bool(true), 2, 0));
        let incarnation = answer.get("incarnation").as_str().unwrap().to_string();
        let cursor = answer.get("cursor").as_u64().unwrap();

        cache.release(&[[1; 32]]);
        cache.evict(1);
        cache.insert([3; 32], 30);
        let (answer, stored, removed) = poll(&feed, &incarnation, cursor);
        assert_eq!((answer.get("reset"), stored, removed), (&Value::Bool(false), 1, 1));

        let cursor = answer.get("cursor").as_u64().unwrap();
        assert_eq!(cache.clear().len(), 2);
        let (answer, stored, removed) = poll(&feed, &incarnation, cursor);
        assert_eq!((answer.get("reset"), stored, removed), (&Value::Bool(true), 0, 0));
        assert!(cache.acquire_prefix(&[[2; 32]]).is_empty());
    }
}
