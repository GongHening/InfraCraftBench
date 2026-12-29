// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Shard packer: decode, normalize, dedup, tokenize, concatenate, cut samples.
//!
//! Tokenization dominates pack time, so documents are spread over a small thread
//! pool and the packer appends results as they come back.

use crate::normalize::Normalizer;
use crate::sha256;
use crate::shard;
use crate::tokenizer::{Vocab, EOS, PAD};
use std::collections::{HashSet, VecDeque};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

pub const SAMPLE_TOKENS: usize = 129;
pub const MIN_TAIL: usize = 64;
/// Documents are cut before normalization so one huge page cannot monopolize a
/// tokenizer thread. Same value as the v1 `max_doc_bytes` setting.
pub const MAX_DOC_BYTES: usize = 8192;

pub struct PackedShard {
    pub source: usize,
    pub shard: usize,
    pub samples: Vec<Vec<u16>>,
    pub documents: usize,
    pub duplicates: usize,
}

pub struct Packer {
    normalizer: Arc<Normalizer>,
    vocab: Arc<Vocab>,
    threads: usize,
    cache_dir: Option<PathBuf>,
    cache_salt: String,
    /// Content seen by this worker process; duplicates are dropped as they arrive.
    seen: Mutex<HashSet<u64>>,
}

fn fnv1a(data: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in data {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// Cuts a token stream into 129-token samples; a tail of at least 64 tokens is padded.
pub fn cut(stream: &[u16]) -> Vec<Vec<u16>> {
    let mut samples: Vec<Vec<u16>> = stream.chunks(SAMPLE_TOKENS).map(|c| c.to_vec()).collect();
    let short_tail = samples.last().map(|last| last.len() < SAMPLE_TOKENS).unwrap_or(false);
    if short_tail {
        let keep = samples.last().map(|last| last.len() >= MIN_TAIL).unwrap_or(false);
        if keep {
            if let Some(last) = samples.last_mut() {
                last.resize(SAMPLE_TOKENS, PAD);
            }
        } else {
            samples.pop();
        }
    }
    samples
}

impl Packer {
    pub fn new(normalizer: Arc<Normalizer>, vocab: Arc<Vocab>, threads: usize, cache_dir: Option<PathBuf>,
               cache_salt: String) -> Packer {
        if let Some(dir) = &cache_dir {
            let _ = fs::create_dir_all(dir);
        }
        Packer { normalizer, vocab, threads: threads.max(1), cache_dir, cache_salt, seen: Mutex::new(HashSet::new()) }
    }

    fn cache_path(&self, source: usize, shard_index: usize, path: &Path) -> Option<PathBuf> {
        let dir = self.cache_dir.as_ref()?;
        let key = format!("{}|{}|{}|{}", self.cache_salt, source, shard_index, path.display());
        Some(dir.join(format!("{}.pack", sha256::hex(&sha256::digest(key.as_bytes())))))
    }

    fn load_cache(path: &Path) -> Option<Vec<Vec<u16>>> {
        let data = fs::read(path).ok()?;
        if data.len() < 4 {
            return None;
        }
        let count = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if data.len() != 4 + count * SAMPLE_TOKENS * 2 {
            return None;
        }
        let mut samples = Vec::with_capacity(count);
        for k in 0..count {
            let start = 4 + k * SAMPLE_TOKENS * 2;
            let row: Vec<u16> = (0..SAMPLE_TOKENS)
                .map(|t| u16::from_le_bytes([data[start + 2 * t], data[start + 2 * t + 1]]))
                .collect();
            samples.push(row);
        }
        Some(samples)
    }

    fn store_cache(path: &Path, samples: &[Vec<u16>]) {
        let mut data = Vec::with_capacity(4 + samples.len() * SAMPLE_TOKENS * 2);
        data.extend_from_slice(&(samples.len() as u32).to_le_bytes());
        for sample in samples {
            for token in sample {
                data.extend_from_slice(&token.to_le_bytes());
            }
        }
        let temporary = path.with_extension("tmp");
        let written = fs::File::create(&temporary).and_then(|mut f| f.write_all(&data));
        if written.is_ok() {
            let _ = fs::rename(&temporary, path);
        }
    }

    pub fn pack(&self, source: usize, shard_index: usize, path: &Path) -> Result<PackedShard, String> {
        let cache = self.cache_path(source, shard_index, path);
        if let Some(samples) = cache.as_deref().and_then(Packer::load_cache) {
            return Ok(PackedShard { source, shard: shard_index, samples, documents: 0, duplicates: 0 });
        }
        let records = shard::read_shard(path)?;
        let documents = records.len();
        let queue: Arc<Mutex<VecDeque<Vec<u8>>>> = Arc::new(Mutex::new(records.into_iter().collect()));
        let (tx, rx) = mpsc::channel::<(u64, Vec<u16>)>();
        let mut handles = Vec::with_capacity(self.threads);
        for _ in 0..self.threads {
            let queue = Arc::clone(&queue);
            let tx = tx.clone();
            let normalizer = Arc::clone(&self.normalizer);
            let vocab = Arc::clone(&self.vocab);
            handles.push(thread::spawn(move || loop {
                let next = queue.lock().unwrap().pop_front();
                let raw = match next {
                    Some(raw) => raw,
                    None => break,
                };
                let raw = &raw[..raw.len().min(MAX_DOC_BYTES)];
                let text = normalizer.normalize(raw);
                if text.is_empty() {
                    continue;
                }
                let mut tokens = vocab.encode(text.as_bytes());
                tokens.push(EOS);
                if tx.send((fnv1a(raw), tokens)).is_err() {
                    break;
                }
            }));
        }
        drop(tx);
        let mut stream: Vec<u16> = Vec::new();
        let mut duplicates = 0;
        for (hash, tokens) in rx {
            if !self.seen.lock().unwrap().insert(hash) {
                duplicates += 1;
                continue;
            }
            stream.extend_from_slice(&tokens);
        }
        for handle in handles {
            let _ = handle.join();
        }
        let samples = cut(&stream);
        if let Some(path) = cache.as_deref() {
            Packer::store_cache(path, &samples);
        }
        Ok(PackedShard { source, shard: shard_index, samples, documents, duplicates })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_pads_long_tail_and_drops_short_tail() {
        let stream: Vec<u16> = (0..(129 + 64)).map(|t| (t % 4000) as u16 + 4).collect();
        let samples = cut(&stream);
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[1][63], ((129 + 63) % 4000) as u16 + 4);
        assert_eq!(samples[1][64], PAD);
        let samples = cut(&stream[..129 + 63]);
        assert_eq!(samples.len(), 1);
    }

    #[test]
    fn fnv_is_stable() {
        assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_ne!(fnv1a(b"a"), fnv1a(b"b"));
    }
}
