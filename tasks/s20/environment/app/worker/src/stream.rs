// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Per-source sample buffers and the v1 wire frame.
//!
//! Packed shards are appended to the buffer of their source; trainers pop
//! samples with GET /v1/stream. A popped sample is gone from this worker.

use crate::packer::PackedShard;
use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

pub type Sample = (u64, Vec<u16>);

struct Inner {
    queues: Vec<VecDeque<Sample>>,
    completed: Vec<(usize, usize)>,
}

pub struct Streams {
    inner: Mutex<Inner>,
    ready: Condvar,
}

pub fn sample_id(source: usize, shard: usize, index: usize) -> u64 {
    ((source as u64) << 48) | ((shard as u64) << 24) | index as u64
}

impl Streams {
    pub fn new(sources: usize) -> Streams {
        Streams {
            inner: Mutex::new(Inner { queues: (0..sources).map(|_| VecDeque::new()).collect(), completed: Vec::new() }),
            ready: Condvar::new(),
        }
    }

    pub fn push(&self, packed: PackedShard) {
        let mut inner = self.inner.lock().unwrap();
        if packed.source >= inner.queues.len() {
            return;
        }
        for (index, sample) in packed.samples.into_iter().enumerate() {
            inner.queues[packed.source].push_back((sample_id(packed.source, packed.shard, index), sample));
        }
        inner.completed.push((packed.source, packed.shard));
        self.ready.notify_all();
    }

    /// Removes up to `max` samples of `source`, waiting up to `wait` for data.
    pub fn pop(&self, source: usize, max: usize, wait: Duration) -> Vec<Sample> {
        let mut inner = self.inner.lock().unwrap();
        if source >= inner.queues.len() {
            return Vec::new();
        }
        if inner.queues[source].is_empty() {
            let (guard, _) = self.ready.wait_timeout(inner, wait).unwrap();
            inner = guard;
        }
        let take = max.min(inner.queues[source].len());
        inner.queues[source].drain(..take).collect()
    }

    pub fn buffered(&self) -> Vec<usize> {
        self.inner.lock().unwrap().queues.iter().map(|q| q.len()).collect()
    }

    pub fn take_completed(&self) -> Vec<(usize, usize)> {
        std::mem::take(&mut self.inner.lock().unwrap().completed)
    }
}

/// v1 frame: "WSB1", u32 count, then (u64 sid, u16 n, n x u16) per sample.
pub fn encode_v1(samples: &[Sample]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + samples.len() * (10 + 2 * 129));
    out.extend_from_slice(b"WSB1");
    out.extend_from_slice(&(samples.len() as u32).to_le_bytes());
    for (sid, tokens) in samples {
        out.extend_from_slice(&sid.to_le_bytes());
        out.extend_from_slice(&(tokens.len() as u16).to_le_bytes());
        for token in tokens {
            out.extend_from_slice(&token.to_le_bytes());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pops_in_fifo_order() {
        let streams = Streams::new(2);
        streams.push(PackedShard { source: 1, shard: 3, samples: vec![vec![1; 129], vec![2; 129]], documents: 2,
                                   duplicates: 0 });
        let got = streams.pop(1, 1, Duration::from_millis(1));
        assert_eq!(got[0].0, sample_id(1, 3, 0));
        assert_eq!(streams.buffered(), vec![0, 1]);
        assert_eq!(streams.take_completed(), vec![(1, 3)]);
    }

    #[test]
    fn frame_layout() {
        let frame = encode_v1(&[(7, vec![5u16; 129])]);
        assert_eq!(&frame[0..4], b"WSB1");
        assert_eq!(frame.len(), 8 + 8 + 2 + 258);
    }
}
