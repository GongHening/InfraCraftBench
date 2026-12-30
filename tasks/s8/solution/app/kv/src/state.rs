// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Replicated state machine: an ordered map whose versions are log indexes.
//! A transaction is a list of version conditions followed by mutations; it is
//! decided deterministically when its log entry is applied.

use crate::codec::{Buf, Cursor};
use std::collections::BTreeMap;
use std::io;
use std::ops::Bound;

/// Condition expectation: the key must be absent.
pub const EXPECT_ABSENT: u64 = 0;
/// Condition expectation: the key must exist with any version.
pub const EXPECT_PRESENT: u64 = u64::MAX;
/// A scan page ends once it holds this many bytes. The records of large files
/// would otherwise add up to more than one reply frame can carry.
const SCAN_PAGE_BYTES: usize = 4 << 20;

#[derive(Clone, Debug, PartialEq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Cond {
    pub key: Vec<u8>,
    pub expect: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Txn {
    pub conds: Vec<Cond>,
    pub mutations: Vec<Mutation>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Outcome {
    Committed(u64),
    ConditionFailed(u32),
}

struct Entry {
    version: u64,
    value: Vec<u8>,
}

pub struct State {
    map: BTreeMap<Vec<u8>, Entry>,
    outcomes: BTreeMap<Vec<u8>, Outcome>,
    pub applied: u64,
    bytes: u64,
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

pub fn decode_txn(data: &[u8]) -> io::Result<(Option<Vec<u8>>, Txn)> {
    let (nonce, body) = if data.starts_with(&u32::MAX.to_be_bytes()) {
        if data.len() < 20 {
            return Err(bad("truncated transaction identity"));
        }
        (Some(data[4..20].to_vec()), &data[20..])
    } else {
        (None, data)
    };
    let mut c = Cursor::new(body);
    let nc = c.u32()? as usize;
    if nc > 64 {
        return Err(bad("too many conditions"));
    }
    let mut conds = Vec::with_capacity(nc);
    for _ in 0..nc {
        let key = c.bytes()?;
        let expect = c.u64()?;
        conds.push(Cond { key, expect });
    }
    let nw = c.u32()? as usize;
    if nw > body.len() / 5 {
        return Err(bad("too many mutations"));
    }
    let mut mutations = Vec::with_capacity(nw);
    for _ in 0..nw {
        match c.u8()? {
            1 => {
                let key = c.bytes()?;
                let value = c.bytes()?;
                mutations.push(Mutation::Put(key, value));
            }
            2 => {
                let key = c.bytes()?;
                mutations.push(Mutation::Delete(key));
            }
            _ => return Err(bad("unknown mutation kind")),
        }
    }
    if !c.done() {
        return Err(bad("trailing bytes after transaction"));
    }
    if conds.is_empty() && mutations.is_empty() {
        return Err(bad("empty transaction"));
    }
    Ok((nonce, Txn { conds, mutations }))
}

pub fn encode_txn(txn: &Txn) -> Vec<u8> {
    let mut b = Buf::new();
    b.u32(txn.conds.len() as u32);
    for c in &txn.conds {
        b.bytes(&c.key).u64(c.expect);
    }
    b.u32(txn.mutations.len() as u32);
    for m in &txn.mutations {
        match m {
            Mutation::Put(k, v) => {
                b.u8(1).bytes(k).bytes(v);
            }
            Mutation::Delete(k) => {
                b.u8(2).bytes(k);
            }
        }
    }
    b.into_vec()
}

impl State {
    pub fn new() -> State {
        State { map: BTreeMap::new(), outcomes: BTreeMap::new(), applied: 0, bytes: 0 }
    }

    pub fn get(&self, key: &[u8]) -> Option<(u64, Vec<u8>)> {
        self.map.get(key).map(|e| (e.version, e.value.clone()))
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn apply_request(&mut self, index: u64, nonce: Option<Vec<u8>>, txn: &Txn) -> Outcome {
        if let Some(ref nonce) = nonce {
            if let Some(outcome) = self.outcomes.get(nonce) {
                self.applied = index;
                return *outcome;
            }
        }
        let outcome = self.apply(index, txn);
        if let Some(nonce) = nonce {
            self.outcomes.insert(nonce, outcome);
        }
        outcome
    }

    pub fn apply(&mut self, index: u64, txn: &Txn) -> Outcome {
        for (i, cond) in txn.conds.iter().enumerate() {
            let current = self.map.get(&cond.key).map(|e| e.version).unwrap_or(0);
            let ok = match cond.expect {
                EXPECT_ABSENT => current == 0,
                EXPECT_PRESENT => current != 0,
                v => current == v,
            };
            if !ok {
                self.applied = index;
                return Outcome::ConditionFailed(i as u32);
            }
        }
        for m in &txn.mutations {
            match m {
                Mutation::Put(k, v) => {
                    let added = (k.len() + v.len()) as u64;
                    if let Some(old) = self.map.insert(k.clone(), Entry { version: index, value: v.clone() }) {
                        self.bytes -= (k.len() + old.value.len()) as u64;
                    }
                    self.bytes += added;
                }
                Mutation::Delete(k) => {
                    if let Some(old) = self.map.remove(k) {
                        self.bytes -= (k.len() + old.value.len()) as u64;
                    }
                }
            }
        }
        self.applied = index;
        Outcome::Committed(index)
    }

    /// Keys with `prefix`, strictly after `after` (or from the prefix start). A page has at least
    /// one key if there is any, at most `limit`, and no more than `SCAN_PAGE_BYTES` plus one value.
    pub fn scan(&self, prefix: &[u8], after: &[u8], limit: usize) -> (Vec<(Vec<u8>, u64, Vec<u8>)>, bool) {
        let start: Bound<Vec<u8>> = if after.is_empty() || after < prefix {
            Bound::Included(prefix.to_vec())
        } else {
            Bound::Excluded(after.to_vec())
        };
        let mut out = Vec::new();
        let mut bytes = 0;
        let mut more = false;
        for (key, entry) in self.map.range((start, Bound::Unbounded)) {
            if !key.starts_with(prefix) {
                break;
            }
            if out.len() >= limit || bytes >= SCAN_PAGE_BYTES {
                more = true;
                break;
            }
            bytes += key.len() + entry.value.len();
            out.push((key.clone(), entry.version, entry.value.clone()));
        }
        (out, more)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(k: &str, v: &str) -> Mutation {
        Mutation::Put(k.as_bytes().to_vec(), v.as_bytes().to_vec())
    }

    #[test]
    fn conditions_decide_atomically() {
        let mut s = State::new();
        let create = Txn { conds: vec![Cond { key: b"a".to_vec(), expect: EXPECT_ABSENT }], mutations: vec![put("a", "1"), put("b", "2")] };
        assert_eq!(s.apply(1, &create), Outcome::Committed(1));
        assert_eq!(s.apply(2, &create), Outcome::ConditionFailed(0));
        assert_eq!(s.get(b"b"), Some((1, b"2".to_vec())));
        let swap = Txn { conds: vec![Cond { key: b"a".to_vec(), expect: 1 }], mutations: vec![Mutation::Delete(b"a".to_vec())] };
        assert_eq!(s.apply(3, &swap), Outcome::Committed(3));
        assert_eq!(s.get(b"a"), None);
        assert_eq!(s.applied, 3);
    }

    #[test]
    fn scan_respects_prefix_and_cursor() {
        let mut s = State::new();
        let t = Txn { conds: vec![], mutations: vec![put("d/1/a", "x"), put("d/1/b", "y"), put("d/2/a", "z")] };
        s.apply(1, &t);
        let (rows, more) = s.scan(b"d/1/", b"", 1);
        assert_eq!(rows.len(), 1);
        assert!(more);
        let (rows, more) = s.scan(b"d/1/", &rows[0].0, 10);
        assert_eq!(rows[0].0, b"d/1/b".to_vec());
        assert!(!more);
    }

    #[test]
    fn scan_page_is_bounded_by_size() {
        let mut s = State::new();
        let large = "x".repeat(SCAN_PAGE_BYTES);
        s.apply(1, &Txn { conds: vec![], mutations: vec![put("d/1/a", &large), put("d/1/b", "y")] });
        let (rows, more) = s.scan(b"d/1/", b"", 10);
        assert_eq!(rows.len(), 1);
        assert!(more);
        let (rows, more) = s.scan(b"d/1/", &rows[0].0, 10);
        assert_eq!(rows[0].0, b"d/1/b".to_vec());
        assert!(!more);
    }

    #[test]
    fn txn_codec_round_trip() {
        let t = Txn { conds: vec![Cond { key: b"k".to_vec(), expect: EXPECT_PRESENT }], mutations: vec![put("k", "v"), Mutation::Delete(b"z".to_vec())] };
        assert_eq!(decode_txn(&encode_txn(&t)).unwrap(), (None, t));
    }
}
