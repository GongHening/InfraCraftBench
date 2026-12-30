// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Replication for one shard group (three replicas).
//!
//! Terms, votes, log matching and majority commit follow the usual Raft rules.
//! The leader serves reads from its applied state; followers redirect clients.
//! Log entries carry encoded transactions; an empty entry is the leader's
//! no-op for a new term.

use crate::codec::{self, Buf, Cursor};
use crate::state::{decode_txn, Outcome, State};
use crate::wal::{HardState, LogEntry, Wal};
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const HEARTBEAT: Duration = Duration::from_millis(50);
const ELECTION_MIN_MS: u64 = 300;
const ELECTION_SPREAD_MS: u64 = 200;
/// A leader serves reads for this long after it sent a message that a majority acknowledged. A follower that
/// acknowledged one refuses votes for ELECTION_MIN_MS, so no other leader exists within this time.
const READ_LEASE_MS: u64 = ELECTION_MIN_MS / 2;
const PROPOSE_TIMEOUT: Duration = Duration::from_secs(3);
const PEER_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_BATCH: u64 = 256;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

impl Role {
    pub fn name(self) -> &'static str {
        match self {
            Role::Follower => "follower",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        }
    }
}

pub struct Config {
    pub shard: u32,
    pub id: u32,
    /// Other replicas of this shard: (replica id, host:port).
    pub peers: Vec<(u32, String)>,
    pub data_dir: PathBuf,
    /// Flush every acknowledged append to stable storage.
    pub sync_follower: bool,
}

pub enum ProposeError {
    NotLeader(Option<u32>),
    Unavailable,
    Internal(String),
}

#[derive(Default)]
pub struct Counters {
    pub proposals: AtomicU64,
    pub conflicts: AtomicU64,
    pub reads: AtomicU64,
    pub scans: AtomicU64,
    pub elections: AtomicU64,
    pub not_leader: AtomicU64,
    pub unavailable: AtomicU64,
}

pub struct Inner {
    pub role: Role,
    pub term: u64,
    pub voted_for: Option<u32>,
    pub leader: Option<u32>,
    pub log: Vec<LogEntry>,
    pub commit: u64,
    durable_index: u64,
    pub state: State,
    results: HashMap<(u64, u64), Outcome>,
    waiting: HashSet<(u64, u64)>,
    next_index: HashMap<u32, u64>,
    match_index: HashMap<u32, u64>,
    contact: HashMap<u32, Instant>,
    election_deadline: Instant,
    leader_contact: Option<Instant>,
    last_broadcast: Instant,
    wal: Wal,
    rng: u64,
}

impl Inner {
    pub fn last_index(&self) -> u64 {
        self.log.len() as u64
    }

    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 || index > self.last_index() {
            0
        } else {
            self.log[(index - 1) as usize].term
        }
    }

    pub fn wal_bytes(&self) -> u64 {
        self.wal.bytes
    }

    fn next_random(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.rng = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    fn reset_election(&mut self) {
        let jitter = self.next_random() % ELECTION_SPREAD_MS;
        self.election_deadline = Instant::now() + Duration::from_millis(ELECTION_MIN_MS + jitter);
    }

    fn persist_hard_state(&mut self) {
        let hard = HardState { term: self.term, voted_for: self.voted_for };
        if let Err(e) = self.wal.save_hard_state(&hard) {
            eprintln!("latkv: cannot persist hard state: {}", e);
            std::process::abort();
        }
    }

    fn become_follower(&mut self, term: u64, leader: Option<u32>) {
        let changed = term != self.term;
        if changed {
            self.term = term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.leader = leader;
        if changed {
            self.persist_hard_state();
        }
        self.reset_election();
    }

    fn apply_committed(&mut self) {
        while self.state.applied < self.commit {
            let index = self.state.applied + 1;
            let entry = &self.log[(index - 1) as usize];
            let request = (entry.term, index);
            let data = entry.data.clone();
            let outcome = if data.is_empty() {
                self.state.applied = index;
                Outcome::Committed(index)
            } else {
                match decode_txn(&data) {
                    Ok((nonce, txn)) => self.state.apply_request(index, nonce, &txn),
                    Err(e) => {
                        eprintln!("latkv: skipping undecodable entry {}: {}", index, e);
                        self.state.applied = index;
                        Outcome::ConditionFailed(u32::MAX)
                    }
                }
            };
            if self.waiting.contains(&request) {
                self.results.insert(request, outcome);
            }
        }
    }
}

pub struct Node {
    pub cfg: Config,
    pub inner: Mutex<Inner>,
    pub cv: Condvar,
    replicate: Condvar,
    wal_flush: Mutex<()>,
    pub counters: Counters,
}

fn majority(cfg: &Config) -> usize {
    (cfg.peers.len() + 1) / 2 + 1
}

fn resolve(addr: &str) -> io::Result<SocketAddr> {
    addr.to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("cannot resolve {}", addr)))
}

/// One reusable connection to a peer replica.
pub struct PeerConn {
    addr: String,
    stream: Option<TcpStream>,
    next_id: u64,
}

impl PeerConn {
    pub fn new(addr: &str) -> PeerConn {
        PeerConn { addr: addr.to_string(), stream: None, next_id: 1 }
    }

    pub fn reset(&mut self) {
        self.stream = None;
    }

    pub fn call(&mut self, op: u8, body: &[u8], timeout: Duration) -> io::Result<Vec<u8>> {
        if self.stream.is_none() {
            let target = resolve(&self.addr)?;
            let stream = TcpStream::connect_timeout(&target, timeout)?;
            stream.set_nodelay(true)?;
            self.stream = Some(stream);
        }
        let id = self.next_id;
        self.next_id += 1;
        let mut header = Buf::new();
        header.u8(op).u64(id);
        let mut payload = header.into_vec();
        payload.extend_from_slice(body);
        let result = match self.stream.as_mut() {
            Some(stream) => exchange(stream, &payload, timeout),
            None => Err(io::Error::new(io::ErrorKind::NotConnected, "no stream")),
        };
        let reply = match result {
            Ok(r) => r,
            Err(e) => {
                self.stream = None;
                return Err(e);
            }
        };
        if reply.len() < 10 || reply[0] != (op | 0x80) || reply[1..9] != id.to_be_bytes()[..] {
            self.stream = None;
            return Err(io::Error::new(io::ErrorKind::InvalidData, "mismatched peer reply"));
        }
        if reply[9] != codec::ST_OK {
            return Err(io::Error::new(io::ErrorKind::Other, format!("peer status {}", reply[9])));
        }
        Ok(reply[10..].to_vec())
    }
}

fn exchange(stream: &mut TcpStream, payload: &[u8], timeout: Duration) -> io::Result<Vec<u8>> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    codec::write_frame(stream, payload)?;
    codec::read_frame(stream)
}

fn append_reply(term: u64, ok: bool, matched: u64) -> Vec<u8> {
    let mut b = Buf::new();
    b.u64(term).u8(ok as u8).u64(matched);
    b.into_vec()
}

fn parse_append_reply(reply: &[u8]) -> io::Result<(u64, bool, u64)> {
    let mut c = Cursor::new(reply);
    let term = c.u64()?;
    let ok = c.u8()? == 1;
    let matched = c.u64()?;
    Ok((term, ok, matched))
}

impl Node {
    pub fn open(cfg: Config) -> io::Result<Arc<Node>> {
        let (wal, log, hard) = Wal::open(&cfg.data_dir)?;
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(1);
        let seed = nanos ^ ((cfg.id as u64 + 1) << 40) ^ ((cfg.shard as u64 + 1) << 48);
        let mut inner = Inner {
            role: Role::Follower,
            term: hard.term,
            voted_for: hard.voted_for,
            leader: None,
            durable_index: log.len() as u64,
            log,
            commit: 0,
            state: State::new(),
            results: HashMap::new(),
            waiting: HashSet::new(),
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            contact: HashMap::new(),
            // The previous run may have acknowledged a leader just before it stopped. Its time is lost, so refuse
            // votes until the read lease that rests on such an acknowledgement has run out.
            leader_contact: if hard.term > 0 {
                Instant::now().checked_sub(Duration::from_millis(ELECTION_MIN_MS - READ_LEASE_MS))
            } else {
                None
            },
            election_deadline: Instant::now(),
            last_broadcast: Instant::now(),
            wal,
            rng: seed | 1,
        };
        inner.reset_election();
        // Spread the first leaders across hosts when starting an empty cluster.
        // Restarts and later elections continue to use randomized deadlines.
        if hard.term == 0 && inner.log.is_empty() && cfg.id == cfg.shard % (cfg.peers.len() as u32 + 1) {
            inner.election_deadline = Instant::now() + Duration::from_millis(ELECTION_MIN_MS / 2);
        }
        Ok(Arc::new(Node { cfg, inner: Mutex::new(inner), cv: Condvar::new(), replicate: Condvar::new(),
            wal_flush: Mutex::new(()), counters: Counters::default() }))
    }

    pub fn start(node: &Arc<Node>) {
        let ticker = Arc::clone(node);
        thread::Builder::new()
            .name("ticker".to_string())
            .spawn(move || ticker.tick_loop())
            .expect("spawn ticker");
        for (peer, addr) in node.cfg.peers.clone() {
            let replicator = Arc::clone(node);
            thread::Builder::new()
                .name(format!("repl-{}", peer))
                .spawn(move || replicator.replicate_loop(peer, addr))
                .expect("spawn replicator");
        }
    }

    pub fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn tick_loop(self: Arc<Self>) {
        loop {
            thread::sleep(Duration::from_millis(20));
            let mut guard = self.lock();
            let now = Instant::now();
            if guard.role == Role::Leader {
                if now.duration_since(guard.last_broadcast) >= HEARTBEAT {
                    guard.last_broadcast = now;
                    self.replicate.notify_all();
                }
            } else if now >= guard.election_deadline {
                start_pre_vote(&self, &mut guard);
            }
        }
    }

    fn replicate_loop(self: Arc<Self>, peer: u32, addr: String) {
        let mut conn = PeerConn::new(&addr);
        loop {
            let (term, payload) = {
                let mut guard = self.lock();
                let has_pending = guard.role == Role::Leader &&
                    guard.next_index.get(&peer).is_some_and(|next| *next <= guard.last_index());
                if !has_pending {
                    let (next_guard, _) = self.replicate.wait_timeout(guard, HEARTBEAT).unwrap_or_else(|p| p.into_inner());
                    guard = next_guard;
                }
                if guard.role != Role::Leader {
                    continue;
                }
                let inner: &mut Inner = &mut guard;
                let last = inner.last_index();
                let next = inner.next_index.get(&peer).copied().unwrap_or(last + 1).max(1).min(last + 1);
                let prev = next - 1;
                let mut end = prev;
                let mut bytes = 49;
                while end < last.min(prev + MAX_BATCH) {
                    let entry = &inner.log[end as usize];
                    let entry_bytes = 12 + entry.data.len();
                    if end > prev && bytes + entry_bytes > codec::MAX_FRAME {
                        break;
                    }
                    bytes += entry_bytes;
                    end += 1;
                }
                let mut body = Buf::new();
                body.u64(inner.term)
                    .u32(self.cfg.id)
                    .u64(prev)
                    .u64(inner.term_at(prev))
                    .u64(inner.commit)
                    .u32((end - prev) as u32);
                for index in next..=end {
                    let entry = &inner.log[(index - 1) as usize];
                    body.u64(entry.term).bytes(&entry.data);
                }
                (inner.term, body.into_vec())
            };
            let sent = Instant::now();
            let reply = match conn.call(codec::OP_APPEND, &payload, PEER_TIMEOUT) {
                Ok(r) => r,
                Err(_) => {
                    conn.reset();
                    thread::sleep(HEARTBEAT);
                    continue;
                }
            };
            let (peer_term, ok, matched) = match parse_append_reply(&reply) {
                Ok(parsed) => parsed,
                Err(_) => {
                    conn.reset();
                    thread::sleep(HEARTBEAT);
                    continue;
                }
            };
            let mut guard = self.lock();
            let inner: &mut Inner = &mut guard;
            if peer_term > inner.term {
                inner.become_follower(peer_term, None);
                continue;
            }
            if inner.role != Role::Leader || inner.term != term {
                continue;
            }
            if ok {
                inner.contact.insert(peer, sent);
                inner.match_index.insert(peer, matched);
                inner.next_index.insert(peer, matched + 1);
                advance_commit(&self.cfg, inner);
                self.cv.notify_all();
            } else {
                let next = inner.next_index.get(&peer).copied().unwrap_or(1);
                let lowered = (matched + 1).min(next.saturating_sub(1)).max(1);
                inner.next_index.insert(peer, lowered);
            }
        }
    }

    /// Append a transaction and wait until it is applied (or leadership is lost).
    pub fn propose(&self, data: Vec<u8>) -> Result<Outcome, ProposeError> {
        self.counters.proposals.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.lock();
        if guard.role != Role::Leader {
            return Err(ProposeError::NotLeader(guard.leader));
        }
        let term = guard.term;
        let index = guard.last_index() + 1;
        let entry = LogEntry { term, index, data };
        let file = guard.wal.sync_handle().map_err(|e| ProposeError::Internal(e.to_string()))?;
        let flush = self.wal_flush.lock().unwrap_or_else(|p| p.into_inner());
        if let Err(e) = guard.wal.append(std::slice::from_ref(&entry), false) {
            eprintln!("latkv: cannot append leader entry {}: {}", index, e);
            std::process::abort();
        }
        guard.log.push(entry);
        let request = (term, index);
        guard.waiting.insert(request);
        self.replicate.notify_all();
        let deadline = Instant::now() + PROPOSE_TIMEOUT;

        // Ship the entry while flushing the local file. No other append to
        // this WAL can race the flush or its durable file-length observation.
        drop(guard);
        if let Err(e) = file.sync_data() {
            eprintln!("latkv: cannot flush leader entry {}: {}", index, e);
            std::process::abort();
        }
        drop(flush);
        let mut guard = self.lock();
        if guard.term_at(index) == term {
            guard.durable_index = guard.durable_index.max(index);
            if guard.role == Role::Leader {
                advance_commit(&self.cfg, &mut guard);
                self.cv.notify_all();
            }
        }

        loop {
            let now = Instant::now();
            let still_leader = guard.role == Role::Leader && guard.term == term;
            if still_leader {
                if let Some(outcome) = guard.results.remove(&request) {
                    guard.waiting.remove(&request);
                    if let Outcome::ConditionFailed(_) = outcome {
                        self.counters.conflicts.fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(outcome);
                }
            }
            if !still_leader || now >= deadline {
                guard.waiting.remove(&request);
                guard.results.remove(&request);
                self.counters.unavailable.fetch_add(1, Ordering::Relaxed);
                return Err(ProposeError::Unavailable);
            }
            let (next_guard, _) = self.cv.wait_timeout(guard, deadline - now).unwrap_or_else(|p| p.into_inner());
            guard = next_guard;
        }
    }

    /// Run `read` against the applied state when this replica leads the shard.
    pub fn read<T>(&self, read: impl FnOnce(&State) -> T) -> Result<T, Option<u32>> {
        let mut guard = self.lock();
        let wait_until = Instant::now() + HEARTBEAT;
        loop {
            if guard.role != Role::Leader {
                return Err(guard.leader);
            }
            // Followers refuse votes while their AppendEntries lease is live.
            // Count time from transmission, not an acknowledgement that may
            // have been delayed by network or disk work.
            if guard.term_at(guard.commit) == guard.term && has_quorum_lease(&self.cfg, &guard) {
                return Ok(read(&guard.state));
            }
            let now = Instant::now();
            if now >= wait_until {
                return Err(None);
            }
            if now.duration_since(guard.last_broadcast) >= Duration::from_millis(20) {
                guard.last_broadcast = now;
                self.replicate.notify_all();
            }
            let (next, _) = self.cv.wait_timeout(guard, wait_until - now).unwrap_or_else(|p| p.into_inner());
            guard = next;
        }
    }

    pub fn handle_vote(&self, body: &[u8]) -> io::Result<Vec<u8>> {
        let mut c = Cursor::new(body);
        let term = c.u64()?;
        let candidate = c.u32()?;
        let last_index = c.u64()?;
        let last_term = c.u64()?;
        let pre_vote = if c.done() { false } else { c.u8()? == 1 };
        let mut guard = self.lock();
        let inner: &mut Inner = &mut guard;
        let leader_recent = inner.leader_contact.is_some_and(|contact| {
            contact.elapsed() < Duration::from_millis(ELECTION_MIN_MS)
        }) || (inner.role == Role::Leader && has_quorum_lease(&self.cfg, inner));
        let mine = inner.last_index();
        let mine_term = inner.term_at(mine);
        let up_to_date = last_term > mine_term || (last_term == mine_term && last_index >= mine);
        if pre_vote {
            let mut out = Buf::new();
            out.u64(inner.term).u8((!leader_recent && term > inner.term && up_to_date) as u8);
            return Ok(out.into_vec());
        }
        let advanced = term > inner.term && !leader_recent;
        if advanced {
            inner.term = term;
            inner.voted_for = None;
            inner.role = Role::Follower;
            inner.leader = None;
            inner.reset_election();
        }
        let free = inner.voted_for.is_none() || inner.voted_for == Some(candidate);
        let granted = !leader_recent && term == inner.term && up_to_date && free;
        if granted {
            inner.voted_for = Some(candidate);
            inner.reset_election();
        }
        if advanced || granted {
            inner.persist_hard_state();
        }
        let mut out = Buf::new();
        out.u64(inner.term).u8(granted as u8);
        Ok(out.into_vec())
    }

    pub fn handle_append(&self, body: &[u8]) -> io::Result<Vec<u8>> {
        let mut c = Cursor::new(body);
        let term = c.u64()?;
        let leader = c.u32()?;
        let prev = c.u64()?;
        let prev_term = c.u64()?;
        let leader_commit = c.u64()?;
        let count = c.u32()? as u64;
        if count > MAX_BATCH {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "append batch too large"));
        }
        let mut entries = Vec::with_capacity(count as usize);
        for k in 0..count {
            let entry_term = c.u64()?;
            let data = c.bytes()?;
            entries.push(LogEntry { term: entry_term, index: prev + 1 + k, data });
        }
        let mut guard = self.lock();
        let inner: &mut Inner = &mut guard;
        if term < inner.term {
            return Ok(append_reply(inner.term, false, 0));
        }
        if term > inner.term || inner.role != Role::Follower {
            inner.become_follower(term, Some(leader));
        } else {
            inner.leader = Some(leader);
            inner.reset_election();
        }
        if prev > inner.last_index() {
            return Ok(append_reply(inner.term, false, inner.last_index()));
        }
        if inner.term_at(prev) != prev_term {
            return Ok(append_reply(inner.term, false, prev.saturating_sub(1)));
        }
        let mut first_new = entries.len();
        for (k, entry) in entries.iter().enumerate() {
            if entry.index > inner.last_index() || inner.term_at(entry.index) != entry.term {
                first_new = k;
                break;
            }
        }
        let matched = prev + count;
        if first_new < entries.len() || (self.cfg.sync_follower && matched > inner.durable_index) {
            let _flush = self.wal_flush.lock().unwrap_or_else(|p| p.into_inner());
            if first_new < entries.len() {
                let first_index = entries[first_new].index;
                if first_index <= inner.last_index() {
                    if first_index <= inner.commit {
                        return Err(io::Error::new(io::ErrorKind::InvalidData, "refusing to rewrite a committed entry"));
                    }
                    inner.log.truncate((first_index - 1) as usize);
                    inner.wal.rewrite(&inner.log)?;
                    inner.durable_index = inner.last_index();
                }
                let fresh = entries.split_off(first_new);
                inner.wal.append(&fresh, self.cfg.sync_follower)?;
                inner.log.extend(fresh);
            } else {
                // A former leader may already have this entry in memory
                // while its own caller is completing a local flush.
                inner.wal.sync_data()?;
            }
            if self.cfg.sync_follower {
                inner.durable_index = inner.last_index();
            }
        }
        inner.leader_contact = Some(Instant::now());
        inner.reset_election();
        let target = leader_commit.min(matched);
        if target > inner.commit {
            inner.commit = target;
            inner.apply_committed();
        }
        Ok(append_reply(inner.term, true, matched))
    }

    /// The connection on which `leader` replicated `term` closed. A process exit
    /// closes the connections to both followers at once, so they need not wait
    /// for the election timeout. A connection that only one follower lost is
    /// harmless: the other follower still has a recent leader contact and
    /// refuses the pre-vote.
    pub fn leader_connection_closed(&self, leader: u32, term: u64) {
        let mut guard = self.lock();
        let inner: &mut Inner = &mut guard;
        if inner.role != Role::Follower || inner.leader != Some(leader) || inner.term != term {
            return;
        }
        inner.leader_contact = None;
        let soon = Instant::now() + Duration::from_millis(20 + inner.next_random() % 100);
        if soon < inner.election_deadline {
            inner.election_deadline = soon;
        }
    }

    pub fn ready(&self) -> bool {
        let guard = self.lock();
        guard.role == Role::Leader || guard.leader.is_some()
    }

    pub fn status_json(&self) -> String {
        let guard = self.lock();
        let leader = match guard.leader {
            Some(l) => l.to_string(),
            None => "null".to_string(),
        };
        format!(
            "{{\"shard\": {}, \"replica\": {}, \"role\": \"{}\", \"term\": {}, \"leader\": {}, \"commit\": {}, \"applied\": {}, \"last_index\": {}, \"keys\": {}}}",
            self.cfg.shard,
            self.cfg.id,
            guard.role.name(),
            guard.term,
            leader,
            guard.commit,
            guard.state.applied,
            guard.last_index(),
            guard.state.len()
        )
    }

    pub fn metrics_text(&self) -> String {
        let guard = self.lock();
        let labels = format!("shard=\"{}\",replica=\"{}\"", self.cfg.shard, self.cfg.id);
        let c = &self.counters;
        let mut out = String::new();
        out.push_str("# TYPE lattice_kv_is_leader gauge\n");
        out.push_str(&format!("lattice_kv_is_leader{{{}}} {}\n", labels, (guard.role == Role::Leader) as u8));
        out.push_str("# TYPE lattice_kv_term gauge\n");
        out.push_str(&format!("lattice_kv_term{{{}}} {}\n", labels, guard.term));
        out.push_str("# TYPE lattice_kv_commit_index gauge\n");
        out.push_str(&format!("lattice_kv_commit_index{{{}}} {}\n", labels, guard.commit));
        out.push_str("# TYPE lattice_kv_keys gauge\n");
        out.push_str(&format!("lattice_kv_keys{{{}}} {}\n", labels, guard.state.len()));
        out.push_str("# TYPE lattice_kv_state_bytes gauge\n");
        out.push_str(&format!("lattice_kv_state_bytes{{{}}} {}\n", labels, guard.state.bytes()));
        out.push_str("# TYPE lattice_kv_wal_bytes gauge\n");
        out.push_str(&format!("lattice_kv_wal_bytes{{{}}} {}\n", labels, guard.wal_bytes()));
        out.push_str("# TYPE lattice_kv_requests_total counter\n");
        let rows = [
            ("txn", "OK", c.proposals.load(Ordering::Relaxed)),
            ("txn", "CONDITION_FAILED", c.conflicts.load(Ordering::Relaxed)),
            ("txn", "UNAVAILABLE", c.unavailable.load(Ordering::Relaxed)),
            ("get", "OK", c.reads.load(Ordering::Relaxed)),
            ("scan", "OK", c.scans.load(Ordering::Relaxed)),
            ("any", "NOT_LEADER", c.not_leader.load(Ordering::Relaxed)),
        ];
        for (op, code, value) in rows.iter() {
            out.push_str(&format!("lattice_kv_requests_total{{{},op=\"{}\",code=\"{}\"}} {}\n", labels, op, code, value));
        }
        out.push_str("# TYPE lattice_kv_elections_total counter\n");
        out.push_str(&format!("lattice_kv_elections_total{{{}}} {}\n", labels, c.elections.load(Ordering::Relaxed)));
        out
    }
}

fn has_quorum_lease(cfg: &Config, inner: &Inner) -> bool {
    let lease = Duration::from_millis(READ_LEASE_MS);
    let fresh = inner.contact.values().filter(|sent| sent.elapsed() < lease).count();
    1 + fresh >= majority(cfg)
}

fn request_vote(addr: &str, term: u64, candidate: u32, index: u64, last_term: u64, pre_vote: bool) -> Option<(u64, bool)> {
    let mut body = Buf::new();
    body.u64(term).u32(candidate).u64(index).u64(last_term);
    if pre_vote {
        body.u8(1);
    }
    let mut conn = PeerConn::new(addr);
    let reply = conn.call(codec::OP_VOTE, &body.into_vec(), Duration::from_millis(750)).ok()?;
    let mut cursor = Cursor::new(&reply);
    Some((cursor.u64().ok()?, cursor.u8().ok()? == 1))
}

fn start_pre_vote(node: &Arc<Node>, inner: &mut Inner) {
    inner.reset_election();
    let deadline = inner.election_deadline;
    let term = inner.term + 1;
    let last_index = inner.last_index();
    let last_term = inner.term_at(last_index);
    let votes = Arc::new(AtomicU64::new(1));
    for (_, addr) in node.cfg.peers.clone() {
        let node = Arc::clone(node);
        let votes = Arc::clone(&votes);
        thread::spawn(move || {
            let Some((peer_term, granted)) = request_vote(&addr, term, node.cfg.id, last_index, last_term, true) else {
                return;
            };
            let mut guard = node.lock();
            if guard.role == Role::Leader || guard.term + 1 != term || guard.election_deadline != deadline {
                return;
            }
            if peer_term >= term {
                guard.become_follower(peer_term, None);
            } else if granted && votes.fetch_add(1, Ordering::SeqCst) as usize + 1 >= majority(&node.cfg) {
                start_election(&node, &mut guard);
            }
        });
    }
}

fn start_election(node: &Arc<Node>, inner: &mut Inner) {
    inner.role = Role::Candidate;
    inner.term += 1;
    inner.voted_for = Some(node.cfg.id);
    inner.leader = None;
    inner.persist_hard_state();
    inner.reset_election();
    node.counters.elections.fetch_add(1, Ordering::Relaxed);
    let term = inner.term;
    let last_index = inner.last_index();
    let last_term = inner.term_at(last_index);
    let votes = Arc::new(AtomicU64::new(1));
    for (_peer, addr) in node.cfg.peers.clone() {
        let node = Arc::clone(node);
        let votes = Arc::clone(&votes);
        thread::spawn(move || {
            let Some((peer_term, granted)) = request_vote(&addr, term, node.cfg.id, last_index, last_term, false) else {
                return;
            };
            let mut guard = node.lock();
            let inner: &mut Inner = &mut guard;
            if peer_term > inner.term {
                inner.become_follower(peer_term, None);
                return;
            }
            if inner.role != Role::Candidate || inner.term != term || !granted {
                return;
            }
            let total = votes.fetch_add(1, Ordering::SeqCst) + 1;
            if total as usize >= majority(&node.cfg) {
                become_leader(&node, inner);
            }
        });
    }
}

fn become_leader(node: &Node, inner: &mut Inner) {
    inner.contact.clear();
    inner.role = Role::Leader;
    inner.leader = Some(node.cfg.id);
    let next = inner.last_index() + 1;
    for (peer, _) in node.cfg.peers.iter() {
        inner.next_index.insert(*peer, next);
        inner.match_index.insert(*peer, 0);
    }
    let entry = LogEntry { term: inner.term, index: next, data: Vec::new() };
    let _flush = node.wal_flush.lock().unwrap_or_else(|p| p.into_inner());
    if let Err(e) = inner.wal.append(std::slice::from_ref(&entry), true) {
        eprintln!("latkv: cannot append leader no-op: {}", e);
        std::process::abort();
    }
    inner.log.push(entry);
    inner.durable_index = next;
    inner.last_broadcast = Instant::now().checked_sub(HEARTBEAT).unwrap_or_else(Instant::now);
    eprintln!("latkv: shard {} replica {} leads term {}", node.cfg.shard, node.cfg.id, inner.term);
    node.cv.notify_all();
    node.replicate.notify_all();
}

fn advance_commit(cfg: &Config, inner: &mut Inner) {
    let mut n = inner.last_index().min(inner.durable_index);
    while n > inner.commit {
        if inner.term_at(n) == inner.term {
            let mut replicas = 1;
            for (peer, _) in cfg.peers.iter() {
                if inner.match_index.get(peer).copied().unwrap_or(0) >= n {
                    replicas += 1;
                }
            }
            if replicas >= majority(cfg) {
                inner.commit = n;
                break;
            }
        }
        n -= 1;
    }
    inner.apply_committed();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commits_and_append_replies_wait_for_local_durability() -> io::Result<()> {
        let root = std::env::temp_dir().join(format!(
            "latkv-local-durability-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
        ));
        let node = Node::open(Config {
            shard: 0,
            id: 0,
            peers: vec![(1, String::new()), (2, String::new())],
            data_dir: root.clone(),
            sync_follower: true,
        })?;
        {
            let mut inner = node.lock();
            inner.term = 1;
            inner.role = Role::Leader;
            let first = LogEntry { term: 1, index: 1, data: Vec::new() };
            inner.wal.append(std::slice::from_ref(&first), false)?;
            inner.log.push(first);
            inner.match_index.insert(1, 1);
            advance_commit(&node.cfg, &mut inner);
            assert_eq!(inner.commit, 0, "peer acknowledgement bypassed the leader flush");

            inner.wal.sync_data()?;
            inner.durable_index = 1;
            advance_commit(&node.cfg, &mut inner);
            assert_eq!(inner.commit, 1);

            let second = LogEntry { term: 1, index: 2, data: Vec::new() };
            inner.wal.append(std::slice::from_ref(&second), false)?;
            inner.log.push(second);
        }

        // A newer leader already has entry 2, so it only sends a matching
        // heartbeat. The former leader must flush entry 2 before replying.
        let mut heartbeat = Buf::new();
        heartbeat.u64(2).u32(1).u64(2).u64(1).u64(2).u32(0);
        let reply = node.handle_append(&heartbeat.into_vec())?;
        assert_eq!(parse_append_reply(&reply)?, (2, true, 2));
        {
            let inner = node.lock();
            assert_eq!(inner.durable_index, 2);
            assert_eq!(inner.commit, 2);
        }
        drop(node);
        std::fs::remove_dir_all(root)
    }
}
