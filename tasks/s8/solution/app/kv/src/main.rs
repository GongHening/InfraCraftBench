// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! latkv: one replica of one Lattice FS metadata shard.
//!
//! Usage: latkv --shard S --replica R --listen HOST:PORT --http HOST:PORT
//!              --data DIR --peers 0=HOST:PORT,1=HOST:PORT,2=HOST:PORT [--sync-follower]

mod codec;
mod raft;
mod state;
mod wal;

use codec::{Buf, Cursor};
use raft::{Node, ProposeError};
use state::Outcome;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const SCAN_LIMIT_MAX: u32 = 4096;

struct Args {
    shard: u32,
    replica: u32,
    listen: String,
    http: String,
    data: PathBuf,
    peers: Vec<(u32, String)>,
    sync_follower: bool,
}

fn value(it: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    it.next().ok_or_else(|| format!("{} needs a value", flag))
}

fn parse_args() -> Result<Args, String> {
    let mut shard: Option<u32> = None;
    let mut replica: Option<u32> = None;
    let mut listen: Option<String> = None;
    let mut http: Option<String> = None;
    let mut data: Option<PathBuf> = None;
    let mut peers_spec: Option<String> = None;
    let mut sync_follower = true;
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        match flag.as_str() {
            "--shard" => shard = Some(value(&mut it, &flag)?.parse().map_err(|_| "bad --shard".to_string())?),
            "--replica" => replica = Some(value(&mut it, &flag)?.parse().map_err(|_| "bad --replica".to_string())?),
            "--listen" => listen = Some(value(&mut it, &flag)?),
            "--http" => http = Some(value(&mut it, &flag)?),
            "--data" => data = Some(PathBuf::from(value(&mut it, &flag)?)),
            "--peers" => peers_spec = Some(value(&mut it, &flag)?),
            "--sync-follower" => sync_follower = true,
            other => return Err(format!("unknown argument {}", other)),
        }
    }
    let replica = replica.ok_or("--replica is required")?;
    let mut peers = Vec::new();
    for item in peers_spec.ok_or("--peers is required")?.split(',') {
        let (id, addr) = item.split_once('=').ok_or_else(|| format!("bad peer {}", item))?;
        let id: u32 = id.trim().parse().map_err(|_| format!("bad peer id {}", id))?;
        if id != replica {
            peers.push((id, addr.trim().to_string()));
        }
    }
    if peers.len() != 2 {
        return Err("a shard group has exactly three replicas".to_string());
    }
    Ok(Args {
        shard: shard.ok_or("--shard is required")?,
        replica,
        listen: listen.ok_or("--listen is required")?,
        http: http.ok_or("--http is required")?,
        data: data.ok_or("--data is required")?,
        peers,
        sync_follower,
    })
}

fn not_leader(node: &Node, hint: Option<u32>) -> (u8, Vec<u8>) {
    node.counters.not_leader.fetch_add(1, Ordering::Relaxed);
    let mut b = Buf::new();
    b.u32(hint.unwrap_or(u32::MAX));
    (codec::ST_NOT_LEADER, b.into_vec())
}

fn dispatch(node: &Node, op: u8, body: &[u8]) -> (u8, Vec<u8>) {
    match op {
        codec::OP_GET => {
            let mut c = Cursor::new(body);
            let key = match c.bytes() {
                Ok(k) => k,
                Err(_) => return (codec::ST_BAD_REQUEST, Vec::new()),
            };
            node.counters.reads.fetch_add(1, Ordering::Relaxed);
            match node.read(|s| s.get(&key)) {
                Ok(Some((version, value))) => {
                    let mut b = Buf::new();
                    b.u64(version).bytes(&value);
                    (codec::ST_OK, b.into_vec())
                }
                Ok(None) => (codec::ST_NOT_FOUND, Vec::new()),
                Err(hint) => not_leader(node, hint),
            }
        }
        codec::OP_TXN => {
            if state::decode_txn(body).is_err() {
                return (codec::ST_BAD_REQUEST, Vec::new());
            }
            match node.propose(body.to_vec()) {
                Ok(Outcome::Committed(index)) => {
                    let mut b = Buf::new();
                    b.u64(index);
                    (codec::ST_OK, b.into_vec())
                }
                Ok(Outcome::ConditionFailed(which)) => {
                    let mut b = Buf::new();
                    b.u32(which);
                    (codec::ST_CONDITION_FAILED, b.into_vec())
                }
                Err(ProposeError::NotLeader(hint)) => not_leader(node, hint),
                Err(ProposeError::Unavailable) => (codec::ST_UNAVAILABLE, Vec::new()),
                Err(ProposeError::Internal(message)) => {
                    eprintln!("latkv: proposal failed: {}", message);
                    (codec::ST_INTERNAL, Vec::new())
                }
            }
        }
        codec::OP_SCAN => {
            let mut c = Cursor::new(body);
            let parsed = (c.bytes(), c.bytes(), c.u32());
            let (prefix, after, limit) = match parsed {
                (Ok(p), Ok(a), Ok(l)) => (p, a, l.clamp(1, SCAN_LIMIT_MAX) as usize),
                _ => return (codec::ST_BAD_REQUEST, Vec::new()),
            };
            node.counters.scans.fetch_add(1, Ordering::Relaxed);
            match node.read(|s| s.scan(&prefix, &after, limit)) {
                Ok((rows, more)) => {
                    let mut b = Buf::new();
                    b.u32(rows.len() as u32);
                    for (key, version, value) in rows.iter() {
                        b.bytes(key).u64(*version).bytes(value);
                    }
                    b.u8(more as u8);
                    (codec::ST_OK, b.into_vec())
                }
                Err(hint) => not_leader(node, hint),
            }
        }
        codec::OP_STATUS => {
            let guard = node.lock();
            let mut b = Buf::new();
            let role = match guard.role {
                raft::Role::Follower => 0u8,
                raft::Role::Candidate => 1u8,
                raft::Role::Leader => 2u8,
            };
            b.u32(node.cfg.id)
                .u8(role)
                .u64(guard.term)
                .u32(guard.leader.unwrap_or(u32::MAX))
                .u64(guard.commit)
                .u64(guard.state.applied);
            (codec::ST_OK, b.into_vec())
        }
        codec::OP_VOTE => match node.handle_vote(body) {
            Ok(reply) => (codec::ST_OK, reply),
            Err(_) => (codec::ST_BAD_REQUEST, Vec::new()),
        },
        codec::OP_APPEND => match node.handle_append(body) {
            Ok(reply) => (codec::ST_OK, reply),
            Err(e) => {
                eprintln!("latkv: append rejected: {}", e);
                (codec::ST_INTERNAL, Vec::new())
            }
        },
        _ => (codec::ST_BAD_REQUEST, Vec::new()),
    }
}

fn serve_conn(node: Arc<Node>, mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    // The leader and term last replicated on this connection.
    let mut replicating: Option<(u32, u64)> = None;
    loop {
        let frame = match codec::read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(e) => {
                if let Some((leader, term)) = replicating {
                    node.leader_connection_closed(leader, term);
                }
                return Err(e);
            }
        };
        if frame.len() >= 21 && frame[0] == codec::OP_APPEND {
            let mut c = Cursor::new(&frame[9..]);
            if let (Ok(term), Ok(leader)) = (c.u64(), c.u32()) {
                replicating = Some((leader, term));
            }
        }
        if frame.len() < 9 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "short request frame"));
        }
        let op = frame[0];
        let mut id = [0u8; 8];
        id.copy_from_slice(&frame[1..9]);
        let (status, payload) = dispatch(&node, op, &frame[9..]);
        let mut header = Buf::new();
        header.u8(op | 0x80).u64(u64::from_be_bytes(id)).u8(status);
        let mut out = header.into_vec();
        out.extend_from_slice(&payload);
        codec::write_frame(&mut stream, &out)?;
    }
}

fn handle_http(node: &Node, mut stream: TcpStream) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("/").to_string();
    let (code, content_type, body) = match path.as_str() {
        "/healthz" => {
            let ready = node.ready();
            (if ready { 200 } else { 503 }, "application/json", format!("{{\"ready\": {}}}", ready))
        }
        "/status" => (200, "application/json", node.status_json()),
        "/metrics" => (200, "text/plain; version=0.0.4", node.metrics_text()),
        _ => (404, "text/plain", "not found\n".to_string()),
    };
    let reason = match code {
        200 => "OK",
        503 => "Service Unavailable",
        _ => "Not Found",
    };
    write!(
        stream,
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        code,
        reason,
        content_type,
        body.len(),
        body
    )?;
    stream.flush()
}

fn serve_http(node: Arc<Node>, addr: String) {
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("latkv: cannot bind http {}: {}", addr, e);
            process::exit(1);
        }
    };
    for stream in listener.incoming().flatten() {
        let node = Arc::clone(&node);
        thread::spawn(move || {
            let _ = handle_http(&node, stream);
        });
    }
}

fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("latkv: {}", e);
            process::exit(2);
        }
    };
    let cfg = raft::Config {
        shard: args.shard,
        id: args.replica,
        peers: args.peers.clone(),
        data_dir: args.data.clone(),
        sync_follower: args.sync_follower,
    };
    let node = match Node::open(cfg) {
        Ok(n) => n,
        Err(e) => {
            eprintln!("latkv: cannot open {}: {}", args.data.display(), e);
            process::exit(1);
        }
    };
    let listener = match TcpListener::bind(&args.listen) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("latkv: cannot bind {}: {}", args.listen, e);
            process::exit(1);
        }
    };
    Node::start(&node);
    let http_node = Arc::clone(&node);
    let http_addr = args.http.clone();
    thread::spawn(move || serve_http(http_node, http_addr));
    eprintln!("latkv: shard {} replica {} serving {}", args.shard, args.replica, args.listen);
    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                let node = Arc::clone(&node);
                thread::spawn(move || {
                    let _ = serve_conn(node, s);
                });
            }
            Err(e) => eprintln!("latkv: accept failed: {}", e),
        }
    }
}
