// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Peer assist (experimental, off by default): fetch whole files from other
//! nodes that already have the version before falling back to the origin.

use std::time::{Duration, Instant};

use crate::config::PeerRef;
use crate::fetch::{node_headers, FileSpec};
use crate::http;
use crate::state::Daemon;

/// Peers in a stable order, so repeated attempts hit the same warm caches.
pub fn ordered_peers(d: &Daemon) -> Vec<PeerRef> {
    let mut peers: Vec<PeerRef> = d.cfg.peers.iter().filter(|p| p.id != d.cfg.node_id).cloned().collect();
    peers.sort_by(|a, b| a.id.cmp(&b.id));
    peers
}

pub fn fetch_via_peers(d: &Daemon, model: &str, version: &str, spec: &FileSpec) -> Result<u64, String> {
    let path = format!("/v1/peer/{}/{}/{}", model, version, spec.name);
    for peer in ordered_peers(d) {
        let mut file = d.store.create_part(model, version, &spec.name).map_err(|e| e.to_string())?;
        let url = format!("http://{}", peer.addr);
        let deadline = Instant::now() + Duration::from_secs(d.cfg.file_timeout_secs);
        match http::exchange("GET", &url, &path, &node_headers(d), &[], &mut file, deadline) {
            Ok((resp, n)) if resp.status == 200 || resp.status == 206 => {
                d.add_downloaded(n);
                return Ok(n);
            }
            Ok(_) => continue,
            Err(e) => {
                eprintln!("brambled: peer {} for {}: {}", peer.id, spec.name, e);
                continue;
            }
        }
    }
    Err("no peer could serve the file".to_string())
}
