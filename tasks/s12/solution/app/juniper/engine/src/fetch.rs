// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Weight directories from the node's cache.
//!
//! The cache belongs to a helper process, `registry/syncer.py`: it downloads, verifies and repairs the directories, so
//! that neither a slow transfer nor the digest of a large file holds up a Step. See `serve` there for the protocol.

use crate::adapters::AdapterRef;
use crate::json;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// How long the cache can be relied on to keep a directory that it has just handed out. Its own limit is 125 s.
const FRESH: Duration = Duration::from_secs(60);

#[derive(Clone, Copy)]
enum Entry {
    Requested,
    Ready(Instant),
    Deleted,
    Failed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Weights {
    /// The verified directory is in place.
    Ready,
    Pending,
    /// The version was deleted.
    Deleted,
    Failed,
}

struct Helper {
    process: Child,
    requests: ChildStdin,
}

pub struct Fetcher {
    script: String,
    helper: Option<Helper>,
    entries: Arc<Mutex<HashMap<String, Entry>>>,
}

impl Fetcher {
    pub fn new(script: &str) -> Fetcher {
        let mut fetcher = Fetcher { script: script.to_owned(), helper: None, entries: Arc::default() };
        fetcher.supervise();
        fetcher
    }

    /// The state of the weights of `id`. The first call starts to fetch them. A failure is reported once, and the next
    /// call tries again.
    pub fn weights(&mut self, id: &AdapterRef) -> Weights {
        let mut entries = self.entries.lock().unwrap();
        match entries.get(&id.release).copied() {
            Some(Entry::Requested) => Weights::Pending,
            Some(Entry::Ready(at)) if at.elapsed() < FRESH => Weights::Ready,
            Some(Entry::Deleted) => Weights::Deleted,
            Some(Entry::Failed) => {
                entries.remove(&id.release);
                Weights::Failed
            }
            _ => {
                entries.insert(id.release.clone(), Entry::Requested);
                drop(entries);
                self.request(id);
                Weights::Pending
            }
        }
    }

    /// The directory was handed to the device. It has to be verified again before the next load.
    pub fn forget(&mut self, release: &str) {
        self.entries.lock().unwrap().remove(release);
    }

    /// Starts the helper if it is not running.
    pub fn supervise(&mut self) {
        let running = match &mut self.helper {
            Some(helper) => matches!(helper.process.try_wait(), Ok(None)),
            None => false,
        };
        if !running {
            self.helper = self.start();
        }
    }

    fn request(&mut self, id: &AdapterRef) {
        let line = json::obj(vec![
            ("tenant", json::s(&id.tenant)),
            ("name", json::s(&id.name)),
            ("version", json::n(id.version)),
            ("release", json::s(&id.release)),
        ])
        .to_json()
            + "\n";
        self.supervise();
        let sent = self.helper.as_mut().is_some_and(|helper| helper.requests.write_all(line.as_bytes()).is_ok());
        if !sent {
            self.entries.lock().unwrap().insert(id.release.clone(), Entry::Failed);
        }
    }

    fn start(&self) -> Option<Helper> {
        let spawned = Command::new("python3").arg(&self.script).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn();
        let mut process = match spawned {
            Ok(process) => process,
            Err(error) => {
                eprintln!("juniper-engine: starting {}: {}", self.script, error);
                return None;
            }
        };
        let (requests, results) = (process.stdin.take()?, process.stdout.take()?);
        let entries = self.entries.clone();
        thread::spawn(move || {
            collect(results, &entries);
            // Whatever the helper left unanswered is requested again from the next one.
            entries.lock().unwrap().retain(|_, entry| !matches!(entry, Entry::Requested));
        });
        Some(Helper { process, requests })
    }
}

/// Files the results of one helper until it ends.
fn collect(results: ChildStdout, entries: &Mutex<HashMap<String, Entry>>) {
    for line in BufReader::new(results).lines().map_while(Result::ok) {
        let Ok(result) = json::parse(line.as_bytes()) else { continue };
        let Some(release) = result.get("release").as_str() else { continue };
        let entry = if result.get("path").as_str().is_some() {
            Entry::Ready(Instant::now())
        } else if result.get("deleted").as_bool() == Some(true) {
            Entry::Deleted
        } else {
            Entry::Failed
        };
        entries.lock().unwrap().insert(release.to_owned(), entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HELPER: &str = r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    if request["name"] == "crash":
        sys.exit(1)
    result = {"release": request["release"]}
    result.update({"guide": {"path": "/w"}, "gone": {"deleted": True}}.get(request["name"], {}))
    print(json.dumps(result), flush=True)
"#;

    fn settled(fetcher: &mut Fetcher, name: &str) -> Weights {
        let id = AdapterRef { tenant: "acme".into(), name: name.into(), version: 1, release: format!("{name}-r1") };
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            match fetcher.weights(&id) {
                Weights::Pending if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
                state => return state,
            }
        }
    }

    #[test]
    fn results_are_filed_and_a_lost_helper_is_replaced() {
        let script = std::env::temp_dir().join(format!("juniper-helper-{}.py", std::process::id()));
        std::fs::write(&script, HELPER).unwrap();
        let mut fetcher = Fetcher::new(&script.to_string_lossy());
        assert_eq!(settled(&mut fetcher, "guide"), Weights::Ready);
        assert_eq!(settled(&mut fetcher, "gone"), Weights::Deleted);
        assert_eq!(settled(&mut fetcher, "other"), Weights::Failed);
        let crash = AdapterRef { tenant: "acme".into(), name: "crash".into(), version: 1, release: "crash-r1".into() };
        assert_eq!(fetcher.weights(&crash), Weights::Pending);
        while matches!(fetcher.helper.as_mut().unwrap().process.try_wait(), Ok(None)) {
            thread::sleep(Duration::from_millis(5));
        }
        fetcher.forget("guide-r1");
        assert_eq!(settled(&mut fetcher, "guide"), Weights::Ready);
        std::fs::remove_file(&script).unwrap();
    }
}
