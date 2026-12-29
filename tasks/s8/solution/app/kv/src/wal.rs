// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Write-ahead log and hard state.
//!
//! `wal.log` record: u32 body length | u32 FNV-1a(body) | body, where body is
//! `term u64 | index u64 | data`. A torn or corrupt tail is truncated at open.
//! `hardstate` holds "<term> <voted-for or ->".

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy, Debug)]
pub struct HardState {
    pub term: u64,
    pub voted_for: Option<u32>,
}

pub struct Wal {
    dir: PathBuf,
    file: File,
    pub bytes: u64,
}

fn fnv1a(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= *b as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

fn encode(entry: &LogEntry) -> Vec<u8> {
    let mut body = Vec::with_capacity(16 + entry.data.len());
    body.extend_from_slice(&entry.term.to_be_bytes());
    body.extend_from_slice(&entry.index.to_be_bytes());
    body.extend_from_slice(&entry.data);
    let mut out = Vec::with_capacity(body.len() + 8);
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(&fnv1a(&body).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn read_hard_state(dir: &Path) -> io::Result<HardState> {
    let text = match fs::read_to_string(dir.join("hardstate")) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(HardState { term: 0, voted_for: None }),
        Err(e) => return Err(e),
    };
    let mut parts = text.split_whitespace();
    let term = parts.next().and_then(|t| t.parse::<u64>().ok()).unwrap_or(0);
    let voted_for = parts.next().and_then(|v| v.parse::<u32>().ok());
    Ok(HardState { term, voted_for })
}

impl Wal {
    pub fn open(dir: &Path) -> io::Result<(Wal, Vec<LogEntry>, HardState)> {
        fs::create_dir_all(dir)?;
        let path = dir.join("wal.log");
        let mut entries: Vec<LogEntry> = Vec::new();
        let mut valid: usize = 0;
        if path.exists() {
            let mut data = Vec::new();
            File::open(&path)?.read_to_end(&mut data)?;
            let mut pos = 0usize;
            while pos + 8 <= data.len() {
                let len = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
                let sum = u32::from_be_bytes([data[pos + 4], data[pos + 5], data[pos + 6], data[pos + 7]]);
                if len < 16 || pos + 8 + len > data.len() {
                    break;
                }
                let body = &data[pos + 8..pos + 8 + len];
                if fnv1a(body) != sum {
                    break;
                }
                let mut term = [0u8; 8];
                term.copy_from_slice(&body[0..8]);
                let mut index = [0u8; 8];
                index.copy_from_slice(&body[8..16]);
                let entry = LogEntry {
                    term: u64::from_be_bytes(term),
                    index: u64::from_be_bytes(index),
                    data: body[16..].to_vec(),
                };
                if entry.index != entries.len() as u64 + 1 {
                    break;
                }
                entries.push(entry);
                pos += 8 + len;
                valid = pos;
            }
            if valid < data.len() {
                eprintln!("latkv: truncating {} bytes of torn wal tail", data.len() - valid);
            }
        }
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        file.set_len(valid as u64)?;
        sync_dir(dir)?;
        let hard = read_hard_state(dir)?;
        Ok((Wal { dir: dir.to_path_buf(), file, bytes: valid as u64 }, entries, hard))
    }

    pub fn append(&mut self, entries: &[LogEntry], sync: bool) -> io::Result<()> {
        let mut buf = Vec::new();
        for entry in entries {
            buf.extend_from_slice(&encode(entry));
        }
        self.file.write_all(&buf)?;
        self.bytes += buf.len() as u64;
        if sync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    pub fn sync_handle(&self) -> io::Result<File> {
        self.file.try_clone()
    }

    pub fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    /// Replace the whole log, used when a follower drops a conflicting suffix.
    pub fn rewrite(&mut self, entries: &[LogEntry]) -> io::Result<()> {
        let tmp = self.dir.join("wal.log.tmp");
        let mut total = 0u64;
        {
            let mut f = File::create(&tmp)?;
            for entry in entries {
                let record = encode(entry);
                total += record.len() as u64;
                f.write_all(&record)?;
            }
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join("wal.log"))?;
        sync_dir(&self.dir)?;
        self.file = OpenOptions::new().append(true).open(self.dir.join("wal.log"))?;
        self.bytes = total;
        Ok(())
    }

    pub fn save_hard_state(&mut self, hard: &HardState) -> io::Result<()> {
        let tmp = self.dir.join("hardstate.tmp");
        let voted = match hard.voted_for {
            Some(v) => v.to_string(),
            None => "-".to_string(),
        };
        {
            let mut f = File::create(&tmp)?;
            writeln!(f, "{} {}", hard.term, voted)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, self.dir.join("hardstate"))?;
        sync_dir(&self.dir)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("latkv-wal-{}-{}", name, std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn reopen_recovers_entries_and_drops_torn_tail() {
        let dir = scratch("torn");
        {
            let (mut wal, entries, _) = Wal::open(&dir).unwrap();
            assert!(entries.is_empty());
            let e1 = LogEntry { term: 1, index: 1, data: b"one".to_vec() };
            let e2 = LogEntry { term: 1, index: 2, data: b"two".to_vec() };
            wal.append(&[e1, e2], true).unwrap();
        }
        {
            let mut f = OpenOptions::new().append(true).open(dir.join("wal.log")).unwrap();
            f.write_all(&[0, 0, 0, 40, 1, 2]).unwrap();
        }
        let (_, entries, hard) = Wal::open(&dir).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].data, b"two".to_vec());
        assert_eq!(hard.term, 0);
        let _ = fs::remove_dir_all(&dir);
    }
}
