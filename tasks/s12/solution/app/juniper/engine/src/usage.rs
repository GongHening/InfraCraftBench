// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! What this engine has accounted: finished requests per adapter name since the process started, and the durable
//! journal of the tokens that the device sampled for each billed request.

use crate::json::{self, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::path::Path;

#[derive(Clone, Copy, Debug, Default)]
pub struct Row {
    pub requests: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}

#[derive(Default)]
pub struct Usage {
    rows: BTreeMap<String, Row>,
}

impl Usage {
    pub fn record(&mut self, adapter: Option<&str>, prompt_tokens: u64, completion_tokens: u64) {
        let row = self.rows.entry(adapter.unwrap_or("-").to_string()).or_default();
        row.requests += 1;
        row.prompt_tokens += prompt_tokens;
        row.completion_tokens += completion_tokens;
    }

    pub fn totals(&self) -> Row {
        let mut total = Row::default();
        for row in self.rows.values() {
            total.requests += row.requests;
            total.prompt_tokens += row.prompt_tokens;
            total.completion_tokens += row.completion_tokens;
        }
        total
    }

    pub fn to_json(&self) -> String {
        let data: Vec<Value> = self
            .rows
            .iter()
            .map(|(name, row)| {
                json::obj(vec![
                    ("adapter", json::s(name)),
                    ("requests", json::n(row.requests)),
                    ("prompt_tokens", json::n(row.prompt_tokens)),
                    ("completion_tokens", json::n(row.completion_tokens)),
                ])
            })
            .collect();
        json::obj(vec![("object", json::s("engine.usage")), ("data", Value::Arr(data))]).to_json()
    }
}

/// Sampled tokens per (usage id, release). The journal has one line per Step and survives the process.
pub struct DeviceUsage {
    journal: File,
    counts: HashMap<(String, String), u64>,
}

impl DeviceUsage {
    pub fn open(state_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(state_dir)?;
        let path = state_dir.join("device-usage.jsonl");
        let journal = OpenOptions::new().create(true).read(true).append(true).open(path)?;
        let mut usage = Self { journal, counts: HashMap::new() };
        usage.replay()?;
        Ok(usage)
    }

    fn replay(&mut self) -> io::Result<()> {
        let mut reader = BufReader::new(self.journal.try_clone()?);
        let mut complete = 0;
        let mut line = Vec::new();
        while reader.read_until(b'\n', &mut line)? > 0 {
            if line.last() != Some(&b'\n') {
                // The process was killed while it wrote this line.
                return self.journal.set_len(complete);
            }
            complete += line.len() as u64;
            let rows = json::parse(&line).map_err(|why| io::Error::new(io::ErrorKind::InvalidData, why))?;
            for row in rows.as_array() {
                if let (Some(id), Some(release)) = (row.get("usage_id").as_str(), row.get("release").as_str()) {
                    self.count(id, release);
                }
            }
            line.clear();
        }
        Ok(())
    }

    fn count(&mut self, id: &str, release: &str) {
        *self.counts.entry((id.to_owned(), release.to_owned())).or_default() += 1;
    }

    /// Accounts one token for each (usage id, release) of a Step.
    pub fn record_step(&mut self, sampled: &[(&str, &str)]) -> io::Result<()> {
        if sampled.is_empty() {
            return Ok(());
        }
        let rows = sampled
            .iter()
            .map(|(id, release)| json::obj(vec![("usage_id", json::s(id)), ("release", json::s(release))]))
            .collect();
        self.journal.write_all((Value::Arr(rows).to_json() + "\n").as_bytes())?;
        for (id, release) in sampled {
            self.count(id, release);
        }
        Ok(())
    }

    pub fn to_json(&self) -> String {
        let rows = self
            .counts
            .iter()
            .map(|((id, release), tokens)| {
                json::obj(vec![("usage_id", json::s(id)), ("release", json::s(release)), ("tokens", json::n(tokens))])
            })
            .collect();
        Value::Arr(rows).to_json()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_journal_survives_a_kill_in_the_middle_of_a_line() {
        let dir = std::env::temp_dir().join(format!("juniper-usage-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let mut usage = DeviceUsage::open(&dir).unwrap();
        usage.record_step(&[("a", "guide-r1"), ("b", "guide-r1")]).unwrap();
        usage.journal.write_all(b"[{\"usage_id\":\"a\"").unwrap();
        let mut usage = DeviceUsage::open(&dir).unwrap();
        usage.record_step(&[("a", "guide-r1")]).unwrap();
        let usage = DeviceUsage::open(&dir).unwrap();
        let tokens = |id: &str| usage.counts.get(&(id.to_owned(), "guide-r1".to_owned())).copied();
        assert_eq!((tokens("a"), tokens("b")), (Some(2), Some(1)));
        fs::remove_dir_all(&dir).unwrap();
    }
}
