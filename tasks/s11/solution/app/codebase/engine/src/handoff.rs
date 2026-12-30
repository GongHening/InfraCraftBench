// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The records that hand the KV of a request to another engine (proto/fennel/handoff.proto).
//! The source owns exported blocks until the destination acknowledges its import.

use crate::ffi::{DevResult, Device};
use crate::json::{quote, Obj, Value};

#[derive(Clone, Debug, Default)]
pub struct SamplingParams {
    pub temperature: f32,
    pub top_p: f32,
    pub seed: i64,
    pub max_tokens: u32,
    pub stop: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct KvHandoff {
    pub request_id: String,
    pub export_handle: String,
    pub export_id: u64,
    pub prompt_tokens: u32,
    pub blocks: u32,
    pub block_tokens: u32,
    pub first_token: u32,
    // For a live decode, these blocks are immutable but the next token is
    // still being sampled at the source. The receiver must wait for the tail.
    pub precopy: bool,
    pub sampling: SamplingParams,
    pub source_node: String,
    pub source_epoch: u64,
    pub config_version: u64,
    pub prompt: Vec<u32>,
}

fn put_str(out: &mut Vec<String>, key: &str, v: &str) {
    if !v.is_empty() {
        out.push(format!("{}:{}", quote(key), quote(v)));
    }
}

/// Numbers are written even when they are zero: a reader must not guess the value of a missing one.
fn put_num<T: std::fmt::Display>(out: &mut Vec<String>, key: &str, v: T) {
    out.push(format!("{}:{}", quote(key), v));
}

impl SamplingParams {
    pub fn to_json(&self) -> String {
        let mut f = Vec::new();
        put_num(&mut f, "temperature", self.temperature);
        put_num(&mut f, "top_p", self.top_p);
        put_num(&mut f, "seed", self.seed);
        put_num(&mut f, "max_tokens", self.max_tokens);
        if !self.stop.is_empty() {
            let items: Vec<String> = self.stop.iter().map(|s| quote(s)).collect();
            f.push(format!("\"stop\":[{}]", items.join(",")));
        }
        format!("{{{}}}", f.join(","))
    }

    pub fn from_json(v: &Value) -> Option<SamplingParams> {
        Some(SamplingParams {
            temperature: v.get("temperature").as_f64()? as f32,
            top_p: v.get("top_p").as_f64()? as f32,
            seed: v.get("seed").as_i64()?,
            max_tokens: v.get("max_tokens").as_u64()? as u32,
            stop: v.get("stop").as_array().iter().filter_map(|s| s.as_str().map(|x| x.to_string())).collect(),
        })
    }
}

impl KvHandoff {
    pub fn to_json(&self) -> String {
        let mut f = Vec::new();
        put_str(&mut f, "request_id", &self.request_id);
        put_str(&mut f, "export_handle", &self.export_handle);
        put_num(&mut f, "export_id", self.export_id);
        put_num(&mut f, "prompt_tokens", self.prompt_tokens);
        put_num(&mut f, "blocks", self.blocks);
        put_num(&mut f, "block_tokens", self.block_tokens);
        put_num(&mut f, "first_token", self.first_token);
        if self.precopy {
            f.push("\"precopy\":true".into());
        }
        f.push(format!("\"sampling\":{}", self.sampling.to_json()));
        put_str(&mut f, "source_node", &self.source_node);
        put_num(&mut f, "source_epoch", self.source_epoch);
        put_num(&mut f, "config_version", self.config_version);
        if !self.prompt.is_empty() {
            let items: Vec<String> = self.prompt.iter().map(|t| t.to_string()).collect();
            f.push(format!("\"prompt\":[{}]", items.join(",")));
        }
        format!("{{{}}}", f.join(","))
    }

    pub fn from_json(v: &Value) -> Option<KvHandoff> {
        let handle = v.get("export_handle").as_str()?.to_string();
        Some(KvHandoff {
            request_id: v.get("request_id").as_str().unwrap_or("").to_string(),
            export_handle: handle,
            export_id: v.get("export_id").as_u64().unwrap_or(0),
            prompt_tokens: v.get("prompt_tokens").as_u64().unwrap_or(0) as u32,
            blocks: v.get("blocks").as_u64().unwrap_or(0) as u32,
            block_tokens: v.get("block_tokens").as_u64()? as u32,
            first_token: v.get("first_token").as_u64().unwrap_or(0) as u32,
            precopy: v.get("precopy").as_bool().unwrap_or(false),
            sampling: SamplingParams::from_json(v.get("sampling"))?,
            source_node: v.get("source_node").as_str().unwrap_or("").to_string(),
            source_epoch: v.get("source_epoch").as_u64().unwrap_or(0),
            config_version: v.get("config_version").as_u64().unwrap_or(0),
            prompt: v.get("prompt").as_array().iter().filter_map(|t| t.as_u64().map(|x| x as u32)).collect(),
        })
    }

    /// Number of valid KV positions after the first import. Only ordinary
    /// prefill handoffs may decode immediately at this position.
    pub fn resume_position(&self) -> usize {
        if self.precopy {
            self.blocks as usize * self.block_tokens as usize
        } else {
            self.prompt_tokens as usize
        }
    }

    pub fn matches_tokens(&self, known: &[u32]) -> bool {
        if !self.precopy {
            return known == [self.first_token];
        }
        if self.block_tokens == 0 || self.blocks == 0 || self.export_id == 0 ||
            known.first() != Some(&self.first_token) || known.len() >= self.sampling.max_tokens as usize {
            return false;
        }
        // The last sampled token is the *input* to the next decode step.
        let written = self.prompt_tokens as usize + known.len() - 1;
        written / self.block_tokens as usize == self.blocks as usize
    }
}

/// The final block range [first, first + blocks) of one pre-copy. "written"
/// excludes the last sampled token and may end inside a partial block.
pub struct Tail {
    pub handle: String,
    pub first: usize,
    pub blocks: usize,
    pub written: usize,
}

impl Tail {
    pub fn from_json(v: &Value) -> Option<Self> {
        Some(Self {
            handle: v.get("export_handle").as_str()?.to_string(),
            first: v.get("first").as_u64()? as usize,
            blocks: v.get("blocks").as_u64()? as usize,
            written: v.get("written").as_u64()? as usize,
        })
    }

    pub fn to_json(&self) -> String {
        Obj::new()
            .str("export_handle", &self.handle)
            .num("first", self.first)
            .num("blocks", self.blocks)
            .num("written", self.written)
            .finish()
    }

    pub fn matches(&self, prefix: &KvHandoff, previous: &[u32], known: &[u32]) -> bool {
        if !prefix.precopy || prefix.block_tokens == 0 || self.handle.is_empty() || self.blocks == 0 ||
            self.first != prefix.blocks as usize || !known.starts_with(previous) ||
            known.len() <= previous.len() || known.len() >= prefix.sampling.max_tokens as usize {
            return false;
        }
        let written = prefix.prompt_tokens as usize + known.len() - 1;
        self.written == written
            && self.first.checked_add(self.blocks) == Some(written.div_ceil(prefix.block_tokens as usize))
    }
}

/// The published handle names live blocks, which remain owned by the exporting request.
pub fn export_blocks(dev: &Device, seq: u64, table: &[u32]) -> DevResult<(String, u64)> {
    let (handle, export_id, _bytes) = dev.export_kv(seq, table)?;
    Ok((handle, export_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn immutable_prefix_and_partial_tail() {
        let prefix = KvHandoff {
            precopy: true, prompt_tokens: 63, first_token: 7, block_tokens: 32, blocks: 2, export_id: 4,
            sampling: SamplingParams { max_tokens: 128, ..Default::default() }, ..Default::default()
        };
        let before = [7, 8, 9];
        let after = [7, 8, 9, 10, 11];
        assert!(prefix.matches_tokens(&before));
        assert!(!prefix.matches_tokens(&[7]));
        assert_eq!(prefix.resume_position(), 64);
        let tail = Tail { handle: "kvx1.foo".into(), first: 2, blocks: 1, written: 67 };
        assert!(tail.matches(&prefix, &before, &after));
        assert!(!tail.matches(&prefix, &before, &[7, 8, 5, 10, 11]));
        assert!(!tail.matches(&prefix, &before, &before));
        let overlapping = Tail { first: 1, ..tail };
        assert!(!overlapping.matches(&prefix, &before, &after));
    }

    #[test]
    fn omits_defaults() {
        let h = KvHandoff {
            request_id: "r1".into(), export_handle: "kvx1.abc".into(), blocks: 3, block_tokens: 16, prompt_tokens: 48,
            ..Default::default()
        };
        let json = h.to_json();
        assert!(json.contains("\"blocks\":3"));
        assert!(!json.contains("source_node") && !json.contains("precopy") && !json.contains("prompt\":"));
        assert!(json.contains("\"first_token\":0") && json.contains("\"temperature\":0"));
        let back = KvHandoff::from_json(&crate::json::parse(json.as_bytes()).unwrap()).unwrap();
        assert_eq!(back.resume_position(), 48);
    }

    #[test]
    fn exact_roundtrip() {
        let h = KvHandoff {
            request_id: "r1".into(), export_handle: "kvx1.abc".into(), blocks: 3, block_tokens: 32, prompt_tokens: 81,
            export_id: u64::MAX, sampling: SamplingParams { seed: i64::MIN, top_p: 1.0, ..Default::default() },
            ..Default::default()
        };
        let back = KvHandoff::from_json(&crate::json::parse(h.to_json().as_bytes()).unwrap()).unwrap();
        assert_eq!(back.resume_position(), 81);
        assert_eq!(back.export_id, u64::MAX);
        assert_eq!(back.sampling.seed, i64::MIN);
        assert_eq!(back.sampling.temperature, 0.0);
    }
}
