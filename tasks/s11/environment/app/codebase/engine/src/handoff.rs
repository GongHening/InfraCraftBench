// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Prefill/decode handoff record from the 2.3 disaggregation pilot.
//!
//! The pilot added a prefill-only path (`POST /v1/engine/prefill`, enabled with
//! FENNEL_PD_PILOT=1) that exports the KV of a prompt after its prefill and returns a handoff
//! record for a decode engine. The decode side ("adopt") was never merged. The record follows
//! proto/fennel/handoff.proto; fields at their default value are omitted, as in proto3 JSON.

use crate::ffi::{DevResult, Device};
use crate::json::{quote, Value};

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

fn put_num<T: PartialEq + Default + std::fmt::Display>(out: &mut Vec<String>, key: &str, v: T) {
    if v != T::default() {
        out.push(format!("{}:{}", quote(key), v));
    }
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

    pub fn from_json(v: &Value) -> SamplingParams {
        SamplingParams {
            temperature: v.get("temperature").as_f64().unwrap_or(1.0) as f32,
            top_p: v.get("top_p").as_f64().unwrap_or(1.0) as f32,
            seed: v.get("seed").as_i64().unwrap_or(0),
            max_tokens: v.get("max_tokens").as_u64().unwrap_or(256) as u32,
            stop: v.get("stop").as_array().iter().filter_map(|s| s.as_str().map(|x| x.to_string())).collect(),
        }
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
        let sampling = self.sampling.to_json();
        if sampling != "{}" {
            f.push(format!("\"sampling\":{}", sampling));
        }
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
            block_tokens: v.get("block_tokens").as_u64().unwrap_or(16) as u32,
            first_token: v.get("first_token").as_u64().unwrap_or(0) as u32,
            sampling: SamplingParams::from_json(v.get("sampling")),
            source_node: v.get("source_node").as_str().unwrap_or("").to_string(),
            source_epoch: v.get("source_epoch").as_u64().unwrap_or(0),
            config_version: v.get("config_version").as_u64().unwrap_or(0),
            prompt: v.get("prompt").as_array().iter().filter_map(|t| t.as_u64().map(|x| x as u32)).collect(),
        })
    }

    /// Position at which the decode side continues: the exported blocks hold the prompt.
    pub fn resume_position(&self) -> usize {
        self.blocks as usize * self.block_tokens as usize
    }
}

/// Exports the blocks of a sequence whose prefill has completed. Exports are a snapshot of the
/// blocks, so the caller releases the sequence and its blocks right after this returns.
pub fn export_prefill(dev: &Device, seq: u64, table: &[u32]) -> DevResult<(String, u64)> {
    let (handle, export_id, _bytes) = dev.export_kv(seq, table)?;
    Ok((handle, export_id))
}

/// Pilot reaper policy: an export that nobody imported within this time is released.
pub const EXPORT_TTL_MS: u64 = 5000;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omits_defaults() {
        let h = KvHandoff { request_id: "r1".into(), export_handle: "kvx1.abc".into(), blocks: 3, block_tokens: 16, ..Default::default() };
        let json = h.to_json();
        assert!(json.contains("\"blocks\":3"));
        assert!(!json.contains("first_token"));
        let back = KvHandoff::from_json(&crate::json::parse(json.as_bytes()).unwrap()).unwrap();
        assert_eq!(back.resume_position(), 48);
    }
}
