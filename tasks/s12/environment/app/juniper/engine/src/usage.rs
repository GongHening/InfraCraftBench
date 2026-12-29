// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Usage of this engine process: finished requests per public adapter name.

use crate::json::{self, Value};
use std::collections::BTreeMap;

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
