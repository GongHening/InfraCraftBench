// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! What the administrator decides and every engine enforces: the published prompts and the quota of each tenant.
//!
//! The engine asks the control service for the whole policy again and again. A change needs no message of its own,
//! and a lost answer needs no repair. Without an answer the last policy stays in force.

use crate::json::{self, Value};
use crate::sched::Command;
use std::collections::HashMap;
use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::mpsc::Sender;
use std::thread;
use std::time::Duration;

const POLL_INTERVAL: Duration = Duration::from_millis(350);
const TIMEOUT: Duration = Duration::from_secs(2);
const MAX_ANSWER: u64 = 4 << 20;

/// ID and version of a published prompt.
pub type PromptKey = (String, u64);

#[derive(Clone, Debug, PartialEq)]
pub struct Prompt {
    pub key: PromptKey,
    pub text: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Policy {
    pub prompts: Vec<Prompt>,
    pub quotas: HashMap<u64, usize>,
}

impl Policy {
    /// An unknown tenant has no quota.
    pub fn quota(&self, tenant: u64) -> usize {
        self.quotas.get(&tenant).copied().unwrap_or(0)
    }

    pub fn publishes(&self, key: &PromptKey) -> bool {
        self.prompts.iter().any(|prompt| prompt.key == *key)
    }
}

/// Block quotas by decimal tenant ID.
pub fn parse_quotas(value: &Value) -> Option<HashMap<u64, usize>> {
    let Value::Obj(quotas) = value else { return None };
    quotas.iter()
        .map(|(tenant, blocks)| Some((tenant.parse::<u64>().ok()?, blocks.text().parse::<usize>().ok()?)))
        .collect()
}

fn parse_prompt(row: &Value) -> Option<Prompt> {
    let id = row.get("prompt_id").text();
    // The ID becomes a part of a device tag.
    let valid = (1..=40).contains(&id.len())
        && id.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-');
    if !valid {
        return None;
    }
    let version = row.get("version").text().parse::<u64>().ok()?;
    Some(Prompt { key: (id.to_string(), version), text: row.get("text").text().to_string() })
}

fn parse(body: &[u8]) -> Option<Policy> {
    let value = json::parse(body).ok()?;
    let Value::Arr(prompts) = value.get("prompts") else { return None };
    Some(Policy {
        prompts: prompts.iter().map(parse_prompt).collect::<Option<_>>()?,
        quotas: parse_quotas(value.get("quotas"))?,
    })
}

fn fetch(authority: &str, token: &str) -> Result<Policy, Box<dyn Error>> {
    let address = authority.to_socket_addrs()?.next().ok_or("the host has no address")?;
    let mut connection = TcpStream::connect_timeout(&address, TIMEOUT)?;
    connection.set_read_timeout(Some(TIMEOUT))?;
    connection.set_write_timeout(Some(TIMEOUT))?;
    let request = format!(
        "GET /internal/v1/engine-policy HTTP/1.1\r\nHost: {authority}\r\nX-LF-Internal-Token: {token}\r\nConnection: close\r\n\r\n"
    );
    connection.write_all(request.as_bytes())?;
    let mut answer = Vec::new();
    connection.take(MAX_ANSWER).read_to_end(&mut answer)?;
    if !answer.starts_with(b"HTTP/1.1 200 ") {
        return Err("the answer is not 200".into());
    }
    let head = answer.windows(4).position(|bytes| bytes == b"\r\n\r\n").ok_or("the answer has no body")?;
    // An answer that was cut off is not valid JSON.
    parse(&answer[head + 4..]).ok_or_else(|| "the answer is not a policy".into())
}

/// Hand every answer of the control service to the scheduler, for as long as this process lives.
pub fn watch(url: &str, token: &str, scheduler: Sender<Command>) {
    let authority = url.strip_prefix("http://").unwrap_or(url).trim_end_matches('/').to_string();
    let token = token.to_string();
    thread::spawn(move || {
        let mut answered = true;
        loop {
            match fetch(&authority, &token) {
                Ok(policy) => {
                    answered = true;
                    if scheduler.send(Command::Apply(policy)).is_err() {
                        return;
                    }
                }
                Err(error) => {
                    if answered {
                        eprintln!("lf-engine: no policy from {authority}, the last one stays in force: {error}");
                    }
                    answered = false;
                }
            }
            thread::sleep(POLL_INTERVAL);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_prompts_and_exact_tenant_ids() {
        let policy = parse(
            br#"{"prompts": [{"prompt_id": "guide", "version": 3, "text": "Hello."}],
                 "quotas": {"9007199254740993": 8, "9223372036854775807": 0}}"#,
        ).unwrap();
        assert_eq!(policy.prompts, vec![Prompt { key: ("guide".to_string(), 3), text: "Hello.".to_string() }]);
        assert!(policy.publishes(&("guide".to_string(), 3)));
        assert!(!policy.publishes(&("guide".to_string(), 2)));
        assert_eq!(policy.quota(9007199254740993), 8);
        assert_eq!(policy.quota(9007199254740992), 0);
    }

    #[test]
    fn refuses_a_policy_with_an_unreadable_part() {
        for body in [
            &br#"{"prompts": [], "quotas": {"1": 8}"#[..],
            br#"{"prompts": []}"#,
            br#"{"quotas": {}}"#,
            br#"{"prompts": [], "quotas": {"1": -8}}"#,
            br#"{"prompts": [], "quotas": {"acme": 8}}"#,
            br#"{"prompts": [{"prompt_id": "a:b", "version": 1, "text": "x"}], "quotas": {}}"#,
            br#"{"prompts": [{"prompt_id": "a", "text": "x"}], "quotas": {}}"#,
        ] {
            assert_eq!(parse(body), None, "{}", String::from_utf8_lossy(body));
        }
    }
}
