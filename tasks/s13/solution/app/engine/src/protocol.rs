// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! POST /v1/generate, the private interface to the router: a JSON request and the NDJSON events that answer it.

use std::sync::mpsc::Sender;
use std::sync::Arc;

use crate::catalog::Release;
use crate::json::{self, quote, Value};
use crate::prefix_cache::{chain_hashes, Hash};

/// Limit for the prompt and the output together (releases.md Section 2).
const CONTEXT_TOKENS: usize = 8192;

/// A request that is valid for its release.
pub struct Job {
    pub tag: String,
    pub release: Arc<Release>,
    pub adapter: String, // empty for the base model
    pub prompt: Vec<u32>,
    pub hashes: Vec<Hash>, // of the full blocks of the prompt
    pub max_tokens: u32,
    pub temperature: f32,
    pub top_p: f32,
    pub seed: u64,
    pub stops: Vec<String>,
    pub events: Sender<Event>,
}

/// One line of the answer. Done or Error is the last one.
pub enum Event {
    Start { prompt_tokens: usize, cached_tokens: usize },
    Token { index: u32, id: u32, text: String },
    Done { finish_reason: &'static str, prompt_tokens: usize, completion_tokens: u32 },
    /// definite: no device has worked for the request, so another replica may execute it.
    Error { status: u16, code: &'static str, definite: bool },
}

impl Event {
    pub fn refusal(status: u16, code: &'static str) -> Event {
        Event::Error { status, code, definite: true }
    }

    pub fn is_last(&self) -> bool {
        matches!(self, Event::Done { .. } | Event::Error { .. })
    }

    pub fn line(&self) -> String {
        let mut line = match self {
            Event::Start { prompt_tokens, cached_tokens } => {
                format!(r#"{{"kind":"start","prompt_tokens":{prompt_tokens},"cached_tokens":{cached_tokens}}}"#)
            }
            Event::Token { index, id, text } => {
                format!(r#"{{"kind":"token","index":{index},"token_id":{id},"text":{}}}"#, quote(text))
            }
            Event::Done { finish_reason, prompt_tokens, completion_tokens } => format!(
                r#"{{"kind":"done","finish_reason":{},"prompt_tokens":{},"completion_tokens":{}}}"#,
                quote(finish_reason), prompt_tokens, completion_tokens
            ),
            Event::Error { status, code, definite } => {
                format!(r#"{{"kind":"error","status":{status},"code":{},"definite":{definite}}}"#, quote(code))
            }
        };
        line.push('\n');
        line
    }
}

impl Job {
    /// Checks a request body. An error is the event that answers it.
    pub fn parse(body: &[u8], releases: &[Arc<Release>], events: Sender<Event>) -> Result<Job, Event> {
        let body = json::parse(body).map_err(|_| Event::refusal(400, "invalid_request"))?;
        let id = text(&body, "release");
        let Some(release) = releases.iter().find(|release| release.id == id) else {
            return Err(Event::refusal(409, "release_unavailable"));
        };
        let (template, tokenizer) = (text(&body, "template"), text(&body, "tokenizer"));
        let (tag, adapter, scope) = (text(&body, "request_id"), text(&body, "adapter"), text(&body, "scope"));
        let tokens: Option<Vec<u32>> = body.get("prompt_token_ids").as_array().iter().map(number).collect();
        let prompt = tokens.unwrap_or_default();
        let max_tokens = number(body.get("max_tokens")).unwrap_or(0);
        let valid = valid_tag(tag)
            && !scope.is_empty()
            && template == release.template
            && tokenizer == release.tokenizer
            && !prompt.is_empty()
            && max_tokens > 0
            && prompt.len() + max_tokens as usize - 1 <= CONTEXT_TOKENS;
        if !valid {
            return Err(Event::refusal(400, "invalid_request"));
        }
        let domain = [id, if adapter.is_empty() { "-" } else { adapter }, template, tokenizer, scope];
        Ok(Job {
            tag: tag.to_string(),
            release: release.clone(),
            adapter: adapter.to_string(),
            hashes: chain_hashes(&prompt, domain),
            prompt,
            max_tokens,
            temperature: body.get("temperature").as_f64().unwrap_or(0.0) as f32,
            top_p: body.get("top_p").as_f64().unwrap_or(1.0) as f32,
            seed: body.get("seed").as_i64().unwrap_or(0) as u64,
            stops: body.get("stop").as_array().iter().filter_map(Value::as_str).map(str::to_string).collect(),
            events,
        })
    }
}

fn text<'a>(body: &'a Value, key: &str) -> &'a str {
    body.get(key).as_str().unwrap_or("")
}

fn number(value: &Value) -> Option<u32> {
    value.as_u64().and_then(|number| u32::try_from(number).ok())
}

/// The tag names the request on the device (simaccel.md Section 2).
fn valid_tag(tag: &str) -> bool {
    !tag.is_empty() && tag.len() <= 64 && tag.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:/@=+-".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    const VALID: &str = r#"{"request_id":"r-1","release":"sim-7b-v1","template":"hy-chat/1","tokenizer":"simtok-v0",
        "scope":"acme","prompt_token_ids":[1,5,88,121,7,6],"max_tokens":8,"seed":-1,"stop":["\n\n"]}"#;

    fn parse(body: &str) -> Result<Job, Event> {
        let release = Release {
            id: "sim-7b-v1".into(),
            model_id: "sim-7b".into(),
            version: "v1".into(),
            template: "hy-chat/1".into(),
            tokenizer: "simtok-v0".into(),
            adapters: Vec::new(),
        };
        Job::parse(body.as_bytes(), &[Arc::new(release)], mpsc::channel().0)
    }

    #[test]
    fn requests_are_checked() {
        let job = parse(VALID).ok().unwrap();
        assert_eq!((job.prompt.len(), job.hashes.len(), job.max_tokens, job.seed), (6, 0, 8, u64::MAX));
        assert_eq!(job.stops, ["\n\n"]);
        for (from, to, expected) in [
            ("sim-7b-v1", "sim-7b-v2", 409),
            ("hy-chat/1", "hy-chat/2", 400),
            ("acme", "", 400),
            ("r-1", "r 1", 400),
            ("[1,5,88,121,7,6]", "[]", 400),
            ("[1,5,88,121,7,6]", "[1,-5]", 400),
            (":8,", ":8188,", 400),
            (":8,", ":0,", 400),
            ("}", "", 400),
        ] {
            match parse(&VALID.replace(from, to)) {
                Err(Event::Error { status, definite: true, .. }) => assert_eq!(status, expected, "{to}"),
                _ => panic!("{to} is accepted"),
            }
        }
        assert!(parse(&VALID.replace(":8,", ":8187,")).is_ok());
    }

    #[test]
    fn events_are_json_lines() {
        let token = Event::Token { index: 3, id: 88, text: "a\n\"".into() };
        assert_eq!(token.line(), "{\"kind\":\"token\",\"index\":3,\"token_id\":88,\"text\":\"a\\n\\\"\"}\n");
        for event in [
            Event::Start { prompt_tokens: 6, cached_tokens: 0 },
            token,
            Event::Done { finish_reason: "stop", prompt_tokens: 6, completion_tokens: 4 },
            Event::refusal(409, "release_unavailable"),
        ] {
            let line = event.line();
            assert!(json::parse(line.as_bytes()).is_ok(), "{line}");
            assert_eq!(event.is_last(), line.contains("done") || line.contains("error"));
        }
    }
}
