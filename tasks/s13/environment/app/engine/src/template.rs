// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Chat format of the v2 model family. The router renders the original format and sends token
//! ids; requests for newer releases arrive as messages and are rendered here, next to the model.

use crate::ffi::Tokenizer;
use crate::json::Value;

pub const BOS: u32 = 1;
pub const EOS: u32 = 2;
pub const SYSTEM: u32 = 4;
pub const USER: u32 = 5;
pub const ASSISTANT: u32 = 6;
pub const END: u32 = 7;

/// The default system message the v2 model was tuned with.
pub const V2_SYSTEM: &str = "You are Halyard, a concise assistant.";

pub struct Message {
    pub role: String,
    pub content: String,
}

pub fn messages_from(value: &Value) -> Result<Vec<Message>, String> {
    let mut out = Vec::new();
    for item in value.as_array() {
        let role = item.get("role").as_str().ok_or("message role must be a string")?;
        let content = item.get("content").as_str().ok_or("message content must be a string")?;
        out.push(Message { role: role.to_string(), content: content.to_string() });
    }
    if out.is_empty() {
        return Err("no messages".into());
    }
    Ok(out)
}

fn role_token(role: &str) -> Result<u32, String> {
    match role {
        "system" => Ok(SYSTEM),
        "user" => Ok(USER),
        "assistant" => Ok(ASSISTANT),
        other => Err(format!("unsupported role {other:?}")),
    }
}

/// Trailing whitespace is not part of a turn for the v2 model.
fn clean(content: &str) -> &str {
    content.trim_end()
}

/// Renders the v2 chat format: BOS, a default system turn when the conversation has none, every
/// turn as ROLE content END (assistant turns followed by EOS), then ASSISTANT.
pub fn render_v2(tok: &Tokenizer, messages: &[Message]) -> Result<Vec<u32>, String> {
    let mut out = vec![BOS];
    if messages.first().map(|m| m.role.as_str()) != Some("system") {
        out.push(SYSTEM);
        out.extend(tok.encode(V2_SYSTEM.as_bytes()));
        out.push(END);
    }
    for m in messages {
        out.push(role_token(&m.role)?);
        out.extend(tok.encode(clean(&m.content).as_bytes()));
        out.push(END);
        if m.role == "assistant" {
            out.push(EOS);
        }
    }
    out.push(ASSISTANT);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_removes_trailing_space() {
        assert_eq!(clean("hello  \n"), "hello");
        assert_eq!(clean("  keep leading"), "  keep leading");
    }

    #[test]
    fn roles() {
        assert_eq!(role_token("user"), Ok(USER));
        assert!(role_token("tool").is_err());
    }
}
