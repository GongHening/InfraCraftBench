// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Dependency-free JSON for the private engine transport.
//!
//! Numbers keep their source spelling, so 64-bit seeds survive parsing; callers convert them
//! with the accessor that fits the field.

use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<Value>),
    Obj(BTreeMap<String, Value>),
}

static NULL: Value = Value::Null;

impl Value {
    pub fn get(&self, key: &str) -> &Value {
        match self {
            Value::Obj(map) => map.get(key).unwrap_or(&NULL),
            _ => &NULL,
        }
    }

    /// The string, or the source spelling of a number; empty for anything else.
    pub fn text(&self) -> &str {
        match self {
            Value::Str(s) | Value::Num(s) => s,
            _ => "",
        }
    }

    /// The numeric value as binary64, or `default` when absent or not a number.
    pub fn number(&self, default: f64) -> f64 {
        match self {
            Value::Num(s) => s.parse().unwrap_or(default),
            _ => default,
        }
    }

    pub fn as_bool(&self, default: bool) -> bool {
        match self {
            Value::Bool(b) => *b,
            _ => default,
        }
    }

    pub fn array(&self) -> &[Value] {
        match self {
            Value::Arr(items) => items,
            _ => &[],
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

pub fn quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

struct Parser<'a> {
    bytes: &'a [u8],
    at: usize,
    depth: usize,
}

impl<'a> Parser<'a> {
    fn white(&mut self) {
        while self.at < self.bytes.len() && matches!(self.bytes[self.at], b' ' | b'\t' | b'\n' | b'\r') {
            self.at += 1;
        }
    }

    fn byte(&mut self) -> Result<u8, String> {
        let c = *self.bytes.get(self.at).ok_or_else(|| "unexpected end of input".to_string())?;
        self.at += 1;
        Ok(c)
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let mut n = 0u32;
        for _ in 0..4 {
            let digit = (self.byte()? as char).to_digit(16).ok_or_else(|| "bad \\u escape".to_string())?;
            n = n * 16 + digit;
        }
        Ok(n)
    }

    fn string(&mut self) -> Result<String, String> {
        if self.byte()? != b'"' {
            return Err("expected a string".to_string());
        }
        let mut out: Vec<u8> = Vec::new();
        loop {
            let c = self.byte()?;
            match c {
                b'"' => return String::from_utf8(out).map_err(|_| "invalid UTF-8".to_string()),
                b'\\' => {
                    let escape = self.byte()?;
                    match escape {
                        b'"' => out.push(b'"'),
                        b'\\' => out.push(b'\\'),
                        b'/' => out.push(b'/'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'u' => {
                            let mut code = self.hex4()?;
                            if (0xd800..=0xdbff).contains(&code) {
                                if self.byte()? != b'\\' || self.byte()? != b'u' {
                                    return Err("unpaired surrogate".to_string());
                                }
                                let low = self.hex4()?;
                                if !(0xdc00..=0xdfff).contains(&low) {
                                    return Err("unpaired surrogate".to_string());
                                }
                                code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                            } else if (0xdc00..=0xdfff).contains(&code) {
                                return Err("unpaired surrogate".to_string());
                            }
                            let ch = char::from_u32(code).ok_or_else(|| "invalid code point".to_string())?;
                            let mut buf = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                        }
                        _ => return Err("bad escape".to_string()),
                    }
                }
                0..=0x1f => return Err("control character in string".to_string()),
                _ => out.push(c),
            }
        }
    }

    fn literal(&mut self, word: &[u8]) -> Result<(), String> {
        for expected in word {
            if self.byte()? != *expected {
                return Err("bad literal".to_string());
            }
        }
        Ok(())
    }

    fn number(&mut self) -> Result<String, String> {
        let start = self.at;
        while self.at < self.bytes.len() && b"-+0123456789.eE".contains(&self.bytes[self.at]) {
            self.at += 1;
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).map_err(|_| "bad number".to_string())?;
        if text.is_empty() || text.parse::<f64>().is_err() {
            return Err("bad number".to_string());
        }
        Ok(text.to_string())
    }

    fn value(&mut self) -> Result<Value, String> {
        self.white();
        self.depth += 1;
        if self.depth > 64 {
            return Err("nesting too deep".to_string());
        }
        let first = *self.bytes.get(self.at).ok_or_else(|| "unexpected end of input".to_string())?;
        let result = match first {
            b'"' => Value::Str(self.string()?),
            b'{' => {
                self.at += 1;
                let mut map = BTreeMap::new();
                self.white();
                if self.bytes.get(self.at) == Some(&b'}') {
                    self.at += 1;
                } else {
                    loop {
                        self.white();
                        let key = self.string()?;
                        self.white();
                        if self.byte()? != b':' {
                            return Err("expected ':'".to_string());
                        }
                        let item = self.value()?;
                        if map.insert(key, item).is_some() {
                            return Err("duplicate key".to_string());
                        }
                        self.white();
                        match self.byte()? {
                            b'}' => break,
                            b',' => continue,
                            _ => return Err("expected ',' or '}'".to_string()),
                        }
                    }
                }
                Value::Obj(map)
            }
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                self.white();
                if self.bytes.get(self.at) == Some(&b']') {
                    self.at += 1;
                } else {
                    loop {
                        items.push(self.value()?);
                        self.white();
                        match self.byte()? {
                            b']' => break,
                            b',' => continue,
                            _ => return Err("expected ',' or ']'".to_string()),
                        }
                    }
                }
                Value::Arr(items)
            }
            b't' => {
                self.literal(b"true")?;
                Value::Bool(true)
            }
            b'f' => {
                self.literal(b"false")?;
                Value::Bool(false)
            }
            b'n' => {
                self.literal(b"null")?;
                Value::Null
            }
            _ => Value::Num(self.number()?),
        };
        self.depth -= 1;
        Ok(result)
    }
}

pub fn parse(bytes: &[u8]) -> Result<Value, String> {
    let mut parser = Parser { bytes, at: 0, depth: 0 };
    let value = parser.value()?;
    parser.white();
    if parser.at != bytes.len() {
        return Err("trailing data".to_string());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_number_spelling() {
        let v = parse(br#"{"seed":-9223372036854775808}"#).unwrap();
        assert_eq!(v.get("seed").text(), "-9223372036854775808");
    }

    #[test]
    fn decodes_surrogate_pairs() {
        assert_eq!(parse(r#""🚀""#.as_bytes()).unwrap().text(), "\u{1f680}");
    }

    #[test]
    fn rejects_duplicates_and_trailing_data() {
        assert!(parse(br#"{"a":1,"a":2}"#).is_err());
        assert!(parse(br#"{"a":1} x"#).is_err());
    }

    #[test]
    fn numeric_defaults() {
        let v = parse(br#"{"max_tokens":16,"temperature":0.7}"#).unwrap();
        assert_eq!(v.get("max_tokens").number(64.0), 16.0);
        assert_eq!(v.get("top_p").number(1.0), 1.0);
        assert!(v.get("missing").is_null());
    }

    #[test]
    fn quotes_control_characters() {
        assert_eq!(quote("a\"b\n\u{1}"), "\"a\\\"b\\n\\u0001\"");
    }
}
