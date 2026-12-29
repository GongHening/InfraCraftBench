// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Dependency-free JSON for the private router/engine transport.
//!
//! Numbers keep their source text so that 64-bit seeds and counters never pass through f64.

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

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(text) => Some(text.as_str()),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(flag) => Some(*flag),
            _ => None,
        }
    }

    /// Integers given as JSON numbers or as decimal strings (seeds are forwarded verbatim).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Num(text) | Value::Str(text) => text.parse::<i64>().ok(),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::Num(text) | Value::Str(text) => text.parse::<u64>().ok(),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Num(text) => text.parse::<f64>().ok(),
            _ => None,
        }
    }

    pub fn as_array(&self) -> &[Value] {
        match self {
            Value::Arr(items) => items.as_slice(),
            _ => &[],
        }
    }

    pub fn to_json(&self) -> String {
        let mut out = String::new();
        self.write_to(&mut out);
        out
    }

    fn write_to(&self, out: &mut String) {
        match self {
            Value::Null => out.push_str("null"),
            Value::Bool(true) => out.push_str("true"),
            Value::Bool(false) => out.push_str("false"),
            Value::Num(text) => out.push_str(text),
            Value::Str(text) => out.push_str(&quote(text)),
            Value::Arr(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_to(out);
                }
                out.push(']');
            }
            Value::Obj(map) => {
                out.push('{');
                for (i, (key, item)) in map.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&quote(key));
                    out.push(':');
                    item.write_to(out);
                }
                out.push('}');
            }
        }
    }
}

pub fn obj(pairs: Vec<(&str, Value)>) -> Value {
    let mut map = BTreeMap::new();
    for (key, value) in pairs {
        map.insert(key.to_string(), value);
    }
    Value::Obj(map)
}

pub fn s(text: &str) -> Value {
    Value::Str(text.to_string())
}

pub fn n<T: std::fmt::Display>(value: T) -> Value {
    Value::Num(value.to_string())
}

pub fn quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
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
    fn skip_white(&mut self) {
        while self.at < self.bytes.len() && matches!(self.bytes[self.at], b' ' | b'\t' | b'\n' | b'\r') {
            self.at += 1;
        }
    }

    fn next_byte(&mut self) -> Result<u8, String> {
        let byte = *self.bytes.get(self.at).ok_or_else(|| "unexpected end of JSON".to_string())?;
        self.at += 1;
        Ok(byte)
    }

    fn literal(&mut self, text: &[u8]) -> Result<(), String> {
        for expected in text {
            if self.next_byte()? != *expected {
                return Err("invalid literal".to_string());
            }
        }
        Ok(())
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let mut value = 0u32;
        for _ in 0..4 {
            let digit = (self.next_byte()? as char).to_digit(16).ok_or_else(|| "invalid \\u escape".to_string())?;
            value = value * 16 + digit;
        }
        Ok(value)
    }

    fn string(&mut self) -> Result<String, String> {
        if self.next_byte()? != b'"' {
            return Err("expected a string".to_string());
        }
        let mut out: Vec<u8> = Vec::new();
        loop {
            let byte = self.next_byte()?;
            match byte {
                b'"' => break,
                b'\\' => {
                    let escape = self.next_byte()?;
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
                            if (0xD800..0xDC00).contains(&code) {
                                if self.next_byte()? != b'\\' || self.next_byte()? != b'u' {
                                    return Err("unpaired surrogate".to_string());
                                }
                                let low = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&low) {
                                    return Err("unpaired surrogate".to_string());
                                }
                                code = 0x10000 + ((code - 0xD800) << 10) + (low - 0xDC00);
                            } else if (0xDC00..0xE000).contains(&code) {
                                return Err("unpaired surrogate".to_string());
                            }
                            let c = char::from_u32(code).ok_or_else(|| "invalid code point".to_string())?;
                            let mut buffer = [0u8; 4];
                            out.extend_from_slice(c.encode_utf8(&mut buffer).as_bytes());
                        }
                        _ => return Err("invalid escape".to_string()),
                    }
                }
                0..=0x1f => return Err("control character in string".to_string()),
                _ => out.push(byte),
            }
        }
        String::from_utf8(out).map_err(|_| "string is not UTF-8".to_string())
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while self.at < self.bytes.len() && self.bytes[self.at].is_ascii_digit() {
            self.at += 1;
        }
        self.at - start
    }

    fn number(&mut self) -> Result<Value, String> {
        let start = self.at;
        if self.bytes.get(self.at) == Some(&b'-') {
            self.at += 1;
        }
        let first = self.at;
        let count = self.digits();
        if count == 0 || (self.bytes[first] == b'0' && count > 1) {
            return Err("invalid number".to_string());
        }
        if self.bytes.get(self.at) == Some(&b'.') {
            self.at += 1;
            if self.digits() == 0 {
                return Err("invalid fraction".to_string());
            }
        }
        if matches!(self.bytes.get(self.at), Some(&b'e') | Some(&b'E')) {
            self.at += 1;
            if matches!(self.bytes.get(self.at), Some(&b'+') | Some(&b'-')) {
                self.at += 1;
            }
            if self.digits() == 0 {
                return Err("invalid exponent".to_string());
            }
        }
        let text = std::str::from_utf8(&self.bytes[start..self.at]).map_err(|_| "invalid number".to_string())?;
        Ok(Value::Num(text.to_string()))
    }

    fn value(&mut self) -> Result<Value, String> {
        self.skip_white();
        self.depth += 1;
        if self.depth > 64 {
            return Err("JSON nested too deeply".to_string());
        }
        let first = *self.bytes.get(self.at).ok_or_else(|| "unexpected end of JSON".to_string())?;
        let result = match first {
            b'"' => Value::Str(self.string()?),
            b'{' => {
                self.at += 1;
                let mut map = BTreeMap::new();
                self.skip_white();
                if self.bytes.get(self.at) == Some(&b'}') {
                    self.at += 1;
                } else {
                    loop {
                        self.skip_white();
                        let key = self.string()?;
                        self.skip_white();
                        if self.next_byte()? != b':' {
                            return Err("expected ':'".to_string());
                        }
                        let item = self.value()?;
                        if map.insert(key, item).is_some() {
                            return Err("duplicate key".to_string());
                        }
                        self.skip_white();
                        match self.next_byte()? {
                            b',' => continue,
                            b'}' => break,
                            _ => return Err("expected ',' or '}'".to_string()),
                        }
                    }
                }
                Value::Obj(map)
            }
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                self.skip_white();
                if self.bytes.get(self.at) == Some(&b']') {
                    self.at += 1;
                } else {
                    loop {
                        items.push(self.value()?);
                        self.skip_white();
                        match self.next_byte()? {
                            b',' => continue,
                            b']' => break,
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
            b'-' | b'0'..=b'9' => self.number()?,
            _ => return Err("unexpected character".to_string()),
        };
        self.depth -= 1;
        Ok(result)
    }
}

pub fn parse(bytes: &[u8]) -> Result<Value, String> {
    let mut parser = Parser { bytes, at: 0, depth: 0 };
    let value = parser.value()?;
    parser.skip_white();
    if parser.at != bytes.len() {
        return Err("trailing data after JSON".to_string());
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_int64_seed_text() {
        let value = parse(br#"{"seed":-9223372036854775808}"#).unwrap();
        assert_eq!(value.get("seed").as_i64(), Some(i64::MIN));
        assert_eq!(value.to_json(), r#"{"seed":-9223372036854775808}"#);
    }

    #[test]
    fn decodes_surrogate_pairs() {
        assert_eq!(parse(r#""🌲""#.as_bytes()).unwrap().as_str(), Some("\u{1F332}"));
    }

    #[test]
    fn rejects_duplicates_and_trailing_data() {
        assert!(parse(br#"{"a":1,"a":2}"#).is_err());
        assert!(parse(br#"{"a":1} x"#).is_err());
        assert!(parse(b"01").is_err());
    }

    #[test]
    fn quotes_control_characters() {
        assert_eq!(quote("a\u{1}b\""), "\"a\\u0001b\\\"\"");
    }
}
