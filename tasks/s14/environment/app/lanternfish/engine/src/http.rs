// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Minimal HTTP/1.1 for the private engine port.
//!
//! Requests carry `Content-Length` bodies. Every response closes the connection; `/v1/generate`
//! answers with `application/x-ndjson`, one event per line, until `done` or `error`:
//!
//! ```text
//! {"kind":"start","prompt_tokens":512,"cached_blocks":31,"cache_owner":77,"block_tokens":16}
//! {"kind":"token","index":0,"token_id":4711,"text":"Hello"}
//! {"kind":"done","prompt_tokens":512,"completion_tokens":16,"finish_reason":"length",
//!  "cache":{"hit_blocks":31,"owner_tenant":77}}
//! ```
//!
//! The request body is the gateway's JSON: `messages`, `max_tokens`, `temperature`, `top_p`,
//! `seed` (decimal string) and `lf` (`tenant_id`, `request_id`, `prompt_ref`, `prompt_version`).

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;

pub const MAX_BODY: usize = 4 * 1024 * 1024;

pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

pub fn read_request(reader: &mut BufReader<TcpStream>) -> io::Result<Option<HttpRequest>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut parts = line.trim_end().splitn(3, ' ');
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("").to_string();
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_string(), query.to_string()),
        None => (target.clone(), String::new()),
    };
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut length = 0usize;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "truncated headers"));
        }
        let trimmed = header.trim_end();
        if trimmed.is_empty() {
            break;
        }
        if let Some((key, value)) = trimmed.split_once(':') {
            let key = key.trim().to_ascii_lowercase();
            let value = value.trim().to_string();
            if key == "content-length" {
                length = value.parse().map_err(|_| invalid("bad Content-Length"))?;
            }
            if key == "transfer-encoding" {
                return Err(invalid("chunked request bodies are not supported"));
            }
            headers.push((key, value));
        }
        if headers.len() > 128 {
            return Err(invalid("too many headers"));
        }
    }
    if length > MAX_BODY {
        return Err(invalid("request body too large"));
    }
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body)?;
    Ok(Some(HttpRequest { method, path, query, headers, body }))
}

pub fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Payload Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

pub fn respond(stream: &mut TcpStream, status: u16, content_type: &str, body: &[u8]) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        status,
        reason(status),
        content_type,
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()
}

/// Starts a close-delimited streaming response.
pub fn start_stream(stream: &mut TcpStream, content_type: &str) -> io::Result<()> {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {}\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n",
        content_type
    );
    stream.write_all(head.as_bytes())?;
    stream.flush()
}

pub fn query_param(query: &str, name: &str) -> Option<String> {
    for pair in query.split('&') {
        if let Some((key, value)) = pair.split_once('=') {
            if key == name {
                return Some(value.to_string());
            }
        }
    }
    None
}
