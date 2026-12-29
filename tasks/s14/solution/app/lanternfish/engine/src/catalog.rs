use crate::json;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, Receiver, TrySendError};
use std::thread;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Published {
    pub id: String,
    pub version: u64,
    pub text: String,
    pub blocks: usize,
}

fn request(authority: &str, token: &str) -> Option<Vec<Published>> {
    let addr = (authority).to_socket_addrs().ok()?.next()?;
    let timeout = Duration::from_secs(2);
    let mut connection = TcpStream::connect_timeout(&addr, timeout).ok()?;
    connection.set_read_timeout(Some(timeout)).ok()?;
    connection.set_write_timeout(Some(timeout)).ok()?;
    write!(connection, "GET /internal/v1/prompts HTTP/1.1\r\nHost: {authority}\r\nX-LF-Internal-Token: {token}\r\nConnection: close\r\n\r\n").ok()?;
    let mut response = Vec::new();
    connection.take(1024 * 1024 + 1).read_to_end(&mut response).ok()?;
    if response.len() > 1024 * 1024 || !response.starts_with(b"HTTP/1.1 200 ") {
        return None;
    }
    let body = response.windows(4).position(|bytes| bytes == b"\r\n\r\n")? + 4;
    let value = json::parse(&response[body..]).ok()?;
    let entries = match value.get("data") {
        json::Value::Arr(entries) => entries,
        _ => return None,
    };
    entries.iter().map(|row| {
        let id = row.get("prompt_id").text();
        if id.is_empty() || id.len() > 40 || !id.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-') {
            return None;
        }
        let version = row.get("version").text().parse().ok()?;
        let text = row.get("text").text().to_string();
        let blocks = row.get("full_blocks").text().parse().ok()?;
        Some(Published { id: id.into(), version, text, blocks })
    }).collect()
}

pub fn watch(url: String, token: String) -> Receiver<Vec<Published>> {
    let (writer, reader) = mpsc::sync_channel(1);
    let Some(authority) = url.strip_prefix("http://").filter(|s| !s.is_empty() && !s.contains('/')).map(str::to_string)
    else { return reader; };
    if token.is_empty() || token.contains(['\n', '\r']) {
        return reader;
    }
    thread::spawn(move || loop {
        if let Some(snapshot) = request(&authority, &token) {
            if let Err(TrySendError::Disconnected(_)) = writer.try_send(snapshot) {
                break;
            }
        }
        thread::sleep(Duration::from_millis(350));
    });
    reader
}
