// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Small blocking HTTP/1.1 server and client (one request per connection).

use std::fs::File;
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const MAX_HEADER_BYTES: usize = 64 * 1024;
const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;

pub struct Request {
    pub method: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

pub enum Body {
    Bytes(Vec<u8>),
    File { file: File, offset: u64, len: u64 },
}

pub struct Response {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Body,
}

impl Response {
    pub fn bytes(status: u16, content_type: &str, body: Vec<u8>) -> Response {
        Response { status, headers: vec![("Content-Type".to_string(), content_type.to_string())], body: Body::Bytes(body) }
    }

    pub fn json(status: u16, body: String) -> Response {
        Response::bytes(status, "application/json", body.into_bytes())
    }

    pub fn error(status: u16, code: &str, message: &str) -> Response {
        let body = format!("{{\"code\":{},\"message\":{}}}", crate::json::quote(code), crate::json::quote(message));
        Response::json(status, body)
    }

    pub fn empty(status: u16) -> Response {
        Response { status, headers: Vec::new(), body: Body::Bytes(Vec::new()) }
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        416 => "Range Not Satisfiable",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Status",
    }
}

fn read_head(reader: &mut BufReader<TcpStream>) -> io::Result<Vec<String>> {
    let mut lines = Vec::new();
    let mut total = 0usize;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line)?;
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed in header"));
        }
        total += n;
        if total > MAX_HEADER_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "header too large"));
        }
        let trimmed = line.trim_end_matches(|c: char| c == '\r' || c == '\n').to_string();
        if trimmed.is_empty() {
            return Ok(lines);
        }
        lines.push(trimmed);
    }
}

fn parse_headers(lines: &[String]) -> Vec<(String, String)> {
    lines
        .iter()
        .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())))
        .collect()
}

fn read_request(stream: TcpStream) -> io::Result<(Request, TcpStream)> {
    let writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let lines = read_head(&mut reader)?;
    let first = lines.first().cloned().unwrap_or_default();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target.clone(), String::new()),
    };
    let headers = parse_headers(&lines[1.min(lines.len())..]);
    let length = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.parse::<usize>().ok())
        .unwrap_or(0);
    if length > MAX_BODY_BYTES {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "body too large"));
    }
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body)?;
    Ok((Request { method, path, query, headers, body }, writer))
}

fn write_response(stream: &mut TcpStream, response: Response) -> io::Result<()> {
    let length = match &response.body {
        Body::Bytes(b) => b.len() as u64,
        Body::File { len, .. } => *len,
    };
    let mut head = format!("HTTP/1.1 {} {}\r\n", response.status, reason(response.status));
    for (k, v) in &response.headers {
        head.push_str(&format!("{}: {}\r\n", k, v));
    }
    head.push_str(&format!("Content-Length: {}\r\nConnection: close\r\n\r\n", length));
    stream.write_all(head.as_bytes())?;
    match response.body {
        Body::Bytes(b) => stream.write_all(&b)?,
        Body::File { mut file, offset, len } => {
            file.seek(SeekFrom::Start(offset))?;
            let mut remaining = len;
            let mut buf = vec![0u8; 256 * 1024];
            while remaining > 0 {
                let want = remaining.min(buf.len() as u64) as usize;
                let n = file.read(&mut buf[..want])?;
                if n == 0 {
                    // The file shrank while we served it; the peer sees a short body.
                    break;
                }
                stream.write_all(&buf[..n])?;
                remaining -= n as u64;
            }
        }
    }
    stream.flush()
}

pub type Handler = Arc<dyn Fn(Request) -> Response + Send + Sync>;

/// Accepts connections forever, one thread per connection.
pub fn serve(listener: TcpListener, handler: Handler) {
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(e) => {
                eprintln!("brambled: accept: {}", e);
                continue;
            }
        };
        let handler = handler.clone();
        thread::spawn(move || {
            let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
            match read_request(stream) {
                Ok((request, mut writer)) => {
                    let response = handler(request);
                    let _ = write_response(&mut writer, response);
                }
                Err(e) => eprintln!("brambled: bad request: {}", e),
            }
        });
    }
}

#[derive(Debug)]
pub enum HttpError {
    Connect(String),
    Timeout,
    Io(String),
    Protocol(String),
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HttpError::Connect(e) => write!(f, "connect: {}", e),
            HttpError::Timeout => write!(f, "timeout"),
            HttpError::Io(e) => write!(f, "io: {}", e),
            HttpError::Protocol(e) => write!(f, "protocol: {}", e),
        }
    }
}

/// `http://host:port[/prefix]` split into the socket address and path prefix.
pub struct Url {
    pub host_port: String,
    pub prefix: String,
}

pub fn parse_url(url: &str) -> Result<Url, HttpError> {
    let rest = url.strip_prefix("http://").ok_or_else(|| HttpError::Protocol(format!("unsupported url {}", url)))?;
    let (host_port, prefix) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].trim_end_matches('/')),
        None => (rest, ""),
    };
    Ok(Url { host_port: host_port.to_string(), prefix: prefix.to_string() })
}

pub struct ClientResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
}

impl ClientResponse {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
}

fn map_io(e: io::Error) -> HttpError {
    match e.kind() {
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => HttpError::Timeout,
        _ => HttpError::Io(e.to_string()),
    }
}

fn connect(host_port: &str, deadline: Instant) -> Result<TcpStream, HttpError> {
    let addrs: Vec<_> = host_port.to_socket_addrs().map_err(|e| HttpError::Connect(e.to_string()))?.collect();
    let mut last = HttpError::Connect(format!("no address for {}", host_port));
    for addr in addrs {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(HttpError::Timeout);
        }
        match TcpStream::connect_timeout(&addr, left) {
            Ok(s) => return Ok(s),
            Err(e) => last = HttpError::Connect(e.to_string()),
        }
    }
    Err(last)
}

/// Sends one request and streams the response body into `sink`. The whole
/// exchange must finish before `deadline`.
pub fn exchange(
    method: &str,
    url: &str,
    path: &str,
    headers: &[(String, String)],
    body: &[u8],
    sink: &mut dyn Write,
    deadline: Instant,
) -> Result<(ClientResponse, u64), HttpError> {
    let target = parse_url(url)?;
    let mut stream = connect(&target.host_port, deadline)?;
    let mut head = format!("{} {}{} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n", method, target.prefix, path, target.host_port);
    for (k, v) in headers {
        head.push_str(&format!("{}: {}\r\n", k, v));
    }
    head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    stream.write_all(head.as_bytes()).map_err(map_io)?;
    stream.write_all(body).map_err(map_io)?;
    let mut reader = BufReader::new(stream);
    let lines = {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(HttpError::Timeout);
        }
        reader.get_ref().set_read_timeout(Some(left)).map_err(map_io)?;
        read_head(&mut reader).map_err(map_io)?
    };
    let status = lines
        .first()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| HttpError::Protocol("bad status line".to_string()))?;
    let response = ClientResponse { status, headers: parse_headers(&lines[1.min(lines.len())..]) };
    let expected = response.header("content-length").and_then(|v| v.parse::<u64>().ok());
    let mut received: u64 = 0;
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        if let Some(total) = expected {
            if received >= total {
                break;
            }
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(HttpError::Timeout);
        }
        reader.get_ref().set_read_timeout(Some(left.min(Duration::from_secs(5)))).map_err(map_io)?;
        let n = match reader.read(&mut buf) {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock || e.kind() == io::ErrorKind::TimedOut => continue,
            Err(e) => return Err(HttpError::Io(e.to_string())),
        };
        if n == 0 {
            if let Some(total) = expected {
                if received < total {
                    return Err(HttpError::Io(format!("short body {} of {}", received, total)));
                }
            }
            break;
        }
        sink.write_all(&buf[..n]).map_err(|e| HttpError::Io(e.to_string()))?;
        received += n as u64;
    }
    Ok((response, received))
}

/// Convenience wrapper that buffers a small response body.
pub fn call(method: &str, url: &str, path: &str, body: &[u8], timeout: Duration) -> Result<(u16, Vec<u8>), HttpError> {
    let mut out = Vec::new();
    let headers = vec![("Content-Type".to_string(), "application/json".to_string())];
    let (response, _) = exchange(method, url, path, &headers, body, &mut out, Instant::now() + timeout)?;
    Ok((response.status, out))
}
