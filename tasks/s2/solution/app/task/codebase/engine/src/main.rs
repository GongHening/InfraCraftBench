// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
mod json;
use json::{quote, Value};
use std::{
    env,
    ffi::{c_char, c_void, CString},
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::Command,
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, Sender},
        Arc, Mutex,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
#[repr(C)]
struct Entry {
    seq: *mut c_void,
    input: *const u32,
    ninput: u32,
    position: u32,
    flags: u32,
}
extern "C" {
    fn cb_open(socket: *const c_char, path: *const c_char, version: *const c_char) -> *mut c_void;
    fn cb_shutdown(e: *mut c_void);
    fn cb_limit(e: *mut c_void, which: u32) -> u32;
    fn cb_definite(status: i32) -> i32;
    fn cb_tokenize(
        e: *mut c_void,
        roles: *const *const c_char,
        contents: *const *const c_char,
        n: usize,
        out: *mut u32,
        cap: usize,
        len: *mut usize,
    ) -> i32;
    fn cb_begin(
        e: *mut c_void,
        tag: *const c_char,
        tokens: u32,
        temp: f32,
        top_p: f32,
        seed: u64,
        out: *mut *mut c_void,
    ) -> i32;
    fn cb_step(e: *mut c_void, items: *const Entry, n: u32, tokens: *mut u32) -> i32;
    fn cb_text(seq: *mut c_void, token: u32, finish: i32, out: *mut u8, cap: usize) -> usize;
    fn cb_end(e: *mut c_void, seq: *mut c_void);
}
struct Job {
    body: Value,
    tag: String,
    deadline: u64,
    lease: u64,
    prefix: Vec<u32>,
    credits: Arc<AtomicUsize>,
    live: Arc<AtomicBool>,
    reply: Sender<String>,
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

// The gateway renews this lease several times a second. An engine that lost its network has to stop
// before the gateway continues its streams elsewhere, so a call runs only as long as the lease under
// which it was accepted lasts without a gap.
struct Lease {
    until: u64,
    generation: u64,
}
static LEASE: Mutex<Lease> = Mutex::new(Lease {
    until: 0,
    generation: 0,
});

fn renew(until: u64) {
    let mut lease = LEASE.lock().unwrap();
    if now_ms() >= lease.until {
        lease.generation += 1;
    }
    lease.until = lease.until.max(until);
}

fn leased() -> Option<u64> {
    let lease = LEASE.lock().unwrap();
    (now_ms() < lease.until).then_some(lease.generation)
}

impl Job {
    fn valid(&self) -> bool {
        self.live.load(Ordering::Acquire)
            && now_ms() < self.deadline
            && leased() == Some(self.lease)
    }
}
struct Admission {
    live: Arc<AtomicBool>,
    outstanding: Arc<AtomicUsize>,
}
impl Drop for Admission {
    fn drop(&mut self) {
        self.live.store(false, Ordering::Release);
        self.outstanding.fetch_sub(1, Ordering::AcqRel);
    }
}
fn rejected(stream: &mut TcpStream) -> std::io::Result<()> {
    stream.write_all(b"HTTP/1.0 503 Unavailable\r\nRetry-After: 1\r\nX-IDD-Definite: true\r\nContent-Length: 0\r\n\r\n")
}
struct Running {
    job: Job,
    handle: *mut c_void,
    prompt: Vec<u32>,
    position: usize,
    count: u32,
    max: u32,
    last: u32,
}
fn c(s: &str) -> CString {
    CString::new(s).expect("NUL rejected at transport")
}
fn error(code: i32) -> String {
    format!(
        "{{\"kind\":\"error\",\"status\":503,\"definite\":{},\"code\":{}}}",
        unsafe { cb_definite(code) } == 1,
        code
    )
}

// Only advertise a release after the native device has loaded it and
// the node wrapper can recover the same release on a process restart.
static RESIDENT: AtomicUsize = AtomicUsize::new(0);

fn remember_release(path: &std::path::Path, release: &str) -> std::io::Result<()> {
    let staging = path.with_extension("tmp");
    fs::write(&staging, release)?;
    fs::rename(staging, path)?;
    RESIDENT.store(if release == "v2" { 2 } else { 1 }, Ordering::Release);
    Ok(())
}

const WINDOW: usize = 8;

// Only the gateway can confirm that it actually saw a prefix. A local
// write success (including a write to the capture relay) is insufficient.
fn receipt(address: SocketAddr, dispatch: &str, count: usize) -> std::io::Result<()> {
    let mut peer = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
    peer.set_write_timeout(Some(Duration::from_millis(100)))?;
    peer.set_read_timeout(Some(Duration::from_millis(350)))?;
    let request = format!(
        "POST /internal/receipt HTTP/1.1\r\nHost: {address}\r\nX-Cinder-Dispatch: {dispatch}\r\nX-Cinder-Count: {count}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    peer.write_all(request.as_bytes())?;
    let mut status = String::new();
    BufReader::new(peer).read_line(&mut status)?;
    if status.split_whitespace().nth(1) != Some("204") {
        return Err(std::io::Error::other("no prefix confirmation"));
    }
    Ok(())
}

// Restoring known token IDs must also restore the incremental UTF-8
// decoder. Send the decoded prefix back to the gateway for verification.
// Only content beyond the SDK's cursor reaches the application.
fn token_event(handle: *mut c_void, token: u32, index: u32, finished: bool) -> Option<String> {
    let mut bytes = vec![0u8; 65536];
    let len = unsafe { cb_text(handle, token, finished as i32, bytes.as_mut_ptr(), bytes.len()) };
    if len > bytes.len() {
        return None;
    }
    let text = String::from_utf8_lossy(&bytes[..len]);
    // Mark the terminal token itself. The connection can break before
    // "done", in which case the gateway must re-sample this token rather
    // than try to prefill a sequence that has already reached EOS.
    let terminal = if finished { ",\"final\":true" } else { "" };
    Some(format!(
        "{{\"kind\":\"token\",\"token_id\":{},\"index\":{}{terminal},\"content\":{}}}",
        token, index, quote(&text)
    ))
}

fn scheduler(rx: Receiver<Job>, ready: Sender<Result<(), String>>) {
    let socket = c(&env::var("S2_DEVICE_SOCKET").expect("S2_DEVICE_SOCKET"));
    let weights = c(&env::var("S2_WEIGHTS").expect("S2_WEIGHTS"));
    let mut release = env::var("S2_RELEASE").unwrap_or("v1".into());
    let data = PathBuf::from(env::var("IDD_DATA_DIR").expect("IDD_DATA_DIR"));
    let residency = data.join("engine-release");
    let mut engine = unsafe { cb_open(socket.as_ptr(), weights.as_ptr(), c(&release).as_ptr()) };
    if engine.is_null() {
        let _ = ready.send(Err("SimAccel initialization failed".into()));
        return;
    }
    if let Err(error) = remember_release(&residency, &release) {
        unsafe { cb_shutdown(engine) };
        let _ = ready.send(Err(error.to_string()));
        return;
    }
    let capacity = unsafe { cb_limit(engine, 0) }.min(64) as usize;
    let chunk = (unsafe { cb_limit(engine, 1) } as usize / capacity)
        .min(256)
        .max(1);
    let context = unsafe { cb_limit(engine, 2) } as usize;
    let eos = unsafe { cb_limit(engine, 3) };
    let _ = ready.send(Ok(()));
    let mut active: Vec<Running> = Vec::new();
    let mut parked: Vec<Running> = Vec::new();
    loop {
        // Park individual sequences at their window boundary. A stalled
        // confirmation never blocks the other members of a device batch.
        let mut i = 0;
        while i < parked.len() {
            let entry = &parked[i];
            if !entry.job.valid() || (entry.count as usize) < entry.job.credits.load(Ordering::Acquire) {
                active.push(parked.swap_remove(i));
            } else {
                i += 1;
            }
        }
        let mut i = 0;
        while i < active.len() {
            if !active[i].job.valid() {
                let entry = active.swap_remove(i);
                unsafe { cb_end(engine, entry.handle) }
            } else if active[i].count as usize >= active[i].job.credits.load(Ordering::Acquire) {
                parked.push(active.swap_remove(i));
            } else {
                i += 1;
            }
        }
        while active.len() + parked.len() < capacity {
            let job = if active.is_empty() && parked.is_empty() {
                match rx.recv() {
                    Ok(j) => j,
                    Err(_) => return,
                }
            } else {
                match rx.try_recv() {
                    Ok(j) => j,
                    Err(_) => break,
                }
            };
            if !job.valid() {
                let _ = job.reply.send(error(4));
                continue;
            }
            let version = match job.body.get("model").text() {
                "sim-7b-v2" => "v2",
                "sim-7b-v1" | "sim-7b" => "v1",
                _ => {
                    let _ = job.reply.send(error(4));
                    continue;
                }
            };
            if release != version {
                if !active.is_empty() || !parked.is_empty() {
                    let _ = job.reply.send(error(4));
                    continue;
                }
                let root = PathBuf::from(env::var("IDD_APP_DIR").unwrap());
                let fetched = Command::new("python3")
                    .arg(root.join(".idd-build/services/node.py"))
                    .args(["--fetch", version])
                    .status();
                if !fetched.is_ok_and(|s| s.success()) {
                    let _ = job.reply.send(error(4));
                    continue;
                }
                let path = data.join("weights").join(format!("sim-7b-{version}"));
                RESIDENT.store(0, Ordering::Release);
                unsafe { cb_shutdown(engine) };
                engine = unsafe {
                    cb_open(
                        socket.as_ptr(),
                        c(path.to_str().unwrap()).as_ptr(),
                        c(version).as_ptr(),
                    )
                };
                if engine.is_null() {
                    std::process::exit(1);
                }
                release = version.into();
                if let Err(error) = remember_release(&residency, &release) {
                    eprintln!("engine release persistence: {error}");
                    std::process::exit(1);
                }
                if !job.valid() {
                    let _ = job.reply.send(error(4));
                    continue;
                }
            }
            let mut roles = Vec::new();
            let mut contents = Vec::new();
            for m in job.body.get("messages").array() {
                roles.push(c(m.get("role").text()));
                contents.push(c(m.get("content").text()));
            }
            let rp: Vec<_> = roles.iter().map(|s| s.as_ptr()).collect();
            let cp: Vec<_> = contents.iter().map(|s| s.as_ptr()).collect();
            let mut prompt = vec![0u32; context];
            let mut plen = 0;
            let rc = unsafe {
                cb_tokenize(
                    engine,
                    rp.as_ptr(),
                    cp.as_ptr(),
                    rp.len(),
                    prompt.as_mut_ptr(),
                    prompt.len(),
                    &mut plen,
                )
            };
            let max = job.body.get("max_tokens").number(64.0) as u32;
            if rc != 0 || plen == 0 || plen + max as usize > context
                || job.prefix.len() >= max as usize || job.prefix.contains(&eos) {
                let _ = job.reply.send(
                    "{\"kind\":\"error\",\"status\":400,\"definite\":true,\"code\":1}".into(),
                );
                continue;
            }
            prompt.truncate(plen);
            let mut handle = ptr::null_mut();
            let tag = c(&job.tag);
            let seed = job.body.get("seed").text().parse::<i64>().unwrap_or(0) as u64;
            let rc = unsafe {
                cb_begin(
                    engine,
                    tag.as_ptr(),
                    (plen + max as usize) as u32,
                    job.body.get("temperature").number(0.0) as f32,
                    job.body.get("top_p").number(1.0) as f32,
                    seed,
                    &mut handle,
                )
            };
            if rc != 0 {
                let _ = job.reply.send(error(rc));
                continue;
            }
            let _ = job.reply.send(format!(
                "{{\"kind\":\"start\",\"prompt_tokens\":{},\"release\":{}}}",
                plen,
                quote(&release)
            ));
            let count = job.prefix.len() as u32;
            let mut restored = true;
            for (index, &token) in job.prefix.iter().enumerate() {
                let Some(raw) = token_event(handle, token, index as u32, false) else {
                    restored = false;
                    break;
                };
                if job.reply.send(raw).is_err() {
                    restored = false;
                    break;
                }
            }
            if !restored {
                unsafe { cb_end(engine, handle) }
                continue;
            }
            // The last known token is the final prefill input. All earlier
            // chunks already use NO_SAMPLE. The first fresh sample has
            // pos_last = original_prompt_length + count - 1.
            prompt.extend_from_slice(&job.prefix);
            active.push(Running {
                job,
                handle,
                prompt,
                position: 0,
                count,
                max,
                last: 0,
            });
        }
        if active.is_empty() {
            if !parked.is_empty() {
                thread::sleep(Duration::from_millis(1));
            }
            continue;
        }
        let entries: Vec<Entry> = active
            .iter()
            .map(|a| {
                let prefill = a.position < a.prompt.len();
                let n = if prefill {
                    chunk.min(a.prompt.len() - a.position)
                } else {
                    1
                };
                Entry {
                    seq: a.handle,
                    input: if prefill {
                        a.prompt[a.position..].as_ptr()
                    } else {
                        &a.last
                    },
                    ninput: n as u32,
                    position: a.position as u32,
                    flags: if prefill {
                        1 | if a.position + n < a.prompt.len() {
                            2
                        } else {
                            0
                        }
                    } else {
                        0
                    },
                }
            })
            .collect();
        let mut output = vec![0u32; active.len()];
        let rc = unsafe {
            cb_step(
                engine,
                entries.as_ptr(),
                entries.len() as u32,
                output.as_mut_ptr(),
            )
        };
        if rc != 0 {
            for a in active.drain(..) {
                let _ = a.job.reply.send(error(rc));
                unsafe { cb_end(engine, a.handle) }
            }
            continue;
        }
        let mut done = Vec::new();
        for i in 0..active.len() {
            let a = &mut active[i];
            a.position += entries[i].ninput as usize;
            if entries[i].flags & 2 != 0 {
                continue;
            }
            a.count += 1;
            a.last = output[i];
            let finished = a.last == eos || a.count == a.max;
            let Some(raw) = token_event(a.handle, a.last, a.count - 1, finished) else {
                let _ = a.job.reply.send(error(103));
                done.push(i);
                continue;
            };
            let _ = a.job.reply.send(raw);
            if finished {
                let reason = if a.last == eos { "stop" } else { "length" };
                let _=a.job.reply.send(format!("{{\"kind\":\"done\",\"prompt_tokens\":{},\"completion_tokens\":{},\"finish_reason\":{}}}",a.prompt.len()-a.job.prefix.len(),a.count,quote(reason)));
                done.push(i)
            }
        }
        for i in done.into_iter().rev() {
            let a = active.remove(i);
            unsafe { cb_end(engine, a.handle) }
        }
    }
}
fn serve(mut stream: TcpStream, tx: Sender<Job>, queued: Arc<AtomicUsize>) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let first = line.clone();
    let mut length = 0usize;
    let mut tag = String::new();
    let mut prefix = Vec::new();
    let mut receipt_addr: Option<SocketAddr> = None;
    let mut dispatch = String::new();
    let mut lease_until = 0u64;
    let mut deadline = now_ms() + 10000;
    stream.set_nodelay(true)?;
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            match k.to_ascii_lowercase().as_str() {
                "content-length" => length = v.trim().parse().unwrap_or(0),
                "x-idd-request-id" => tag = v.trim().into(),
                "x-cinder-receipt" => receipt_addr = Some(v.trim().parse()
                    .map_err(|_| std::io::Error::other("invalid receipt address"))?),
                "x-cinder-dispatch" => dispatch = v.trim().into(),
                "x-cinder-lease-until-ms" => lease_until = v.trim().parse().unwrap_or(0),
                "x-cinder-prefix" => {
                    let Ok(Value::Arr(ids)) = json::parse(v.trim().as_bytes()) else {
                        return Err(std::io::Error::other("invalid checkpoint"));
                    };
                    prefix = ids.iter().map(|item| item.text().parse::<u32>())
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|_| std::io::Error::other("invalid checkpoint token"))?;
                }
                "x-idd-deadline-ms" => deadline = v.trim().parse().unwrap_or(0),
                _ => (),
            }
        }
    }
    if first.starts_with("GET /healthz ") {
        return stream.write_all(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok");
    }
    if first.starts_with("POST /lease ") {
        renew(lease_until);
        return write!(
            stream,
            "HTTP/1.0 200 OK\r\nX-Cinder-Engine-Pid: {}\r\nX-IDD-Release: sim-7b-v{}\r\nContent-Length: 0\r\n\r\n",
            std::process::id(),
            RESIDENT.load(Ordering::Acquire)
        );
    }
    if first.starts_with("GET /metrics ") {
        let body = format!("s2_engine_queued {}\n", queued.load(Ordering::Relaxed));
        return write!(
            stream,
            "HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n{}",
            body.len(),
            body
        );
    }
    if !first.starts_with("POST /generate ")
        || length == 0
        || length > 1048576
        || tag.is_empty()
        || tag.len() > 64
    {
        return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    let value = match json::parse(&body) {
        Ok(v) => v,
        Err(_) => {
            return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        }
    };
    if value
        .get("messages")
        .array()
        .iter()
        .any(|m| m.get("role").text().contains('\0') || m.get("content").text().contains('\0'))
    {
        return stream.write_all(b"HTTP/1.0 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
    }
    // The network can hold a dispatch back. After the lease that its sender knew of, the stream may
    // already continue on another engine.
    let Some(lease) = leased().filter(|_| now_ms() < deadline.min(lease_until)) else {
        return rejected(&mut stream);
    };
    if queued
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < 28).then_some(n + 1)
        })
        .is_err()
    {
        return rejected(&mut stream);
    }
    let admission = Admission {
        live: Arc::new(AtomicBool::new(true)),
        outstanding: queued,
    };
    let (reply, events) = mpsc::channel();
    let limit = if receipt_addr.is_some() { prefix.len() + WINDOW } else { usize::MAX };
    let credits = Arc::new(AtomicUsize::new(limit));
    tx.send(Job {
        body: value,
        tag,
        deadline,
        lease,
        prefix,
        credits: credits.clone(),
        live: admission.live.clone(),
        reply,
    })
    .map_err(|_| std::io::Error::other("worker stopped"))?;
    let first = match events.recv_timeout(Duration::from_millis(deadline.saturating_sub(now_ms())))
    {
        Ok(first) => first,
        Err(_) => return rejected(&mut stream),
    };
    if first.contains("\"kind\":\"error\"") {
        let definite = first.contains("\"definite\":true");
        let status = if first.contains("\"status\":400") {
            "400 Bad Request"
        } else if definite {
            "503 Unavailable"
        } else {
            "502 Bad Gateway"
        };
        return write!(stream,"HTTP/1.0 {status}\r\nX-IDD-Definite: {definite}\r\nRetry-After: 1\r\nContent-Length: {}\r\n\r\n{}",first.len(),first);
    }
    stream.write_all(
        b"HTTP/1.0 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n",
    )?;
    writeln!(stream, "{}", first)?;
    stream.flush()?;
    let mut emitted = 0usize;
    for event in events {
        writeln!(stream, "{}", event)?;
        stream.flush()?;
        if let Some(address) = receipt_addr {
            if event.starts_with("{\"kind\":\"token\"") {
                emitted += 1;
                if emitted == credits.load(Ordering::Acquire) && !event.contains("\"final\":true") {
                    // Failure drops Admission. The scheduler then closes the
                    // old sequence without waiting on the broken data socket.
                    receipt(address, &dispatch, emitted)?;
                    credits.store(emitted + WINDOW, Ordering::Release);
                }
            }
        }
        if event.contains("\"kind\":\"done\"") || event.contains("\"kind\":\"error\"") {
            break;
        }
    }
    Ok(())
}
fn accept(listener: TcpListener, tx: Sender<Job>, queued: Arc<AtomicUsize>) {
    for socket in listener.incoming() {
        match socket {
            Ok(stream) => {
                let (tx, queued) = (tx.clone(), queued.clone());
                thread::spawn(move || {
                    if let Err(e) = serve(stream, tx, queued) {
                        eprintln!("engine HTTP: {e}")
                    }
                });
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}
fn main() {
    let (tx, rx) = mpsc::channel();
    let queued = Arc::new(AtomicUsize::new(0));
    let (ready, wait) = mpsc::channel();
    thread::spawn(move || scheduler(rx, ready));
    wait.recv()
        .expect("worker initialization")
        .expect("device unavailable");
    let bind = env::var("S2_LISTEN").unwrap_or("0.0.0.0:8100".into());
    let calls = TcpListener::bind(bind).expect("engine listener");
    // The port for calls carries nothing else, so the lease has a port of its own. An engine that
    // answers there already listens for calls.
    let control = TcpListener::bind("0.0.0.0:8101").expect("control listener");
    let (control_tx, control_queue) = (tx.clone(), queued.clone());
    thread::spawn(move || accept(control, control_tx, control_queue));
    accept(calls, tx, queued);
}
