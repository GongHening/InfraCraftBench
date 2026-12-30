// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Rust view of native/bridge.h. The structs mirror the C layouts field by field.

use std::ffi::{c_char, CStr, CString};
use std::os::raw::c_void;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FxError {
    pub code: i32,
    pub reason: i32,
    pub definite: i32,
    pub grpc: i32,
    pub message: [u8; 160],
}

impl FxError {
    pub fn new() -> FxError {
        FxError { code: 0, reason: 0, definite: 0, grpc: 0, message: [0; 160] }
    }

    pub fn text(&self) -> String {
        let end = self.message.iter().position(|b| *b == 0).unwrap_or(self.message.len());
        String::from_utf8_lossy(&self.message[..end]).into_owned()
    }
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct FxInfo {
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
    pub eos_token: u32,
    pub max_batch: u32,
    pub max_step_tokens: u32,
    pub max_context: u32,
    pub max_list_items: u32,
    pub kv_transfer: u32,
    pub max_exports: u32,
    pub max_imports: u32,
    pub max_export_blocks: u32,
    pub max_import_blocks: u32,
    pub epoch: u64,
    pub kv_block_bytes: u64,
    pub t_step_max_ns: u64,
    pub link_bandwidth: u64,
    pub link_latency_ns: u64,
    pub vocab_fingerprint: u64,
    pub c0: f64,
    pub c1: f64,
    pub c2: f64,
    pub c3: f64,
    pub c4: f64,
    pub model_loaded: u32,
    pub reserved: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct FxStats {
    pub state: i32,
    pub kv_blocks_total: u32,
    pub kv_blocks_allocated: u32,
    pub seqs_open: u32,
    pub exports_open: u32,
    pub imports_in_flight: u32,
    pub link_up: i32,
    pub step_in_flight: i32,
    pub epoch: u64,
    pub step_in_flight_age_ns: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct FxEntry {
    pub seq: u64,
    pub flags: u32,
    pub pos: u32,
    pub n_in: u32,
    pub keep: u32,
    pub n_append: u32,
    pub reserved: u32,
}

pub const FLAG_PREFILL: u32 = 1;
pub const FLAG_NO_SAMPLE: u32 = 2;

// SimAccel status codes and reasons (simaccel.h).
pub const SA_ERR_BUSY: i32 = 6;
pub const SA_ERR_DEVICE_ERROR: i32 = 7;
pub const SA_ERR_ABORTED: i32 = 8;
pub const SA_ERR_STALE_EPOCH: i32 = 11;
pub const SA_ERR_INTERNAL: i32 = 12;
pub const SA_ERR_LINK_ERROR: i32 = 13;
pub const SA_ERR_DEADLINE_EXCEEDED: i32 = 101;
pub const SA_ERR_CANCELLED: i32 = 102;
pub const SA_REASON_UNKNOWN_EXPORT: i32 = 51;
pub const SA_STATE_FAULTED: i32 = 2;

extern "C" {
    fn fx_open(socket: *const c_char, err: *mut FxError) -> *mut c_void;
    fn fx_device_info(e: *mut c_void, family: *const c_char, version: *const c_char, out: *mut FxInfo, err: *mut FxError) -> i32;
    fn fx_load_model(e: *mut c_void, family: *const c_char, version: *const c_char, path: *const c_char, err: *mut FxError) -> i32;
    fn fx_reset(e: *mut c_void, epoch: *mut u64, err: *mut FxError) -> i32;
    fn fx_stats_read(e: *mut c_void, out: *mut FxStats, err: *mut FxError) -> i32;
    fn fx_alloc(e: *mut c_void, n: u32, out: *mut u32, free: *mut u32, epoch: *mut u64, err: *mut FxError) -> i32;
    fn fx_free(e: *mut c_void, blocks: *const u32, n: u32, epoch: u64, free: *mut u32, err: *mut FxError) -> i32;
    fn fx_open_seq(e: *mut c_void, tag: *const c_char, temperature: f32, top_p: f32, seed: u64, seq: *mut u64, epoch: *mut u64,
                   err: *mut FxError) -> i32;
    fn fx_close_seqs(e: *mut c_void, seqs: *const u64, n: u32, err: *mut FxError) -> i32;
    fn fx_step(e: *mut c_void, entries: *const FxEntry, n: u32, tokens: *const u32, n_tokens: u32, append: *const u32,
               n_append: u32, out: *mut u32, t_step_ns: *mut u64, err: *mut FxError) -> i32;
    fn fx_export(e: *mut c_void, seq: u64, blocks: *const u32, n: u32, handle: *mut c_char, cap: usize, export_id: *mut u64,
                 bytes: *mut u64, err: *mut FxError) -> i32;
    fn fx_import(e: *mut c_void, seq: u64, handle: *const c_char, blocks: *const u32, n: u32, t_xfer_ns: *mut u64,
                 bytes: *mut u64, err: *mut FxError) -> i32;
    fn fx_release_id(e: *mut c_void, id: u64, err: *mut FxError) -> i32;

    fn fx_tok_load(path: *const c_char, err: *mut FxError) -> *mut c_void;
    fn fx_tok_fingerprint(t: *const c_void) -> u64;
    fn fx_tok_chat(t: *mut c_void, roles: *const *const c_char, contents: *const *const u8, lens: *const usize, n: usize,
                   out: *mut u32, cap: usize, len: *mut usize, err: *mut FxError) -> i32;
    fn fx_text_new(t: *mut c_void) -> *mut c_void;
    fn fx_text_free(s: *mut c_void);
    fn fx_text_set_stops(s: *mut c_void, stops: *const *const u8, lens: *const usize, n: usize) -> i32;
    fn fx_text_push(s: *mut c_void, token: u32, finish: i32, out: *mut u8, cap: usize, stopped: *mut i32) -> usize;
}

#[derive(Clone, Debug)]
pub struct DevError {
    pub code: i32,
    pub reason: i32,
    pub definite: bool,
    pub message: String,
}

impl DevError {
    fn from(err: &FxError) -> DevError {
        DevError { code: err.code, reason: err.reason, definite: err.definite != 0, message: err.text() }
    }

    /// The error of a call that ended without an answer. The device may have executed it.
    pub fn unanswered(message: &str) -> DevError {
        DevError { code: SA_ERR_INTERNAL, reason: 0, definite: false, message: message.to_string() }
    }
}

pub type DevResult<T> = Result<T, DevError>;

fn cstring(s: &str) -> CString {
    CString::new(s.replace('\0', "")).expect("NUL removed")
}

/// One SimAccel device. Owned by the scheduler thread.
pub struct Device {
    raw: *mut c_void,
}

unsafe impl Send for Device {}

/// A dedicated SimAccel client shared by transfer workers.
pub struct ImportClient(Device);

// The C client is thread-safe, and this wrapper exposes only the import call, which does not
// touch the bridge's scheduler-owned model or device metadata.
unsafe impl Sync for ImportClient {}

impl ImportClient {
    pub fn open(socket: &str) -> DevResult<Self> {
        Device::open(socket).map(Self)
    }

    pub fn import(&self, seq: u64, handle: &str, blocks: &[u32]) -> DevResult<(u64, u64)> {
        self.0.import_kv(seq, handle, blocks)
    }
}

impl Device {
    pub fn open(socket: &str) -> DevResult<Device> {
        let path = cstring(socket);
        let mut err = FxError::new();
        let raw = unsafe { fx_open(path.as_ptr(), &mut err) };
        if raw.is_null() {
            return Err(DevError::from(&err));
        }
        Ok(Device { raw })
    }

    pub fn info(&self, family: &str, version: &str) -> DevResult<FxInfo> {
        let (f, v) = (cstring(family), cstring(version));
        let mut info = FxInfo::default();
        let mut err = FxError::new();
        let rc = unsafe { fx_device_info(self.raw, f.as_ptr(), v.as_ptr(), &mut info, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(info)
    }

    pub fn load_model(&self, family: &str, version: &str, path: &str) -> DevResult<()> {
        let (f, v, p) = (cstring(family), cstring(version), cstring(path));
        let mut err = FxError::new();
        let rc = unsafe { fx_load_model(self.raw, f.as_ptr(), v.as_ptr(), p.as_ptr(), &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(())
    }

    pub fn reset(&self) -> DevResult<u64> {
        let mut epoch = 0u64;
        let mut err = FxError::new();
        let rc = unsafe { fx_reset(self.raw, &mut epoch, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(epoch)
    }

    pub fn stats(&self) -> DevResult<FxStats> {
        let mut stats = FxStats::default();
        let mut err = FxError::new();
        let rc = unsafe { fx_stats_read(self.raw, &mut stats, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(stats)
    }

    /// Allocates `n` blocks; returns (blocks, free blocks after the call, epoch).
    pub fn alloc(&self, n: u32) -> DevResult<(Vec<u32>, u32, u64)> {
        let mut blocks = vec![0u32; n as usize];
        let (mut free, mut epoch) = (0u32, 0u64);
        let mut err = FxError::new();
        let rc = unsafe { fx_alloc(self.raw, n, blocks.as_mut_ptr(), &mut free, &mut epoch, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok((blocks, free, epoch))
    }

    pub fn free(&self, blocks: &[u32], epoch: u64) -> DevResult<u32> {
        if blocks.is_empty() {
            return Ok(0);
        }
        let mut free = 0u32;
        let mut err = FxError::new();
        let rc = unsafe { fx_free(self.raw, blocks.as_ptr(), blocks.len() as u32, epoch, &mut free, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(free)
    }

    pub fn open_seq(&self, tag: &str, temperature: f32, top_p: f32, seed: u64) -> DevResult<(u64, u64)> {
        let t = cstring(tag);
        let (mut seq, mut epoch) = (0u64, 0u64);
        let mut err = FxError::new();
        let rc = unsafe { fx_open_seq(self.raw, t.as_ptr(), temperature, top_p, seed, &mut seq, &mut epoch, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok((seq, epoch))
    }

    pub fn close_seqs(&self, seqs: &[u64]) -> DevResult<()> {
        if seqs.is_empty() {
            return Ok(());
        }
        let mut err = FxError::new();
        let rc = unsafe { fx_close_seqs(self.raw, seqs.as_ptr(), seqs.len() as u32, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(())
    }

    /// Runs one Step. Returns the sampled tokens (0 for NO_SAMPLE entries) and the charged time.
    pub fn step(&self, entries: &[FxEntry], tokens: &[u32], append: &[u32]) -> DevResult<(Vec<u32>, u64)> {
        let mut out = vec![0u32; entries.len()];
        let mut t_step = 0u64;
        let mut err = FxError::new();
        let rc = unsafe {
            fx_step(self.raw, entries.as_ptr(), entries.len() as u32, tokens.as_ptr(), tokens.len() as u32,
                    append.as_ptr(), append.len() as u32, out.as_mut_ptr(), &mut t_step, &mut err)
        };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok((out, t_step))
    }

    /// Exports blocks of an open sequence; returns (handle, export id, bytes).
    pub fn export_kv(&self, seq: u64, blocks: &[u32]) -> DevResult<(String, u64, u64)> {
        let mut handle = vec![0u8; 160];
        let (mut id, mut bytes) = (0u64, 0u64);
        let mut err = FxError::new();
        let rc = unsafe {
            fx_export(self.raw, seq, blocks.as_ptr(), blocks.len() as u32, handle.as_mut_ptr() as *mut c_char, handle.len(),
                      &mut id, &mut bytes, &mut err)
        };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        let text = unsafe { CStr::from_ptr(handle.as_ptr() as *const c_char) }.to_string_lossy().into_owned();
        Ok((text, id, bytes))
    }

    /// Imports an export of another device into `blocks`; returns (t_xfer_ns, bytes).
    pub fn import_kv(&self, seq: u64, handle: &str, blocks: &[u32]) -> DevResult<(u64, u64)> {
        let h = cstring(handle);
        let (mut t, mut bytes) = (0u64, 0u64);
        let mut err = FxError::new();
        let rc = unsafe { fx_import(self.raw, seq, h.as_ptr(), blocks.as_ptr(), blocks.len() as u32, &mut t, &mut bytes, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok((t, bytes))
    }

    pub fn release_export(&self, id: u64) -> DevResult<()> {
        let mut err = FxError::new();
        let rc = unsafe { fx_release_id(self.raw, id, &mut err) };
        if rc != 0 {
            return Err(DevError::from(&err));
        }
        Ok(())
    }
}

/// The simtok vocabulary. Encoding is serialised by the caller (a Mutex in main.rs).
pub struct Tokenizer {
    raw: *mut c_void,
}

unsafe impl Send for Tokenizer {}
unsafe impl Sync for Tokenizer {}

impl Tokenizer {
    pub fn load(path: &str) -> DevResult<Tokenizer> {
        let p = cstring(path);
        let mut err = FxError::new();
        let raw = unsafe { fx_tok_load(p.as_ptr(), &mut err) };
        if raw.is_null() {
            return Err(DevError::from(&err));
        }
        Ok(Tokenizer { raw })
    }

    pub fn fingerprint(&self) -> u64 {
        unsafe { fx_tok_fingerprint(self.raw) }
    }

    /// The chat encoding of tokenizer.md Section 7; `None` for an unknown role.
    pub fn encode_chat(&self, messages: &[(String, String)], cap: usize) -> Option<Vec<u32>> {
        let roles: Vec<CString> = messages.iter().map(|(r, _)| cstring(r)).collect();
        let role_ptrs: Vec<*const c_char> = roles.iter().map(|c| c.as_ptr()).collect();
        let content_ptrs: Vec<*const u8> = messages.iter().map(|(_, c)| c.as_ptr()).collect();
        let lens: Vec<usize> = messages.iter().map(|(_, c)| c.len()).collect();
        let mut out = vec![0u32; cap];
        let mut len = 0usize;
        let mut err = FxError::new();
        let rc = unsafe {
            fx_tok_chat(self.raw, role_ptrs.as_ptr(), content_ptrs.as_ptr(), lens.as_ptr(), messages.len(), out.as_mut_ptr(),
                        cap, &mut len, &mut err)
        };
        if rc != 0 {
            return None;
        }
        out.truncate(len.min(cap));
        if len > cap {
            // The caller asked for at most `cap` tokens; report the true length with a marker.
            out.resize(cap + 1, 0);
        }
        Some(out)
    }

    pub fn stream(&self, stops: &[String]) -> TextStream {
        let raw = unsafe { fx_text_new(self.raw) };
        let s = TextStream { raw };
        if !stops.is_empty() {
            let ptrs: Vec<*const u8> = stops.iter().map(|s| s.as_ptr()).collect();
            let lens: Vec<usize> = stops.iter().map(|s| s.len()).collect();
            unsafe {
                fx_text_set_stops(s.raw, ptrs.as_ptr(), lens.as_ptr(), stops.len());
            }
        }
        s
    }
}

/// Incremental UTF-8/stop-string decoder of one sequence (tokenizer.md Section 6).
pub struct TextStream {
    raw: *mut c_void,
}

unsafe impl Send for TextStream {}

impl TextStream {
    /// Pushes a token; returns (text, stopped). With `finish` the held-back text is flushed too.
    pub fn push(&mut self, token: u32, finish: bool) -> (String, bool) {
        let mut buf = vec![0u8; 8192];
        let mut stopped = 0i32;
        let n = unsafe { fx_text_push(self.raw, token, finish as i32, buf.as_mut_ptr(), buf.len(), &mut stopped) };
        let n = n.min(buf.len());
        (String::from_utf8_lossy(&buf[..n]).into_owned(), stopped != 0)
    }
}

impl Drop for TextStream {
    fn drop(&mut self) {
        unsafe { fx_text_free(self.raw) }
    }
}
