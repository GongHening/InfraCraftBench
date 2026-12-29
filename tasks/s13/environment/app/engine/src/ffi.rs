// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Safe wrappers around native/bridge.c (SimAccel) and libsimtok.

use std::ffi::{c_char, c_void, CStr, CString};
use std::ptr;

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Info {
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
    pub eos: u32,
    pub max_batch: u32,
    pub max_step_tokens: u32,
    pub n_loaded: u32,
    pub state: i32,
    pub reserved: u32,
    pub epoch: u64,
    pub vocab_fingerprint: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub kv_blocks_total: u32,
    pub kv_blocks_allocated: u32,
    pub seqs_open: u32,
    pub state: i32,
    pub epoch: u64,
    pub step_in_flight_age_ns: u64,
}

extern "C" {
    fn hy_open(socket: *const c_char, step_deadline_ms: u32) -> *mut c_void;
    fn hy_close(d: *mut c_void);
    fn hy_error_message(d: *const c_void) -> *const c_char;
    fn hy_error_reason(d: *const c_void) -> i32;
    fn hy_definite(status: i32) -> i32;
    fn hy_info_get(d: *mut c_void, out: *mut Info) -> i32;
    fn hy_stats_get(d: *mut c_void, out: *mut Stats) -> i32;
    fn hy_reset(d: *mut c_void, epoch: *mut u64) -> i32;
    fn hy_load_model(d: *mut c_void, model_id: *const c_char, version: *const c_char, path: *const c_char,
                     model: *mut u32, kv_blocks_total: *mut u32) -> i32;
    fn hy_unload_model(d: *mut c_void, model: u32, kv_blocks_total: *mut u32) -> i32;
    fn hy_load_lora(d: *mut c_void, model: u32, lora_id: *const c_char, version: *const c_char,
                    path: *const c_char, lora: *mut u32) -> i32;
    fn hy_unload_lora(d: *mut c_void, lora: u32) -> i32;
    fn hy_alloc(d: *mut c_void, n: u32, blocks: *mut u32, epoch: *mut u64) -> i32;
    fn hy_free(d: *mut c_void, blocks: *const u32, n: u32, expect_epoch: u64) -> i32;
    fn hy_open_seq(d: *mut c_void, tag: *const c_char, model: u32, lora: u32, temperature: f32, top_p: f32,
                   seed: u64, seq: *mut u64) -> i32;
    fn hy_close_seq(d: *mut c_void, seq: u64) -> i32;
    fn hy_step(d: *mut c_void, n: u32, seq: *const u64, flags: *const u32, pos: *const u32, n_in: *const u32,
               keep: *const u32, n_append: *const u32, in_tokens: *const u32, n_in_tokens: u32,
               append_blocks: *const u32, n_append_blocks: u32, tokens: *mut u32, t_step_ns: *mut u64) -> i32;

    fn simtok_load(path: *const c_char, out: *mut *mut c_void) -> i32;
    fn simtok_free(t: *mut c_void);
    fn simtok_vocab_fingerprint(t: *const c_void) -> u64;
    fn simtok_encode(t: *const c_void, text: *const u8, len: usize, out: *mut u32, cap: usize) -> usize;
    fn simtok_stream_new(t: *const c_void) -> *mut c_void;
    fn simtok_stream_free(s: *mut c_void);
    fn simtok_stream_set_stops(s: *mut c_void, stops: *const *const u8, lens: *const usize, n: usize) -> i32;
    fn simtok_stream_stopped(s: *const c_void) -> i32;
    fn simtok_stream_push(s: *mut c_void, id: u32, len: *mut usize) -> *const u8;
    fn simtok_stream_finish(s: *mut c_void, len: *mut usize) -> *const u8;
}

pub const SA_OK: i32 = 0;
pub const SA_ERR_OUT_OF_MEMORY: i32 = 4;
pub const SA_ERR_DEVICE_ERROR: i32 = 7;
pub const PREFILL: u32 = 1;
pub const NO_SAMPLE: u32 = 2;

/// A device error with the library's code, reason and message.
#[derive(Debug, Clone)]
pub struct DeviceError {
    pub code: i32,
    pub reason: i32,
    pub message: String,
}

impl DeviceError {
    pub fn definite(&self) -> bool {
        unsafe { hy_definite(self.code) == 1 }
    }
}

impl std::fmt::Display for DeviceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "simaccel code {} reason {}: {}", self.code, self.reason, self.message)
    }
}

fn cstring(s: &str) -> CString {
    CString::new(s.replace('\0', "")).expect("NUL removed")
}

/// One connection to the node's SimAccel device. Owned by the scheduler thread.
pub struct Device {
    raw: *mut c_void,
}

// The client library allows calls from any thread as long as calls are not concurrent on one
// sa_client; the scheduler is the only user.
unsafe impl Send for Device {}

impl Device {
    pub fn open(socket: &str, step_deadline_ms: u32) -> Option<Device> {
        let path = cstring(socket);
        let raw = unsafe { hy_open(path.as_ptr(), step_deadline_ms) };
        if raw.is_null() {
            None
        } else {
            Some(Device { raw })
        }
    }

    fn check(&self, code: i32) -> Result<(), DeviceError> {
        if code == SA_OK {
            return Ok(());
        }
        let message = unsafe { CStr::from_ptr(hy_error_message(self.raw)) }.to_string_lossy().into_owned();
        Err(DeviceError { code, reason: unsafe { hy_error_reason(self.raw) }, message })
    }

    pub fn info(&mut self) -> Result<Info, DeviceError> {
        let mut info = Info::default();
        let code = unsafe { hy_info_get(self.raw, &mut info) };
        self.check(code).map(|_| info)
    }

    pub fn stats(&mut self) -> Result<Stats, DeviceError> {
        let mut stats = Stats::default();
        let code = unsafe { hy_stats_get(self.raw, &mut stats) };
        self.check(code).map(|_| stats)
    }

    pub fn reset(&mut self) -> Result<u64, DeviceError> {
        let mut epoch = 0u64;
        let code = unsafe { hy_reset(self.raw, &mut epoch) };
        self.check(code).map(|_| epoch)
    }

    pub fn load_model(&mut self, model_id: &str, version: &str, path: &str) -> Result<(u32, u32), DeviceError> {
        let (m, v, p) = (cstring(model_id), cstring(version), cstring(path));
        let (mut handle, mut total) = (0u32, 0u32);
        let code = unsafe { hy_load_model(self.raw, m.as_ptr(), v.as_ptr(), p.as_ptr(), &mut handle, &mut total) };
        self.check(code).map(|_| (handle, total))
    }

    pub fn unload_model(&mut self, model: u32) -> Result<u32, DeviceError> {
        let mut total = 0u32;
        let code = unsafe { hy_unload_model(self.raw, model, &mut total) };
        self.check(code).map(|_| total)
    }

    pub fn load_lora(&mut self, model: u32, lora_id: &str, version: &str, path: &str) -> Result<u32, DeviceError> {
        let (l, v, p) = (cstring(lora_id), cstring(version), cstring(path));
        let mut handle = 0u32;
        let code = unsafe { hy_load_lora(self.raw, model, l.as_ptr(), v.as_ptr(), p.as_ptr(), &mut handle) };
        self.check(code).map(|_| handle)
    }

    pub fn unload_lora(&mut self, lora: u32) -> Result<(), DeviceError> {
        let code = unsafe { hy_unload_lora(self.raw, lora) };
        self.check(code)
    }

    pub fn alloc(&mut self, n: u32) -> Result<(Vec<u32>, u64), DeviceError> {
        if n == 0 {
            return Ok((Vec::new(), 0));
        }
        let mut blocks = vec![0u32; n as usize];
        let mut epoch = 0u64;
        let code = unsafe { hy_alloc(self.raw, n, blocks.as_mut_ptr(), &mut epoch) };
        self.check(code).map(|_| (blocks, epoch))
    }

    pub fn free(&mut self, blocks: &[u32], expect_epoch: u64) -> Result<(), DeviceError> {
        let code = unsafe { hy_free(self.raw, blocks.as_ptr(), blocks.len() as u32, expect_epoch) };
        self.check(code)
    }

    pub fn open_seq(&mut self, tag: &str, model: u32, lora: u32, temperature: f32, top_p: f32, seed: u64)
        -> Result<u64, DeviceError> {
        let t = cstring(tag);
        let mut seq = 0u64;
        let code = unsafe { hy_open_seq(self.raw, t.as_ptr(), model, lora, temperature, top_p, seed, &mut seq) };
        self.check(code).map(|_| seq)
    }

    pub fn close_seq(&mut self, seq: u64) -> Result<(), DeviceError> {
        let code = unsafe { hy_close_seq(self.raw, seq) };
        self.check(code)
    }

    /// Runs one Step over column vectors; returns the sampled token per entry.
    pub fn step(&mut self, batch: &StepBatch) -> Result<(Vec<u32>, u64), DeviceError> {
        let n = batch.seq.len();
        let mut tokens = vec![0u32; n];
        let mut t_step_ns = 0u64;
        let code = unsafe {
            hy_step(self.raw, n as u32, batch.seq.as_ptr(), batch.flags.as_ptr(), batch.pos.as_ptr(),
                    batch.n_in.as_ptr(), batch.keep.as_ptr(), batch.n_append.as_ptr(), batch.in_tokens.as_ptr(),
                    batch.in_tokens.len() as u32, batch.append_blocks.as_ptr(), batch.append_blocks.len() as u32,
                    tokens.as_mut_ptr(), &mut t_step_ns)
        };
        self.check(code).map(|_| (tokens, t_step_ns))
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        unsafe { hy_close(self.raw) }
    }
}

/// Column-wise Step input (simaccel.md Section 9.1).
#[derive(Default)]
pub struct StepBatch {
    pub seq: Vec<u64>,
    pub flags: Vec<u32>,
    pub pos: Vec<u32>,
    pub n_in: Vec<u32>,
    pub keep: Vec<u32>,
    pub n_append: Vec<u32>,
    pub in_tokens: Vec<u32>,
    pub append_blocks: Vec<u32>,
}

/// The libsimtok vocabulary handle; immutable and thread safe.
pub struct Tokenizer {
    raw: *mut c_void,
}

unsafe impl Send for Tokenizer {}
unsafe impl Sync for Tokenizer {}

impl Tokenizer {
    pub fn load(path: &str) -> Option<Tokenizer> {
        let p = cstring(path);
        let mut raw: *mut c_void = ptr::null_mut();
        let code = unsafe { simtok_load(p.as_ptr(), &mut raw) };
        if code != 0 || raw.is_null() {
            None
        } else {
            Some(Tokenizer { raw })
        }
    }

    pub fn fingerprint(&self) -> u64 {
        unsafe { simtok_vocab_fingerprint(self.raw) }
    }

    pub fn encode(&self, text: &[u8]) -> Vec<u32> {
        let mut out = vec![0u32; text.len() + 1];
        let n = unsafe { simtok_encode(self.raw, text.as_ptr(), text.len(), out.as_mut_ptr(), out.len()) };
        if n > out.len() {
            out = vec![0u32; n];
            unsafe { simtok_encode(self.raw, text.as_ptr(), text.len(), out.as_mut_ptr(), out.len()) };
        }
        out.truncate(n);
        out
    }

    pub fn stream(&self, stops: &[String]) -> TextStream {
        let raw = unsafe { simtok_stream_new(self.raw) };
        let pointers: Vec<*const u8> = stops.iter().map(|s| s.as_ptr()).collect();
        let lens: Vec<usize> = stops.iter().map(|s| s.len()).collect();
        if !stops.is_empty() {
            unsafe { simtok_stream_set_stops(raw, pointers.as_ptr(), lens.as_ptr(), stops.len()) };
        }
        TextStream { raw }
    }
}

impl Drop for Tokenizer {
    fn drop(&mut self) {
        unsafe { simtok_free(self.raw) }
    }
}

/// Incremental UTF-8 decoder with stop strings (tokenizer.md Section 6).
pub struct TextStream {
    raw: *mut c_void,
}

unsafe impl Send for TextStream {}

fn copy_out(p: *const u8, len: usize) -> String {
    if len == 0 || p.is_null() {
        return String::new();
    }
    let bytes = unsafe { std::slice::from_raw_parts(p, len) };
    String::from_utf8_lossy(bytes).into_owned()
}

impl TextStream {
    pub fn push(&mut self, token: u32) -> String {
        let mut len = 0usize;
        let p = unsafe { simtok_stream_push(self.raw, token, &mut len) };
        copy_out(p, len)
    }

    pub fn finish(&mut self) -> String {
        let mut len = 0usize;
        let p = unsafe { simtok_stream_finish(self.raw, &mut len) };
        copy_out(p, len)
    }

    pub fn stopped(&self) -> bool {
        unsafe { simtok_stream_stopped(self.raw) == 1 }
    }
}

impl Drop for TextStream {
    fn drop(&mut self) {
        unsafe { simtok_stream_free(self.raw) }
    }
}
