// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Safe wrapper over native/bridge.c. One Device is owned by the scheduler thread.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};

pub const ERR_NOT_FOUND: i32 = 2;
pub const ERR_FAILED_PRECONDITION: i32 = 3;
pub const ERR_OUT_OF_MEMORY: i32 = 4;
pub const ERR_LIMIT_EXCEEDED: i32 = 5;
pub const ERR_BUSY: i32 = 6;
pub const ERR_DEVICE_ERROR: i32 = 7;
pub const ERR_ABORTED: i32 = 8;

pub const REASON_UNKNOWN_SEQ: i32 = 30;
pub const REASON_MODEL_FILES: i32 = 32;
pub const REASON_NO_FREE_BLOCKS: i32 = 36;
pub const REASON_NO_FREE_SLOT: i32 = 46;
pub const REASON_LORA_IN_USE: i32 = 47;
pub const REASON_UNKNOWN_LORA: i32 = 48;
pub const REASON_BAD_LORA: i32 = 49;
pub const REASON_BAD_WEIGHTS: i32 = 50;

pub const STEP_PREFILL: u32 = 1;
pub const STEP_NO_SAMPLE: u32 = 2;

/// Mirror of jn_limits in native/bridge.h (same field order, repr(C)).
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct Limits {
    pub max_batch: u32,
    pub max_step_tokens: u32,
    pub max_context: u32,
    pub eos_token: u32,
    pub block_tokens: u32,
    pub max_loras: u32,
    pub n_available_loras: u32,
    pub n_available_listed: u32,
    pub c0_ns: f64,
    pub c1_ns: f64,
    pub c2_ns: f64,
    pub c3_ns: f64,
    pub c4_ns: f64,
    pub c5_ns: f64,
    pub lora_load_time_ns: u64,
    pub hbm_bytes: u64,
    pub kv_block_bytes: u64,
    pub kv_blocks_total: u32,
    pub reserved: u32,
}

/// Mirror of jn_entry.
#[repr(C)]
pub struct Entry {
    pub seq: *mut c_void,
    pub input: *const u32,
    pub n_input: u32,
    pub position: u32,
    pub flags: u32,
}

extern "C" {
    fn jn_open(socket: *const c_char, model_dir: *const c_char, model_version: *const c_char,
               err: *mut c_char, err_cap: usize) -> *mut c_void;
    fn jn_close(engine: *mut c_void);
    fn jn_limits_get(engine: *mut c_void, out: *mut Limits) -> c_int;
    fn jn_available_lora(engine: *mut c_void, index: u32, lora_id: *mut c_char, version: *mut c_char,
                         cap: usize) -> c_int;
    fn jn_loaded_loras(engine: *mut c_void, handles: *mut u32, releases: *mut c_char, cap: u32,
                       n: *mut u32) -> c_int;
    fn jn_load_lora(engine: *mut c_void, lora_id: *const c_char, version: *const c_char,
                    path: *const c_char, handle: *mut u32, already: *mut i32, slots_free: *mut u32,
                    reason: *mut i32) -> c_int;
    fn jn_unload_lora(engine: *mut c_void, handle: u32, slots_free: *mut u32, reason: *mut i32) -> c_int;
    fn jn_tokenize(engine: *mut c_void, roles: *const *const c_char, contents: *const *const c_char,
                   lengths: *const usize, n: usize, out: *mut u32, cap: usize, len: *mut usize) -> c_int;
    fn jn_begin(engine: *mut c_void, tag: *const c_char, lora: u32, tokens: u32, temperature: f32,
                top_p: f32, seed: u64, out: *mut *mut c_void, reason: *mut i32) -> c_int;
    fn jn_park(engine: *mut c_void, seq: *mut c_void) -> c_int;
    fn jn_resume(engine: *mut c_void, seq: *mut c_void, tag: *const c_char, lora: u32,
                 temperature: f32, top_p: f32, seed: u64) -> c_int;
    fn jn_step(engine: *mut c_void, entries: *const Entry, n: u32, tokens: *mut u32,
               charged_ns: *mut u64, reason: *mut i32) -> c_int;
    fn jn_text(seq: *mut c_void, token: u32, finish: c_int, out: *mut u8, cap: usize) -> usize;
    fn jn_end(engine: *mut c_void, seq: *mut c_void);
    fn jn_reset(engine: *mut c_void, epoch: *mut u64) -> c_int;
    fn jn_epoch(engine: *mut c_void, epoch: *mut u64, state: *mut i32) -> c_int;
    fn jn_last_error(engine: *mut c_void) -> *const c_char;
    fn jn_definite(status: c_int) -> c_int;
}

const RELEASE_MAX: usize = 64;
const MAX_LOADED: usize = 16;

#[derive(Clone, Debug)]
pub struct DeviceError {
    pub code: i32,
    pub reason: i32,
    pub message: String,
}

impl DeviceError {
    /// The call had no effect on the device (simaccel.h, "Definite").
    pub fn definite(&self) -> bool {
        unsafe { jn_definite(self.code) == 1 }
    }
}

/// An open device sequence together with its KV blocks and text decoder.
pub struct Seq(pub *mut c_void);

unsafe impl Send for Seq {}

pub struct Device {
    raw: *mut c_void,
    pub limits: Limits,
}

unsafe impl Send for Device {}

fn cstring(text: &str) -> CString {
    CString::new(text.replace('\0', "")).expect("interior NUL bytes were removed")
}

fn c_text(pointer: *const c_char) -> String {
    if pointer.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(pointer) }.to_string_lossy().into_owned()
}

impl Device {
    /// Connects, resets the device and loads the base model from its weights directory.
    pub fn open(socket: &str, model_dir: &str, model_version: &str) -> Result<Device, String> {
        let socket = cstring(socket);
        let directory = cstring(model_dir);
        let version = cstring(model_version);
        let mut err = vec![0 as c_char; 512];
        let raw = unsafe {
            jn_open(socket.as_ptr(), directory.as_ptr(), version.as_ptr(), err.as_mut_ptr(), err.len())
        };
        if raw.is_null() {
            return Err(c_text(err.as_ptr()));
        }
        let mut limits = Limits::default();
        unsafe {
            jn_limits_get(raw, &mut limits);
        }
        Ok(Device { raw, limits })
    }

    fn error(&self, code: c_int, reason: i32) -> DeviceError {
        let message = c_text(unsafe { jn_last_error(self.raw) });
        DeviceError { code, reason, message }
    }

    /// Adapter releases the device can load, as `<lora_id>-<version>`.
    pub fn available_releases(&self) -> Vec<String> {
        let mut out = Vec::new();
        for index in 0..self.limits.n_available_listed {
            let mut id_buffer = vec![0 as c_char; RELEASE_MAX];
            let mut version_buffer = vec![0 as c_char; RELEASE_MAX];
            let rc = unsafe {
                jn_available_lora(self.raw, index, id_buffer.as_mut_ptr(), version_buffer.as_mut_ptr(), RELEASE_MAX)
            };
            if rc == 0 {
                out.push(format!("{}-{}", c_text(id_buffer.as_ptr()), c_text(version_buffer.as_ptr())));
            }
        }
        out
    }

    /// A truncated device catalog cannot prove absence; LoadLoRA then decides.
    pub fn may_offer_release(&self, release: &str) -> bool {
        self.limits.n_available_loras > self.limits.n_available_listed
            || self.available_releases().iter().any(|offered| offered == release)
    }

    /// Adapters loaded on the device now: (handle, release).
    pub fn loaded(&mut self) -> Result<Vec<(u32, String)>, DeviceError> {
        let mut handles = [0u32; MAX_LOADED];
        let mut names = vec![0 as c_char; MAX_LOADED * RELEASE_MAX];
        let mut count = 0u32;
        let rc = unsafe {
            jn_loaded_loras(self.raw, handles.as_mut_ptr(), names.as_mut_ptr(), MAX_LOADED as u32, &mut count)
        };
        if rc != 0 {
            return Err(self.error(rc, 0));
        }
        let mut out = Vec::new();
        for i in 0..(count as usize) {
            let name = c_text(unsafe { names.as_ptr().add(i * RELEASE_MAX) });
            out.push((handles[i], name));
        }
        Ok(out)
    }

    /// LoadLoRA. Returns (handle, already loaded, free slots).
    pub fn load_lora(&mut self, lora_id: &str, version: &str, path: &str) -> Result<(u32, bool, u32), DeviceError> {
        let id = cstring(lora_id);
        let ver = cstring(version);
        let dir = cstring(path);
        let mut handle = 0u32;
        let mut already = 0i32;
        let mut free = 0u32;
        let mut reason = 0i32;
        let rc = unsafe {
            jn_load_lora(self.raw, id.as_ptr(), ver.as_ptr(), dir.as_ptr(), &mut handle, &mut already, &mut free, &mut reason)
        };
        if rc != 0 {
            return Err(self.error(rc, reason));
        }
        Ok((handle, already != 0, free))
    }

    pub fn unload_lora(&mut self, handle: u32) -> Result<u32, DeviceError> {
        let mut free = 0u32;
        let mut reason = 0i32;
        let rc = unsafe { jn_unload_lora(self.raw, handle, &mut free, &mut reason) };
        if rc != 0 {
            return Err(self.error(rc, reason));
        }
        Ok(free)
    }

    pub fn tokenize(&mut self, messages: &[(String, String)], capacity: usize) -> Result<Vec<u32>, String> {
        let roles: Vec<CString> = messages.iter().map(|(role, _)| cstring(role)).collect();
        let contents: Vec<CString> = messages.iter().map(|(_, content)| cstring(content)).collect();
        let role_pointers: Vec<*const c_char> = roles.iter().map(|role| role.as_ptr()).collect();
        let content_pointers: Vec<*const c_char> = contents.iter().map(|content| content.as_ptr()).collect();
        let lengths: Vec<usize> = contents.iter().map(|content| content.as_bytes().len()).collect();
        let mut out = vec![0u32; capacity];
        let mut length = 0usize;
        let rc = unsafe {
            jn_tokenize(self.raw, role_pointers.as_ptr(), content_pointers.as_ptr(), lengths.as_ptr(),
                        messages.len(), out.as_mut_ptr(), out.len(), &mut length)
        };
        if rc != 0 {
            return Err(format!("tokenizer status {}", rc));
        }
        out.truncate(length);
        Ok(out)
    }

    /// Allocates blocks for `tokens` positions and opens a sequence bound to `lora` (0: none).
    pub fn begin(&mut self, tag: &str, lora: u32, tokens: u32, temperature: f32, top_p: f32,
                 seed: u64) -> Result<Seq, DeviceError> {
        let tag = cstring(tag);
        let mut out: *mut c_void = std::ptr::null_mut();
        let mut reason = 0i32;
        let rc = unsafe {
            jn_begin(self.raw, tag.as_ptr(), lora, tokens, temperature, top_p, seed, &mut out, &mut reason)
        };
        if rc != 0 {
            return Err(self.error(rc, reason));
        }
        Ok(Seq(out))
    }

    pub fn park(&mut self, seq: &mut Seq) -> Result<(), DeviceError> {
        let rc = unsafe { jn_park(self.raw, seq.0) };
        if rc == 0 { Ok(()) } else { Err(self.error(rc, 0)) }
    }

    pub fn resume(&mut self, seq: &mut Seq, tag: &str, lora: u32, temperature: f32,
                  top_p: f32, seed: u64) -> Result<(), DeviceError> {
        let tag = cstring(tag);
        let rc = unsafe { jn_resume(self.raw, seq.0, tag.as_ptr(), lora, temperature, top_p, seed) };
        if rc == 0 { Ok(()) } else { Err(self.error(rc, 0)) }
    }

    /// One Step; returns the device time charged.
    pub fn step(&mut self, entries: &[Entry], tokens: &mut [u32]) -> Result<u64, DeviceError> {
        let mut charged = 0u64;
        let mut reason = 0i32;
        let rc = unsafe {
            jn_step(self.raw, entries.as_ptr(), entries.len() as u32, tokens.as_mut_ptr(), &mut charged, &mut reason)
        };
        if rc != 0 {
            return Err(self.error(rc, reason));
        }
        Ok(charged)
    }

    /// Text released by `token` for the sequence's stream decoder (held-back bytes included when
    /// `finish` is set).
    pub fn text(&self, seq: &Seq, token: u32, finish: bool) -> String {
        let mut buffer = vec![0u8; 4096];
        let length = unsafe { jn_text(seq.0, token, finish as c_int, buffer.as_mut_ptr(), buffer.len()) };
        if length > buffer.len() {
            return String::new();
        }
        String::from_utf8_lossy(&buffer[..length]).into_owned()
    }

    /// CloseSeq and FreeBlocks.
    pub fn end(&mut self, seq: Seq) {
        unsafe { jn_end(self.raw, seq.0) }
    }

    pub fn reset(&mut self) -> Result<u64, DeviceError> {
        let mut epoch = 0u64;
        let rc = unsafe { jn_reset(self.raw, &mut epoch) };
        if rc != 0 {
            return Err(self.error(rc, 0));
        }
        Ok(epoch)
    }

    /// (epoch, state) from GetStats.
    pub fn epoch(&mut self) -> Result<(u64, i32), DeviceError> {
        let mut epoch = 0u64;
        let mut state = 0i32;
        let rc = unsafe { jn_epoch(self.raw, &mut epoch, &mut state) };
        if rc != 0 {
            return Err(self.error(rc, 0));
        }
        Ok((epoch, state))
    }
}

impl Drop for Device {
    fn drop(&mut self) {
        unsafe { jn_close(self.raw) }
    }
}
