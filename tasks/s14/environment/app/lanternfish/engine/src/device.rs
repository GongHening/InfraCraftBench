// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Safe wrapper around the C bridge in `native/bridge.c`.
//!
//! The device is driven from the scheduler thread only; `Device` is created on that thread and
//! never moved, so it needs no `Send` implementation.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};

#[repr(C)]
pub struct RawEngine {
    _private: [u8; 0],
}

#[repr(C)]
pub struct RawText {
    _private: [u8; 0],
}

extern "C" {
    fn lfb_open(
        socket: *const c_char,
        model_id: *const c_char,
        version: *const c_char,
        path: *const c_char,
        merges: *const c_char,
        err: *mut c_char,
        errcap: usize,
    ) -> *mut RawEngine;
    fn lfb_param(e: *const RawEngine, which: u32) -> u32;
    fn lfb_epoch(e: *const RawEngine) -> u64;
    fn lfb_definite(code: c_int) -> c_int;
    fn lfb_last_error(e: *const RawEngine) -> *const c_char;
    fn lfb_tokenize(
        e: *mut RawEngine,
        roles: *const *const c_char,
        contents: *const *const u8,
        lens: *const usize,
        n: usize,
        out: *mut u32,
        cap: usize,
        n_out: *mut usize,
    ) -> c_int;
    fn lfb_alloc(e: *mut RawEngine, n: u32, blocks: *mut u32) -> c_int;
    fn lfb_free(e: *mut RawEngine, blocks: *const u32, n: u32) -> c_int;
    fn lfb_open_seq(e: *mut RawEngine, tag: *const c_char, temperature: f32, top_p: f32, seed: u64, seq: *mut u64) -> c_int;
    fn lfb_close_seq(e: *mut RawEngine, seq: u64) -> c_int;
    fn lfb_step(
        e: *mut RawEngine,
        n: u32,
        seqs: *const u64,
        flags: *const u32,
        pos: *const u32,
        n_in: *const u32,
        keep: *const u32,
        n_append: *const u32,
        in_tokens: *const u32,
        n_in_tokens: u32,
        append_blocks: *const u32,
        n_append_blocks: u32,
        out_tokens: *mut u32,
    ) -> c_int;
    fn lfb_reset(e: *mut RawEngine) -> c_int;
    fn lfb_text_new(e: *mut RawEngine) -> *mut RawText;
    fn lfb_text_push(t: *mut RawText, token: u32, finish: c_int, out: *mut u8, cap: usize) -> usize;
    fn lfb_text_free(t: *mut RawText);
}

pub const PREFILL: u32 = 1;
pub const NO_SAMPLE: u32 = 2;

#[derive(Debug, Clone)]
pub struct DeviceError {
    pub code: i32,
    pub definite: bool,
    pub message: String,
}

impl DeviceError {
    pub fn client(message: &str) -> DeviceError {
        DeviceError { code: 105, definite: true, message: message.to_string() }
    }

    pub fn is_out_of_memory(&self) -> bool {
        self.code == 4
    }
}

pub struct Device {
    raw: *mut RawEngine,
    pub max_batch: u32,
    pub max_step_tokens: u32,
    pub max_context: u32,
    pub eos: u32,
    pub block_tokens: u32,
    pub kv_blocks_total: u32,
    pub max_open_seqs: u32,
}

/// Column-wise Step input, mirroring `sa_step_in`.
pub struct StepBatch {
    pub seqs: Vec<u64>,
    pub flags: Vec<u32>,
    pub pos: Vec<u32>,
    pub n_in: Vec<u32>,
    pub keep: Vec<u32>,
    pub n_append: Vec<u32>,
    pub tokens: Vec<u32>,
    pub blocks: Vec<u32>,
}

impl StepBatch {
    pub fn new() -> StepBatch {
        StepBatch {
            seqs: Vec::new(),
            flags: Vec::new(),
            pos: Vec::new(),
            n_in: Vec::new(),
            keep: Vec::new(),
            n_append: Vec::new(),
            tokens: Vec::new(),
            blocks: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.seqs.len()
    }

    pub fn input_tokens(&self) -> usize {
        self.tokens.len()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn push(&mut self, seq: u64, flags: u32, pos: u32, input: &[u32], keep: u32, append: &[u32]) {
        self.seqs.push(seq);
        self.flags.push(flags);
        self.pos.push(pos);
        self.n_in.push(input.len() as u32);
        self.keep.push(keep);
        self.n_append.push(append.len() as u32);
        self.tokens.extend_from_slice(input);
        self.blocks.extend_from_slice(append);
    }
}

fn cstring(value: &str) -> Result<CString, String> {
    CString::new(value).map_err(|_| format!("NUL byte in {:?}", value))
}

impl Device {
    pub fn open(socket: &str, model_id: &str, version: &str, path: &str, merges: &str) -> Result<Device, String> {
        let socket_c = cstring(socket)?;
        let model_c = cstring(model_id)?;
        let version_c = cstring(version)?;
        let path_c = cstring(path)?;
        let merges_c = cstring(merges)?;
        let mut err: Vec<c_char> = vec![0; 512];
        let raw = unsafe {
            lfb_open(
                socket_c.as_ptr(),
                model_c.as_ptr(),
                version_c.as_ptr(),
                path_c.as_ptr(),
                merges_c.as_ptr(),
                err.as_mut_ptr(),
                err.len(),
            )
        };
        if raw.is_null() {
            let message = unsafe { CStr::from_ptr(err.as_ptr()) }.to_string_lossy().into_owned();
            return Err(message);
        }
        let param = |which: u32| unsafe { lfb_param(raw, which) };
        Ok(Device {
            raw,
            max_batch: param(0),
            max_step_tokens: param(1),
            max_context: param(2),
            eos: param(3),
            block_tokens: param(4),
            kv_blocks_total: param(5),
            max_open_seqs: param(6),
        })
    }

    fn error(&self, code: c_int) -> DeviceError {
        let message = unsafe { CStr::from_ptr(lfb_last_error(self.raw)) }.to_string_lossy().into_owned();
        let definite = unsafe { lfb_definite(code) } == 1;
        DeviceError { code, definite, message }
    }

    pub fn epoch(&self) -> u64 {
        unsafe { lfb_epoch(self.raw) }
    }

    /// Applies the chat template and tokenizes; `capacity` bounds the prompt length.
    pub fn tokenize(&mut self, messages: &[(String, String)], capacity: usize) -> Result<Vec<u32>, DeviceError> {
        let mut roles = Vec::with_capacity(messages.len());
        for (role, _) in messages {
            match CString::new(role.as_str()) {
                Ok(value) => roles.push(value),
                Err(_) => return Err(DeviceError::client("role contains NUL")),
            }
        }
        let role_ptrs: Vec<*const c_char> = roles.iter().map(|r| r.as_ptr()).collect();
        let content_ptrs: Vec<*const u8> = messages.iter().map(|(_, content)| content.as_ptr()).collect();
        let lens: Vec<usize> = messages.iter().map(|(_, content)| content.len()).collect();
        let mut out = vec![0u32; capacity.max(1)];
        let mut n_out: usize = 0;
        let rc = unsafe {
            lfb_tokenize(
                self.raw,
                role_ptrs.as_ptr(),
                content_ptrs.as_ptr(),
                lens.as_ptr(),
                messages.len(),
                out.as_mut_ptr(),
                out.len(),
                &mut n_out,
            )
        };
        if rc != 0 {
            return Err(self.error(rc));
        }
        if n_out > out.len() {
            return Err(DeviceError { code: 1, definite: true, message: format!("prompt of {} tokens exceeds the context", n_out) });
        }
        out.truncate(n_out);
        Ok(out)
    }

    pub fn alloc(&mut self, n: u32) -> Result<Vec<u32>, DeviceError> {
        let mut blocks = vec![0u32; n as usize];
        if n == 0 {
            return Ok(blocks);
        }
        let rc = unsafe { lfb_alloc(self.raw, n, blocks.as_mut_ptr()) };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(blocks)
    }

    pub fn free(&mut self, blocks: &[u32]) -> Result<(), DeviceError> {
        if blocks.is_empty() {
            return Ok(());
        }
        let rc = unsafe { lfb_free(self.raw, blocks.as_ptr(), blocks.len() as u32) };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(())
    }

    pub fn open_seq(&mut self, tag: &str, temperature: f32, top_p: f32, seed: u64) -> Result<u64, DeviceError> {
        let tag_c = match CString::new(tag) {
            Ok(value) => value,
            Err(_) => return Err(DeviceError::client("tag contains NUL")),
        };
        let mut seq: u64 = 0;
        let rc = unsafe { lfb_open_seq(self.raw, tag_c.as_ptr(), temperature, top_p, seed, &mut seq) };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(seq)
    }

    pub fn close_seq(&mut self, seq: u64) -> Result<(), DeviceError> {
        let rc = unsafe { lfb_close_seq(self.raw, seq) };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(())
    }

    pub fn step(&mut self, batch: &StepBatch) -> Result<Vec<u32>, DeviceError> {
        let mut out = vec![0u32; batch.len()];
        let rc = unsafe {
            lfb_step(
                self.raw,
                batch.len() as u32,
                batch.seqs.as_ptr(),
                batch.flags.as_ptr(),
                batch.pos.as_ptr(),
                batch.n_in.as_ptr(),
                batch.keep.as_ptr(),
                batch.n_append.as_ptr(),
                batch.tokens.as_ptr(),
                batch.tokens.len() as u32,
                batch.blocks.as_ptr(),
                batch.blocks.len() as u32,
                out.as_mut_ptr(),
            )
        };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(out)
    }

    pub fn reset(&mut self) -> Result<(), DeviceError> {
        let rc = unsafe { lfb_reset(self.raw) };
        if rc != 0 {
            return Err(self.error(rc));
        }
        Ok(())
    }

    pub fn text_stream(&mut self) -> Result<TextStream, DeviceError> {
        let raw = unsafe { lfb_text_new(self.raw) };
        if raw.is_null() {
            return Err(DeviceError::client("cannot create a text stream"));
        }
        Ok(TextStream { raw, buffer: vec![0u8; 65536] })
    }
}

/// Incremental UTF-8 text of one sequence (simtok streaming rules).
pub struct TextStream {
    raw: *mut RawText,
    buffer: Vec<u8>,
}

impl TextStream {
    pub fn push(&mut self, token: u32, finish: bool) -> Result<String, DeviceError> {
        let n = unsafe {
            lfb_text_push(self.raw, token, if finish { 1 } else { 0 }, self.buffer.as_mut_ptr(), self.buffer.len())
        };
        if n > self.buffer.len() {
            return Err(DeviceError::client("token text larger than the stream buffer"));
        }
        Ok(String::from_utf8_lossy(&self.buffer[..n]).into_owned())
    }
}

impl Drop for TextStream {
    fn drop(&mut self) {
        unsafe { lfb_text_free(self.raw) }
    }
}
