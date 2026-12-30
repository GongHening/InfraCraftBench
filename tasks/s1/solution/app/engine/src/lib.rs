// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Storage bridge between the Go service and RocksDB, which owns WAL recovery and atomic batches.
//! interfaces/storage.h is the contract of these functions.
use std::ffi::{c_char, c_int, c_uchar, c_void, CStr};
use std::ptr;
use std::slice;

/// A page ends after this many bytes, even if the caller wants more rows.
const PAGE_BYTES: usize = 1024 * 1024;

#[link(name = "rocksdb")]
extern "C" {
    fn rocksdb_options_create() -> *mut c_void;
    fn rocksdb_options_destroy(o: *mut c_void);
    fn rocksdb_options_set_create_if_missing(o: *mut c_void, yes: c_uchar);
    fn rocksdb_options_set_use_direct_reads(o: *mut c_void, yes: c_uchar);
    fn rocksdb_options_set_use_direct_io_for_flush_and_compaction(o: *mut c_void, yes: c_uchar);
    fn rocksdb_options_set_max_open_files(o: *mut c_void, n: c_int);
    fn rocksdb_options_set_write_buffer_size(o: *mut c_void, n: usize);
    fn rocksdb_open(o: *const c_void, path: *const c_char, error: *mut *mut c_char) -> *mut c_void;
    fn rocksdb_close(db: *mut c_void);
    fn rocksdb_readoptions_create() -> *mut c_void;
    fn rocksdb_readoptions_destroy(o: *mut c_void);
    fn rocksdb_readoptions_set_fill_cache(o: *mut c_void, yes: c_uchar);
    fn rocksdb_writeoptions_create() -> *mut c_void;
    fn rocksdb_writeoptions_destroy(o: *mut c_void);
    fn rocksdb_writeoptions_set_sync(o: *mut c_void, yes: c_uchar);
    fn rocksdb_get(db: *mut c_void, ro: *const c_void, key: *const c_char,
        klen: usize, vlen: *mut usize, error: *mut *mut c_char) -> *mut c_char;
    fn rocksdb_writebatch_create() -> *mut c_void;
    fn rocksdb_writebatch_destroy(batch: *mut c_void);
    fn rocksdb_writebatch_put(batch: *mut c_void, key: *const c_char, klen: usize,
        val: *const c_char, vlen: usize);
    fn rocksdb_writebatch_delete(batch: *mut c_void, key: *const c_char, klen: usize);
    fn rocksdb_write(db: *mut c_void, wo: *const c_void, batch: *mut c_void, error: *mut *mut c_char);
    fn rocksdb_create_iterator(db: *mut c_void, ro: *const c_void) -> *mut c_void;
    fn rocksdb_iter_destroy(iter: *mut c_void);
    fn rocksdb_iter_seek(iter: *mut c_void, key: *const c_char, klen: usize);
    fn rocksdb_iter_valid(iter: *const c_void) -> c_uchar;
    fn rocksdb_iter_key(iter: *const c_void, len: *mut usize) -> *const c_char;
    fn rocksdb_iter_value(iter: *const c_void, len: *mut usize) -> *const c_char;
    fn rocksdb_iter_next(iter: *mut c_void);
    fn rocksdb_iter_get_error(iter: *const c_void, error: *mut *mut c_char);
    fn rocksdb_free(p: *mut c_void);
}

struct Engine {
    db: *mut c_void,
    read: *mut c_void,
    write: *mut c_void,
}

/// Frees an error message and reports whether there was one.
unsafe fn failed(err: *mut c_char) -> bool {
    if err.is_null() {
        return false;
    }
    rocksdb_free(err.cast());
    true
}

/// Hands a buffer to the caller, who returns it with s1_free. An empty one becomes a null pointer.
/// Rust would use the address 1 for it, and the Go runtime aborts when it finds that on a stack.
unsafe fn output(bytes: Vec<u8>, out: *mut *mut u8, len: *mut usize) {
    *len = bytes.len();
    *out = if bytes.is_empty() {
        ptr::null_mut()
    } else {
        Box::into_raw(bytes.into_boxed_slice()) as *mut u8
    };
}

#[no_mangle]
pub unsafe extern "C" fn s1_open(path: *const c_char, error: *mut c_char, cap: usize) -> *mut c_void {
    let opts = rocksdb_options_create();
    rocksdb_options_set_create_if_missing(opts, 1);
    rocksdb_options_set_max_open_files(opts, 768);
    let direct = if std::env::var("S1_VIRTUAL_FILE_IO").as_deref() == Ok("1") { 0 } else { 1 };
    rocksdb_options_set_use_direct_reads(opts, direct);
    rocksdb_options_set_use_direct_io_for_flush_and_compaction(opts, direct);
    rocksdb_options_set_write_buffer_size(opts, 32 * 1024 * 1024);
    let mut err = ptr::null_mut();
    let db = rocksdb_open(opts, path, &mut err);
    rocksdb_options_destroy(opts);
    if !err.is_null() {
        if cap > 0 {
            let msg = CStr::from_ptr(err).to_bytes();
            let n = msg.len().min(cap - 1);
            ptr::copy_nonoverlapping(msg.as_ptr(), error.cast(), n);
            *error.add(n) = 0;
        }
        rocksdb_free(err.cast());
        return ptr::null_mut();
    }
    let read = rocksdb_readoptions_create();
    // The working set is far larger than the block cache. Large values would only push out the rest.
    rocksdb_readoptions_set_fill_cache(read, 0);
    let write = rocksdb_writeoptions_create();
    rocksdb_writeoptions_set_sync(write, 1);
    Box::into_raw(Box::new(Engine { db, read, write })).cast()
}

#[no_mangle]
pub unsafe extern "C" fn s1_close(handle: *mut c_void) {
    let engine = Box::from_raw(handle as *mut Engine);
    rocksdb_readoptions_destroy(engine.read);
    rocksdb_writeoptions_destroy(engine.write);
    rocksdb_close(engine.db);
}

#[no_mangle]
pub unsafe extern "C" fn s1_get(handle: *mut c_void, key: *const u8, klen: usize,
    out: *mut *mut u8, len: *mut usize) -> c_int {
    let engine = &*(handle as *const Engine);
    let mut err = ptr::null_mut();
    let mut n = 0;
    let value = rocksdb_get(engine.db, engine.read, key.cast(), klen, &mut n, &mut err);
    if failed(err) {
        return -1;
    }
    if value.is_null() {
        return 1;
    }
    output(slice::from_raw_parts(value.cast(), n).to_vec(), out, len);
    rocksdb_free(value.cast());
    0
}

#[no_mangle]
pub unsafe extern "C" fn s1_batch() -> *mut c_void {
    rocksdb_writebatch_create()
}

#[no_mangle]
pub unsafe extern "C" fn s1_batch_put(batch: *mut c_void, key: *const u8, klen: usize,
    value: *const u8, vlen: usize) {
    rocksdb_writebatch_put(batch, key.cast(), klen, value.cast(), vlen);
}

#[no_mangle]
pub unsafe extern "C" fn s1_batch_delete(batch: *mut c_void, key: *const u8, klen: usize) {
    rocksdb_writebatch_delete(batch, key.cast(), klen);
}

#[no_mangle]
pub unsafe extern "C" fn s1_write(handle: *mut c_void, batch: *mut c_void) -> c_int {
    let engine = &*(handle as *const Engine);
    let mut err = ptr::null_mut();
    rocksdb_write(engine.db, engine.write, batch, &mut err);
    rocksdb_writebatch_destroy(batch);
    if failed(err) { -1 } else { 0 }
}

#[no_mangle]
pub unsafe extern "C" fn s1_scan_page(handle: *mut c_void, prefix: *const u8, plen: usize,
    after: *const u8, alen: usize, limit: usize, out: *mut *mut u8, len: *mut usize) -> c_int {
    let engine = &*(handle as *const Engine);
    let wanted = slice::from_raw_parts(prefix, plen);
    let cursor = if alen == 0 { &[][..] } else { slice::from_raw_parts(after, alen) };
    let start = if cursor.is_empty() { wanted } else { cursor };
    let iter = rocksdb_create_iterator(engine.db, engine.read);
    rocksdb_iter_seek(iter, start.as_ptr().cast(), start.len());
    let mut buffer = Vec::new();
    let mut rows = 0;
    while rocksdb_iter_valid(iter) != 0 && rows < limit && buffer.len() < PAGE_BYTES {
        let mut kl = 0;
        let kp = rocksdb_iter_key(iter, &mut kl);
        let key = slice::from_raw_parts(kp.cast::<u8>(), kl);
        if !key.starts_with(wanted) {
            break;
        }
        if key != cursor {
            let mut vl = 0;
            let vp = rocksdb_iter_value(iter, &mut vl);
            buffer.extend_from_slice(&(kl as u32).to_be_bytes());
            buffer.extend_from_slice(&(vl as u32).to_be_bytes());
            buffer.extend_from_slice(key);
            buffer.extend_from_slice(slice::from_raw_parts(vp.cast::<u8>(), vl));
            rows += 1;
        }
        rocksdb_iter_next(iter);
    }
    let mut err = ptr::null_mut();
    rocksdb_iter_get_error(iter, &mut err);
    rocksdb_iter_destroy(iter);
    if failed(err) {
        return -1;
    }
    output(buffer, out, len);
    0
}

#[no_mangle]
pub unsafe extern "C" fn s1_free(value: *mut u8, len: usize) {
    if !value.is_null() {
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(value, len)));
    }
}
