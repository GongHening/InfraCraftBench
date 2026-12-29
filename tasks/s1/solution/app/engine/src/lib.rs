// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Harborstone v0 storage bridge. RocksDB owns WAL recovery and atomic batches.
//! This library intentionally exposes cumulative timing, inherited from v0's
//! dashboard API. A slow device is not represented in the heartbeat path.
use std::ffi::{c_char, c_int, c_uchar, c_void, CStr};
use std::ptr;
use std::slice;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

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
    calls: [AtomicU64; 3],
    elapsed: [AtomicU64; 3],
}

impl Engine {
    fn record(&self, op: usize, start: Instant) {
        self.calls[op].fetch_add(1, Ordering::Relaxed);
        self.elapsed[op].fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

unsafe fn release_error(err: *mut c_char) -> bool {
    if err.is_null() { false } else { rocksdb_free(err.cast()); true }
}

unsafe fn output(bytes: Vec<u8>, out: *mut *mut u8, len: *mut usize) {
    let boxed = bytes.into_boxed_slice();
    *len = boxed.len();
    *out = Box::into_raw(boxed) as *mut u8;
}

#[no_mangle]
pub unsafe extern "C" fn s1_open(path: *const c_char, error: *mut c_char, cap: usize) -> *mut c_void {
    if path.is_null() { return ptr::null_mut(); }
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
        if !error.is_null() && cap > 0 {
            let msg = CStr::from_ptr(err).to_bytes();
            let n = msg.len().min(cap - 1);
            ptr::copy_nonoverlapping(msg.as_ptr(), error.cast(), n);
            *error.add(n) = 0;
        }
        release_error(err);
        if !db.is_null() { rocksdb_close(db); }
        return ptr::null_mut();
    }
    let read = rocksdb_readoptions_create();
    // Large trace reads are deliberately not promoted into the block cache.
    rocksdb_readoptions_set_fill_cache(read, 0);
    let write = rocksdb_writeoptions_create();
    rocksdb_writeoptions_set_sync(write, 1);
    Box::into_raw(Box::new(Engine {
        db, read, write,
        calls: std::array::from_fn(|_| AtomicU64::new(0)),
        elapsed: std::array::from_fn(|_| AtomicU64::new(0)),
    })).cast()
}

#[no_mangle]
pub unsafe extern "C" fn s1_close(handle: *mut c_void) {
    if handle.is_null() { return; }
    let engine = Box::from_raw(handle as *mut Engine);
    rocksdb_readoptions_destroy(engine.read);
    rocksdb_writeoptions_destroy(engine.write);
    rocksdb_close(engine.db);
}

#[no_mangle]
pub unsafe extern "C" fn s1_get(handle: *mut c_void, key: *const u8, klen: usize,
    out: *mut *mut u8, len: *mut usize) -> c_int {
    if handle.is_null() || key.is_null() || out.is_null() || len.is_null() { return -1; }
    let engine = &*(handle as *mut Engine);
    let start = Instant::now();
    let mut err = ptr::null_mut();
    let mut n = 0;
    let value = rocksdb_get(engine.db, engine.read, key.cast(), klen, &mut n, &mut err);
    engine.record(0, start);
    if release_error(err) { return -1; }
    if value.is_null() { *out = ptr::null_mut(); *len = 0; return 1; }
    output(slice::from_raw_parts(value.cast(), n).to_vec(), out, len);
    rocksdb_free(value.cast());
    0
}

#[no_mangle]
pub unsafe extern "C" fn s1_put_pair(handle: *mut c_void, key: *const u8, klen: usize,
    value: *const u8, vlen: usize, skey: *const u8, sklen: usize,
    svalue: *const u8, svlen: usize) -> c_int {
    if handle.is_null() || key.is_null() || value.is_null() { return -1; }
    let engine = &*(handle as *mut Engine);
    let batch = rocksdb_writebatch_create();
    rocksdb_writebatch_put(batch, key.cast(), klen, value.cast(), vlen);
    if sklen > 0 {
        if skey.is_null() || svalue.is_null() { rocksdb_writebatch_destroy(batch); return -1; }
        rocksdb_writebatch_put(batch, skey.cast(), sklen, svalue.cast(), svlen);
    }
    let start = Instant::now();
    let mut err = ptr::null_mut();
    rocksdb_write(engine.db, engine.write, batch, &mut err);
    engine.record(1, start);
    rocksdb_writebatch_destroy(batch);
    if release_error(err) { -1 } else { 0 }
}

#[no_mangle]
pub unsafe extern "C" fn s1_scan(handle: *mut c_void, prefix: *const u8, plen: usize,
    out: *mut *mut u8, len: *mut usize) -> c_int {
    if handle.is_null() || prefix.is_null() || out.is_null() || len.is_null() { return -1; }
    let e = &*(handle as *mut Engine);
    let wanted = slice::from_raw_parts(prefix, plen);
    let iter = rocksdb_create_iterator(e.db, e.read);
    rocksdb_iter_seek(iter, prefix.cast(), plen);
    let mut buffer = Vec::new();
    while rocksdb_iter_valid(iter) != 0 {
        let mut kl = 0;
        let mut vl = 0;
        let kp = rocksdb_iter_key(iter, &mut kl);
        let vp = rocksdb_iter_value(iter, &mut vl);
        let key = slice::from_raw_parts(kp.cast(), kl);
        if !key.starts_with(wanted) { break; }
        if buffer.len() + kl + vl > 256 * 1024 * 1024 {
            rocksdb_iter_destroy(iter);
            return -2;
        }
        buffer.extend_from_slice(&(kl as u32).to_be_bytes());
        buffer.extend_from_slice(&(vl as u32).to_be_bytes());
        buffer.extend_from_slice(key);
        buffer.extend_from_slice(slice::from_raw_parts(vp.cast(), vl));
        rocksdb_iter_next(iter);
    }
    let mut err = ptr::null_mut();
    rocksdb_iter_get_error(iter, &mut err);
    rocksdb_iter_destroy(iter);
    if release_error(err) { return -1; }
    output(buffer, out, len);
    0
}

#[no_mangle]
pub unsafe extern "C" fn s1_free(value: *mut u8, len: usize) {
    if !value.is_null() {
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(value, len)));
    }
}

#[no_mangle]
pub unsafe extern "C" fn s1_calls(handle: *mut c_void, op: c_int) -> u64 {
    if handle.is_null() || !(0..3).contains(&op) { return 0; }
    (*(handle as *mut Engine)).calls[op as usize].load(Ordering::Relaxed)
}

#[no_mangle]
pub unsafe extern "C" fn s1_elapsed_ns(handle: *mut c_void, op: c_int) -> u64 {
    if handle.is_null() || !(0..3).contains(&op) { return 0; }
    (*(handle as *mut Engine)).elapsed[op as usize].load(Ordering::Relaxed)
}

/// Seek after a durable pagination key. A page may contain one large object,
/// but never materializes a whole prefix or a second already-oversized record.
#[no_mangle]
pub unsafe extern "C" fn s1_scan_page(handle: *mut c_void, prefix: *const u8, plen: usize,
    after: *const u8, alen: usize, out: *mut *mut u8, len: *mut usize) -> c_int {
    if handle.is_null() || prefix.is_null() || out.is_null() || len.is_null() { return -1; }
    let engine = &*(handle as *mut Engine);
    let wanted = slice::from_raw_parts(prefix, plen);
    let cursor = if alen == 0 { &[][..] } else { slice::from_raw_parts(after, alen) };
    let seek = if cursor.is_empty() { wanted } else { cursor };
    let it = rocksdb_create_iterator(engine.db, engine.read);
    rocksdb_iter_seek(it, seek.as_ptr().cast(), seek.len());
    let mut buffer = Vec::new();
    let mut count = 0;
    while rocksdb_iter_valid(it) != 0 && count < 256 && buffer.len() < 1024*1024 {
        let mut kl = 0;
        let kp = rocksdb_iter_key(it, &mut kl);
        let key = slice::from_raw_parts(kp.cast::<u8>(), kl);
        if !key.starts_with(wanted) { break; }
        if key != cursor {
            let mut vl = 0;
            let vp = rocksdb_iter_value(it, &mut vl);
            buffer.extend_from_slice(&(kl as u32).to_be_bytes());
            buffer.extend_from_slice(&(vl as u32).to_be_bytes());
            buffer.extend_from_slice(key);
            buffer.extend_from_slice(slice::from_raw_parts(vp.cast::<u8>(), vl));
            count += 1;
        }
        rocksdb_iter_next(it);
    }
    let mut err = ptr::null_mut();
    rocksdb_iter_get_error(it, &mut err);
    rocksdb_iter_destroy(it);
    if release_error(err) { return -1; }
    output(buffer, out, len);
    0
}

#[no_mangle]
pub unsafe extern "C" fn s1_delete(handle: *mut c_void, key: *const u8, size: usize) -> c_int {
    extern "C" { fn rocksdb_delete(db: *mut c_void, wo: *const c_void, key: *const c_char, size: usize, err: *mut *mut c_char); }
    let e = &*(handle as *mut Engine);
    let mut err = ptr::null_mut();
    rocksdb_delete(e.db,e.write,key.cast(),size,&mut err);
    if release_error(err) { -1 } else { 0 }
}
