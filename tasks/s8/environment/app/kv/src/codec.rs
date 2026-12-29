// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! LKV/1 framing. A frame is a big-endian u32 length followed by that many bytes.
//! Requests are `op u8 | request id u64 | body`; responses are
//! `op|0x80 u8 | request id u64 | status u8 | body`. Peer traffic uses the same framing.

use std::io::{self, Read, Write};

pub const MAX_FRAME: usize = 16 << 20;

pub const OP_GET: u8 = 0x01;
pub const OP_TXN: u8 = 0x02;
pub const OP_SCAN: u8 = 0x03;
pub const OP_STATUS: u8 = 0x04;
pub const OP_VOTE: u8 = 0x10;
pub const OP_APPEND: u8 = 0x11;

pub const ST_OK: u8 = 0;
pub const ST_NOT_FOUND: u8 = 1;
pub const ST_CONDITION_FAILED: u8 = 2;
pub const ST_NOT_LEADER: u8 = 3;
pub const ST_BAD_REQUEST: u8 = 4;
pub const ST_UNAVAILABLE: u8 = 5;
pub const ST_INTERNAL: u8 = 6;

pub fn read_frame<R: Read>(reader: &mut R) -> io::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    reader.read_exact(&mut len)?;
    let n = u32::from_be_bytes(len) as usize;
    if n > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame exceeds 16 MiB"));
    }
    let mut buf = vec![0u8; n];
    reader.read_exact(&mut buf)?;
    Ok(buf)
}

pub fn write_frame<W: Write>(writer: &mut W, payload: &[u8]) -> io::Result<()> {
    let mut out = Vec::with_capacity(payload.len() + 4);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    writer.write_all(&out)?;
    writer.flush()
}

/// Big-endian field encoder.
pub struct Buf {
    data: Vec<u8>,
}

impl Buf {
    pub fn new() -> Buf {
        Buf { data: Vec::new() }
    }

    pub fn u8(&mut self, v: u8) -> &mut Buf {
        self.data.push(v);
        self
    }

    pub fn u32(&mut self, v: u32) -> &mut Buf {
        self.data.extend_from_slice(&v.to_be_bytes());
        self
    }

    pub fn u64(&mut self, v: u64) -> &mut Buf {
        self.data.extend_from_slice(&v.to_be_bytes());
        self
    }

    pub fn bytes(&mut self, v: &[u8]) -> &mut Buf {
        self.u32(v.len() as u32);
        self.data.extend_from_slice(v);
        self
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.data
    }
}

/// Big-endian field decoder over a borrowed frame.
pub struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

fn short() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated field")
}

impl<'a> Cursor<'a> {
    pub fn new(data: &'a [u8]) -> Cursor<'a> {
        Cursor { data, pos: 0 }
    }

    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.data.len() - self.pos < n {
            return Err(short());
        }
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    pub fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn u32(&mut self) -> io::Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    pub fn u64(&mut self) -> io::Result<u64> {
        let b = self.take(8)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_be_bytes(a))
    }

    pub fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.take(n)?.to_vec())
    }

    pub fn done(&self) -> bool {
        self.pos == self.data.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_fields() {
        let mut b = Buf::new();
        b.u8(7).u32(9).u64(u64::MAX).bytes(b"key");
        let data = b.into_vec();
        let mut c = Cursor::new(&data);
        assert_eq!(c.u8().unwrap(), 7);
        assert_eq!(c.u32().unwrap(), 9);
        assert_eq!(c.u64().unwrap(), u64::MAX);
        assert_eq!(c.bytes().unwrap(), b"key".to_vec());
        assert!(c.done());
        assert!(c.u8().is_err());
    }

    #[test]
    fn frame_round_trip() {
        let mut out = Vec::new();
        write_frame(&mut out, b"hello").unwrap();
        let mut input = &out[..];
        assert_eq!(read_frame(&mut input).unwrap(), b"hello".to_vec());
    }
}
