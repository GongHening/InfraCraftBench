// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! wren-shard-v1 reader (see task/interfaces/dataset.md) and CRC-32 (IEEE).

use std::fs;
use std::path::Path;

const fn make_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
}

static CRC_TABLE: [u32; 256] = make_table();

pub fn crc32(data: &[u8]) -> u32 {
    crc32_update(0, data)
}

/// Continues a CRC over another chunk; `crc32_update(crc32(a), b) == crc32(a ++ b)`.
pub fn crc32_update(previous: u32, data: &[u8]) -> u32 {
    let mut c = previous ^ 0xFFFF_FFFF;
    for &byte in data {
        c = CRC_TABLE[((c ^ byte as u32) & 0xFF) as usize] ^ (c >> 8);
    }
    c ^ 0xFFFF_FFFF
}

fn u32_at(data: &[u8], offset: usize) -> Option<u32> {
    data.get(offset..offset + 4).map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

/// Parses a whole shard file. Every record's CRC is verified.
pub fn parse_shard(data: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    if data.len() < 16 || &data[0..4] != b"WRS1" {
        return Err("not a wren-shard-v1 file".to_string());
    }
    if u32_at(data, 4) != Some(1) {
        return Err("unsupported shard version".to_string());
    }
    let mut count_bytes = [0u8; 8];
    count_bytes.copy_from_slice(&data[8..16]);
    let count = u64::from_le_bytes(count_bytes) as usize;
    let mut records = Vec::with_capacity(count.min(1 << 20));
    let mut offset = 16;
    for index in 0..count {
        let length = u32_at(data, offset).ok_or_else(|| format!("record {} header truncated", index))? as usize;
        let crc = u32_at(data, offset + 4).ok_or_else(|| format!("record {} header truncated", index))?;
        offset += 8;
        let payload = data
            .get(offset..offset + length)
            .ok_or_else(|| format!("record {} payload truncated", index))?;
        if crc32(payload) != crc {
            return Err(format!("record {} CRC mismatch", index));
        }
        records.push(payload.to_vec());
        offset += length;
    }
    if offset != data.len() {
        return Err("trailing bytes after the last record".to_string());
    }
    Ok(records)
}

pub fn read_shard(path: &Path) -> Result<Vec<Vec<u8>>, String> {
    let data = fs::read(path).map_err(|e| format!("{}: {}", path.display(), e))?;
    parse_shard(&data).map_err(|e| format!("{}: {}", path.display(), e))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(records: &[&[u8]]) -> Vec<u8> {
        let mut out = b"WRS1".to_vec();
        out.extend_from_slice(&1u32.to_le_bytes());
        out.extend_from_slice(&(records.len() as u64).to_le_bytes());
        for r in records {
            out.extend_from_slice(&(r.len() as u32).to_le_bytes());
            out.extend_from_slice(&crc32(r).to_le_bytes());
            out.extend_from_slice(r);
        }
        out
    }

    #[test]
    fn crc_matches_reference_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32_update(crc32(b"1234"), b"56789"), 0xCBF4_3926);
    }

    #[test]
    fn round_trips_records() {
        let data = build(&[b"hello", b"", b"\xff\xfe"]);
        let records = parse_shard(&data).unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[2], b"\xff\xfe".to_vec());
    }

    #[test]
    fn detects_corruption_and_truncation() {
        let mut data = build(&[b"hello"]);
        let last = data.len() - 1;
        data[last] ^= 1;
        assert!(parse_shard(&data).is_err());
        let data = build(&[b"hello"]);
        assert!(parse_shard(&data[..data.len() - 1]).is_err());
    }
}
