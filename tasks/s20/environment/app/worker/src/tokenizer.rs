// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! wren-tok greedy longest-match tokenizer over normalized UTF-8 bytes.

pub const PAD: u16 = 0;
pub const EOS: u16 = 2;
pub const BYTE_BASE: u16 = 4;
pub const VOCAB_SIZE: usize = 4096;

struct Node {
    children: Vec<(u8, u32)>,
    token: Option<u16>,
}

pub struct Vocab {
    nodes: Vec<Node>,
}

fn decode_hex(text: &str) -> Result<Vec<u8>, String> {
    if text.len() % 2 != 0 {
        return Err("odd hex length".to_string());
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).map_err(|e| e.to_string()))
        .collect()
}

impl Vocab {
    pub fn parse(text: &str) -> Result<Vocab, String> {
        let mut vocab = Vocab { nodes: vec![Node { children: Vec::new(), token: None }] };
        let mut seen = vec![false; VOCAB_SIZE];
        for (index, line) in text.lines().enumerate() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split('\t').collect();
            if fields.len() != 3 {
                return Err(format!("vocab line {}: expected 3 fields", index + 1));
            }
            let id: usize = fields[0].parse().map_err(|e| format!("vocab line {}: {}", index + 1, e))?;
            if id >= VOCAB_SIZE || seen[id] {
                return Err(format!("vocab line {}: bad or duplicate id", index + 1));
            }
            seen[id] = true;
            match fields[1] {
                "special" | "byte" => {}
                "piece" => {
                    if !fields[2].is_ascii() {
                        return Err(format!("vocab line {}: non-hex piece", index + 1));
                    }
                    let bytes = decode_hex(fields[2]).map_err(|e| format!("vocab line {}: {}", index + 1, e))?;
                    if bytes.len() < 2 || bytes.len() > 32 {
                        return Err(format!("vocab line {}: piece length", index + 1));
                    }
                    vocab.insert(&bytes, id as u16);
                }
                other => return Err(format!("vocab line {}: unknown kind {}", index + 1, other)),
            }
        }
        if seen.iter().any(|defined| !defined) {
            return Err("vocabulary must define every id below 4096".to_string());
        }
        Ok(vocab)
    }

    fn child(&self, node: usize, byte: u8) -> Option<usize> {
        let children = &self.nodes[node].children;
        children.binary_search_by_key(&byte, |&(b, _)| b).ok().map(|i| children[i].1 as usize)
    }

    fn insert(&mut self, piece: &[u8], id: u16) {
        let mut node = 0usize;
        for &byte in piece {
            node = match self.child(node, byte) {
                Some(next) => next,
                None => {
                    let next = self.nodes.len();
                    self.nodes.push(Node { children: Vec::new(), token: None });
                    let children = &mut self.nodes[node].children;
                    let at = children.binary_search_by_key(&byte, |&(b, _)| b).unwrap_or_else(|i| i);
                    children.insert(at, (byte, next as u32));
                    next
                }
            };
        }
        self.nodes[node].token = Some(id);
    }

    /// Longest piece at every position, single-byte token otherwise.
    pub fn encode(&self, data: &[u8]) -> Vec<u16> {
        let mut out = Vec::with_capacity(data.len() / 2 + 1);
        let mut i = 0;
        while i < data.len() {
            let mut node = 0usize;
            let mut best: Option<(u16, usize)> = None;
            let mut j = i;
            while j < data.len() {
                match self.child(node, data[j]) {
                    Some(next) => node = next,
                    None => break,
                }
                j += 1;
                if let Some(token) = self.nodes[node].token {
                    best = Some((token, j - i));
                }
            }
            match best {
                Some((token, length)) => {
                    out.push(token);
                    i += length;
                }
                None => {
                    out.push(BYTE_BASE + data[i] as u16);
                    i += 1;
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny() -> Vocab {
        let mut text = String::from("0\tspecial\tPAD\n1\tspecial\tBOS\n2\tspecial\tEOS\n3\tspecial\tSEP\n");
        for b in 0..256 {
            text.push_str(&format!("{}\tbyte\t{:02x}\n", 4 + b, b));
        }
        let pieces = ["7468", "746865", "2074", "e4b8"];
        for id in 260..4096 {
            let piece = if id - 260 < pieces.len() { pieces[id - 260].to_string() } else { format!("ff{:04x}", id) };
            text.push_str(&format!("{}\tpiece\t{}\n", id, piece));
        }
        Vocab::parse(&text).unwrap()
    }

    #[test]
    fn prefers_longest_piece() {
        let v = tiny();
        assert_eq!(v.encode(b"the"), vec![261]);
        assert_eq!(v.encode(b"th t"), vec![260, 262]);
        assert_eq!(v.encode(b"x"), vec![4 + b'x' as u16]);
    }

    #[test]
    fn pieces_may_split_utf8() {
        let v = tiny();
        assert_eq!(v.encode("\u{4e2d}".as_bytes()), vec![263, 4 + 0xad]);
    }
}
