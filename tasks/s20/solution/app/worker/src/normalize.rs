// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! WNF text normalization used by the packer and /v1/tokenize.
//!
//! History: 1.0-1.2 shipped NFKC through an ICU binding on the data nodes. 1.3
//! replaced it with this table-driven composer (no ICU on the build image) using
//! the same wnf1.tsv the tokenizer card publishes, copied into data/.

use std::collections::{HashMap, HashSet};

static TABLE: &str = include_str!("../data/wnf1.tsv");

pub struct Normalizer {
    ccc: HashMap<u32, u8>,
    decomposition: HashMap<u32, Vec<u32>>,
    composition: HashMap<(u32, u32), u32>,
}

fn code_point(text: &str, line: usize) -> Result<u32, String> {
    u32::from_str_radix(text, 16).map_err(|e| format!("wnf table line {}: {}", line, e))
}

impl Normalizer {
    pub fn builtin() -> Normalizer {
        Normalizer::parse(TABLE).expect("built-in WNF table is valid")
    }

    pub fn parse(text: &str) -> Result<Normalizer, String> {
        let mut ccc = HashMap::new();
        let mut decomposition: HashMap<u32, Vec<u32>> = HashMap::new();
        let mut excluded = HashSet::new();
        for (index, line) in text.lines().enumerate() {
            let number = index + 1;
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split('\t').collect();
            match fields.as_slice() {
                ["C", code, class] => {
                    let class = class.parse::<u8>().map_err(|e| format!("wnf table line {}: {}", number, e))?;
                    ccc.insert(code_point(code, number)?, class);
                }
                ["D", code, rest @ ..] if !rest.is_empty() && rest.len() <= 2 => {
                    let mut parts = Vec::with_capacity(rest.len());
                    for part in rest {
                        parts.push(code_point(part, number)?);
                    }
                    decomposition.insert(code_point(code, number)?, parts);
                }
                ["X", code] => {
                    excluded.insert(code_point(code, number)?);
                }
                _ => return Err(format!("wnf table line {}: unknown record", number)),
            }
        }
        let mut composition = HashMap::new();
        for (code, parts) in &decomposition {
            if parts.len() == 2 && !excluded.contains(code) {
                composition.insert((parts[0], parts[1]), *code);
            }
        }
        Ok(Normalizer { ccc, decomposition, composition })
    }

    fn class_of(&self, cp: u32) -> i32 {
        self.ccc.get(&cp).copied().unwrap_or(0) as i32
    }

    fn decompose_into(&self, cp: u32, out: &mut Vec<u32>) {
        match self.decomposition.get(&cp) {
            Some(parts) => {
                for &part in parts {
                    self.decompose_into(part, out);
                }
            }
            None => out.push(cp),
        }
    }

    fn compose(&self, input: &[u32]) -> Vec<u32> {
        let mut out: Vec<u32> = Vec::with_capacity(input.len());
        let mut starter: Option<usize> = None;
        let mut last_class: i32 = -1;
        for &cp in input {
            let class = self.class_of(cp);
            if let Some(s) = starter {
                let blocked = last_class != -1 && (last_class == 0 || last_class >= class);
                if !blocked {
                    if let Some(&composite) = self.composition.get(&(out[s], cp)) {
                        out[s] = composite;
                        continue;
                    }
                }
            }
            if class == 0 {
                starter = Some(out.len());
                last_class = -1;
            } else {
                last_class = class;
            }
            out.push(cp);
        }
        out
    }

    /// Normalizes one raw document. Invalid UTF-8 becomes U+FFFD.
    pub fn normalize(&self, raw: &[u8]) -> String {
        let decoded = String::from_utf8_lossy(raw);
        let text = decoded.strip_prefix('\u{feff}').unwrap_or(&decoded);
        let cleaned = text.replace("\r\n", "\n").replace('\r', "\n");
        let mut decomposed = Vec::with_capacity(cleaned.len());
        for ch in cleaned.chars() {
            self.decompose_into(ch as u32, &mut decomposed);
        }
        let mut start = 0;
        for end in 0..=decomposed.len() {
            if end == decomposed.len() || self.class_of(decomposed[end]) == 0 {
                decomposed[start..end].sort_by_key(|&cp| self.class_of(cp));
                start = end + 1;
            }
        }
        self.compose(&decomposed).into_iter().filter_map(char::from_u32).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composes_decomposed_latin() {
        let n = Normalizer::builtin();
        assert_eq!(n.normalize("cafe\u{301}".as_bytes()), "caf\u{e9}");
        assert_eq!(n.normalize("A\u{30a}ngstro\u{308}m".as_bytes()), "\u{c5}ngstr\u{f6}m");
    }

    #[test]
    fn maps_singletons_and_keeps_ascii() {
        let n = Normalizer::builtin();
        assert_eq!(n.normalize("\u{212b}".as_bytes()), "\u{c5}");
        assert_eq!(n.normalize(b"plain ascii\r\nline"), "plain ascii\nline");
    }

    #[test]
    fn replaces_invalid_utf8() {
        let n = Normalizer::builtin();
        assert_eq!(n.normalize(b"a\xffb"), "a\u{fffd}b");
    }
}
