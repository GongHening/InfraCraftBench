// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! The releases of the platform (releases.md).

use crate::json::{self, Value};

/// A model release with the adapters that belong to it.
pub struct Release {
    pub id: String,
    pub model_id: String,
    pub version: String,
    pub template: String,
    pub tokenizer: String,
    pub adapters: Vec<Adapter>,
}

pub struct Adapter {
    pub id: String,
    pub lora_id: String,
    pub version: String,
}

/// Reads the release catalog.
pub fn parse(bytes: &[u8]) -> Result<Vec<Release>, String> {
    let catalog = json::parse(bytes)?;
    let mut releases = Vec::new();
    for entry in catalog.get("releases").as_array() {
        let id = text(entry, "release")?;
        let mut adapters = Vec::new();
        for adapter in catalog.get("adapters").as_array() {
            if text(adapter, "base_release")? == id {
                adapters.push(Adapter {
                    id: text(adapter, "release")?,
                    lora_id: text(adapter, "lora_id")?,
                    version: text(adapter, "version")?,
                });
            }
        }
        releases.push(Release {
            id,
            model_id: text(entry, "model_id")?,
            version: text(entry, "version")?,
            template: text(entry, "template")?,
            tokenizer: text(entry, "tokenizer")?,
            adapters,
        });
    }
    Ok(releases)
}

fn text(entry: &Value, key: &str) -> Result<String, String> {
    entry.get(key).as_str().map(str::to_string).ok_or_else(|| format!("a catalog entry has no {key}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adapters_belong_to_their_release() {
        let releases = parse(include_bytes!("../../task/interfaces/release-catalog.json")).unwrap();
        let pairs: Vec<_> = releases.iter().map(|r| (r.id.as_str(), r.adapters[0].id.as_str())).collect();
        assert_eq!(pairs, [("sim-7b-v1", "support-r5"), ("sim-7b-v2", "support-r6")]);
    }
}
