// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! On-disk cache layout (v0):
//!
//!   <cache_dir>/models/<model>/<version>/<file>     downloaded weight files
//!   <cache_dir>/models/<model>/<version>/MANIFEST.json
//!   <cache_dir>/tmp/<model>-<version>-<file>.part   in-flight downloads

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

pub struct Store {
    root: PathBuf,
}

/// One version directory found on disk.
pub struct OnDisk {
    pub model: String,
    pub version: String,
    pub bytes: u64,
    pub has_manifest: bool,
}

fn dir_bytes(path: &Path) -> u64 {
    let mut total = 0;
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            if let Ok(meta) = entry.metadata() {
                if meta.is_dir() {
                    total += dir_bytes(&entry.path());
                } else {
                    total += meta.len();
                }
            }
        }
    }
    total
}

impl Store {
    pub fn new(root: &Path) -> io::Result<Store> {
        fs::create_dir_all(root.join("models"))?;
        fs::create_dir_all(root.join("tmp"))?;
        Ok(Store { root: root.to_path_buf() })
    }

    pub fn version_dir(&self, model: &str, version: &str) -> PathBuf {
        self.root.join("models").join(model).join(version)
    }

    pub fn part_path(&self, model: &str, version: &str, file: &str) -> PathBuf {
        self.root.join("tmp").join(format!("{}-{}-{}.part", model, version, file))
    }

    pub fn create_part(&self, model: &str, version: &str, file: &str) -> io::Result<File> {
        OpenOptions::new().create(true).write(true).truncate(true).open(self.part_path(model, version, file))
    }

    /// Moves a finished download into the version directory so engines can use
    /// the files that are already there while the rest is still downloading.
    pub fn publish_file(&self, model: &str, version: &str, file: &str) -> io::Result<()> {
        let dir = self.version_dir(model, version);
        fs::create_dir_all(&dir)?;
        fs::rename(self.part_path(model, version, file), dir.join(file))
    }

    pub fn write_manifest(&self, model: &str, version: &str, bytes: &[u8]) -> io::Result<()> {
        let dir = self.version_dir(model, version);
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("MANIFEST.json"), bytes)
    }

    pub fn read_manifest(&self, model: &str, version: &str) -> io::Result<String> {
        fs::read_to_string(self.version_dir(model, version).join("MANIFEST.json"))
    }

    pub fn file_size(&self, model: &str, version: &str, file: &str) -> Option<u64> {
        fs::metadata(self.version_dir(model, version).join(file)).ok().map(|m| m.len())
    }

    /// Opens an already published file for an in-place rewrite (repair).
    pub fn open_for_repair(&self, model: &str, version: &str, file: &str) -> io::Result<File> {
        OpenOptions::new().write(true).create(true).truncate(true).open(self.version_dir(model, version).join(file))
    }

    /// Lists every version directory under models/.
    pub fn scan(&self) -> Vec<OnDisk> {
        let mut found = Vec::new();
        let models = match fs::read_dir(self.root.join("models")) {
            Ok(m) => m,
            Err(_) => return found,
        };
        for model in models.flatten() {
            if !model.path().is_dir() {
                continue;
            }
            if let Ok(versions) = fs::read_dir(model.path()) {
                for version in versions.flatten() {
                    let path = version.path();
                    if !path.is_dir() {
                        continue;
                    }
                    found.push(OnDisk {
                        model: model.file_name().to_string_lossy().into_owned(),
                        version: version.file_name().to_string_lossy().into_owned(),
                        bytes: dir_bytes(&path),
                        has_manifest: path.join("MANIFEST.json").is_file(),
                    });
                }
            }
        }
        found
    }

    /// Drops leftovers of downloads interrupted by a restart.
    pub fn clear_partials(&self) -> usize {
        let mut removed = 0;
        if let Ok(entries) = fs::read_dir(self.root.join("tmp")) {
            for entry in entries.flatten() {
                if entry.file_name().to_string_lossy().ends_with(".part") && fs::remove_file(entry.path()).is_ok() {
                    removed += 1;
                }
            }
        }
        removed
    }

    pub fn used_bytes(&self) -> u64 {
        dir_bytes(&self.root.join("models"))
    }

    pub fn remove_version(&self, model: &str, version: &str) -> io::Result<()> {
        fs::remove_dir_all(self.version_dir(model, version))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn publish_and_scan() {
        let root = std::env::temp_dir().join(format!("brambled-store-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let store = Store::new(&root).unwrap();
        let mut f = store.create_part("m", "v1", "a.bin").unwrap();
        f.write_all(b"hello").unwrap();
        drop(f);
        store.publish_file("m", "v1", "a.bin").unwrap();
        store.write_manifest("m", "v1", b"{}").unwrap();
        let found = store.scan();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].bytes, 7);
        assert!(found[0].has_manifest);
        assert_eq!(store.file_size("m", "v1", "a.bin"), Some(5));
        store.remove_version("m", "v1").unwrap();
        assert_eq!(store.used_bytes(), 0);
        let _ = fs::remove_dir_all(&root);
    }
}
