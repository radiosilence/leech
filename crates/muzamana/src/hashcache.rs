//! Piece hashes remembered between runs, so sending the same unchanged file
//! again (after an interrupted transfer, say) does not hash it again.
//!
//! The cache is an append-only file of fixed-size records, read whole when a
//! torrent is built. Several processes may append at once: each run writes
//! its new records in one `write`, and a torn or foreign record only costs a
//! cache miss, since every key commits to the bytes it was computed from.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Mutex;

use muzamana_torrent::create::PieceCache;

const MAGIC: &[u8] = b"mza piece hashes 1\n";
const RECORD: usize = 32 + 20;
/// Past this size the file is rewritten with its newer half.
const MAX_BYTES: u64 = 16 << 20;

pub struct HashCache {
    path: PathBuf,
    known: HashMap<[u8; 32], [u8; 20]>,
    new: Mutex<Vec<([u8; 32], [u8; 20])>>,
}

/// `$XDG_CACHE_HOME/mza`, or `~/.cache/mza`. A cache kept under the earlier
/// name `leech` is moved there first, so pieces already hashed are not
/// hashed again.
pub fn cache_dir() -> Option<PathBuf> {
    let base = match std::env::var_os("XDG_CACHE_HOME").filter(|x| !x.is_empty()) {
        Some(x) => PathBuf::from(x),
        None => PathBuf::from(std::env::var_os("HOME")?).join(".cache"),
    };
    let dir = base.join("mza");
    let old = base.join("leech");
    if !dir.exists() && old.is_dir() {
        let _ = std::fs::rename(&old, &dir);
    }
    Some(dir)
}

impl HashCache {
    /// Loads the user's cache. A missing or unreadable cache is empty.
    pub fn open() -> Option<HashCache> {
        Some(HashCache::at(cache_dir()?.join("pieces")))
    }

    pub fn at(path: PathBuf) -> HashCache {
        let mut known = HashMap::new();
        if let Ok(bytes) = fs::read(&path)
            && let Some(body) = bytes.strip_prefix(MAGIC)
        {
            let mut records: Vec<&[u8; RECORD]> = body.as_chunks::<RECORD>().0.iter().collect();
            if bytes.len() as u64 > MAX_BYTES {
                records.drain(..records.len() / 2);
                let mut out = MAGIC.to_vec();
                records.iter().for_each(|r| out.extend_from_slice(*r));
                let tmp = path.with_extension("tmp");
                if fs::write(&tmp, &out).is_ok() {
                    let _ = fs::rename(&tmp, &path);
                }
            }
            for r in records {
                known.insert(r[..32].try_into().unwrap(), r[32..].try_into().unwrap());
            }
        }
        HashCache {
            path,
            known,
            new: Mutex::new(Vec::new()),
        }
    }

    /// Appends the hashes learned since loading. Failures are ignored: the
    /// cache only ever saves work.
    pub fn flush(&self) {
        let new = std::mem::take(&mut *self.new.lock().unwrap());
        if new.is_empty() {
            return;
        }
        let _ = self.append(&new);
    }

    fn append(&self, records: &[([u8; 32], [u8; 20])]) -> std::io::Result<()> {
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        let mut f = OpenOptions::new().create(true).append(true).open(&self.path)?;
        let mut buf = Vec::with_capacity(MAGIC.len() + records.len() * RECORD);
        if f.metadata()?.len() == 0 {
            buf.extend_from_slice(MAGIC);
        }
        for (k, v) in records {
            buf.extend_from_slice(k);
            buf.extend_from_slice(v);
        }
        f.write_all(&buf)
    }
}

impl PieceCache for HashCache {
    fn get(&self, key: &[u8; 32]) -> Option<[u8; 20]> {
        self.known.get(key).copied()
    }

    fn put(&self, key: [u8; 32], hash: [u8; 20]) {
        self.new.lock().unwrap().push((key, hash));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_across_loads() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pieces");
        let c = HashCache::at(path.clone());
        assert_eq!(c.get(&[1; 32]), None);
        c.put([1; 32], [2; 20]);
        c.put([3; 32], [4; 20]);
        c.flush();
        let c = HashCache::at(path.clone());
        assert_eq!(c.get(&[1; 32]), Some([2; 20]));
        assert_eq!(c.get(&[3; 32]), Some([4; 20]));
        c.put([5; 32], [6; 20]);
        c.flush();
        assert_eq!(fs::metadata(&path).unwrap().len() as usize, MAGIC.len() + 3 * RECORD);
    }
}
