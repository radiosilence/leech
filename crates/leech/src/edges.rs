//! What a picked `get` keeps beyond the files it receives.
//!
//! A piece can be verified only whole, so a piece shared between a file
//! received and one left out needs the left-out file's bytes too. Those go
//! to one edge store per torrent, `.NAME.INFOHASH.leech-edges` beside its
//! directory: each such piece has a slot there, one piece long, and the
//! left-out files' spans of it are kept at their offsets in the slot. Left-
//! out files get no part files or directories of their own. The store is
//! removed when a picked fetch completes.
//!
//! The record, `.NAME.INFOHASH.leech-pick`, then holds for each such piece
//! the SHA-256 of each received file's bytes in it, so that a later run
//! finds the files received complete without the left-out bytes.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::Arc;

use leech_backend::{Backend, Local, RelPath, WriteAt};
use leech_engine::Storage;
use leech_torrent::Info;
use sha2::Digest as _;

const RECORD: &str = ".leech-pick";
const STORE: &str = ".leech-edges";
const TMP: &str = ".tmp";

/// `.NAME.INFOHASH<suffix>` for a multi-file torrent, beside its directory,
/// so that nothing the torrent holds, nor another torrent's, is named the
/// same. A name too long is replaced by a digest of it.
fn beside(info: &Info, suffix: &str) -> Option<RelPath> {
    let hash = info.info_hash().hex();
    let name = if info.name.len() + hash.len() + 2 + RECORD.len() + TMP.len() <= 255 {
        info.name.clone()
    } else {
        leech_torrent::hex(&sha2::Sha256::digest(info.name.as_bytes())[..8])
    };
    info.multi_file
        .then(|| RelPath::new(&format!(".{name}.{hash}{suffix}")).ok())
        .flatten()
}

/// Whether `name` is one a picked fetch keeps: a record, its temporary
/// copy, or an edge store. Copies and shares leave such files out.
pub fn is_kept_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix('.') else {
        return false;
    };
    [RECORD, STORE]
        .iter()
        .flat_map(|s| [s.to_string(), format!("{s}{TMP}")])
        .filter_map(|s| rest.strip_suffix(s.as_str()))
        .filter_map(|n| n.rsplit_once('.'))
        .any(|(stem, hash)| !stem.is_empty() && hash.len() == 40 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn digest(bytes: &[u8]) -> String {
    leech_torrent::hex(&sha2::Sha256::digest(bytes))
}

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Record {
    info_hash: String,
    /// For each piece shared with files left out, the SHA-256 of each
    /// received file's bytes in it when it was verified.
    #[serde(default)]
    pub pieces: BTreeMap<u32, BTreeMap<usize, String>>,
}

impl Record {
    pub fn load(backend: &Local, info: &Info) -> Record {
        let hash = info.info_hash().hex();
        let path = beside(info, RECORD).map(|p| backend.root().join(p.as_str()));
        if let Some(p) = &path {
            // Left by a crash between writing and renaming.
            let mut tmp = p.clone().into_os_string();
            tmp.push(TMP);
            let _ = std::fs::remove_file(tmp);
        }
        path.and_then(|p| std::fs::read(p).ok())
            .and_then(|b| serde_json::from_slice::<Record>(&b).ok())
            .filter(|r| r.info_hash == hash)
            .unwrap_or(Record {
                info_hash: hash,
                pieces: BTreeMap::new(),
            })
    }

    /// Writes the record, or removes it when it holds nothing.
    pub fn save(&self, backend: &Local, info: &Info) -> io::Result<()> {
        let Some(path) = beside(info, RECORD) else {
            return Ok(());
        };
        let at = backend.root().join(path.as_str());
        if self.pieces.is_empty() {
            return match std::fs::remove_file(at) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
                _ => Ok(()),
            };
        }
        let mut tmp = at.clone().into_os_string();
        tmp.push(TMP);
        std::fs::write(&tmp, serde_json::to_vec(self).map_err(io::Error::other)?)?;
        std::fs::rename(&tmp, &at)
    }

    /// Records the pieces of `wanted` shared with files left out, hashing
    /// the received files' bytes in them from where they now are (`dests`).
    pub fn note(&mut self, backend: &Local, info: &Info, dests: &[Option<RelPath>]) -> io::Result<()> {
        let wanted = |p: u32| crate::recv::files_of(info, p).any(|f| dests[f].is_some());
        self.pieces.retain(|&p, _| !wanted(p));
        let mut buf = Vec::new();
        for p in (0..info.num_pieces()).filter(|&p| wanted(p)) {
            if crate::recv::files_of(info, p).all(|f| dests[f].is_some()) {
                continue;
            }
            let r = info.piece_range(p);
            let mut hashes = BTreeMap::new();
            for s in info.spans(r.start, r.end - r.start) {
                let Some(dest) = &dests[s.file] else { continue };
                buf.resize(s.len as usize, 0);
                backend.open_read(dest)?.read_exact_at(&mut buf, s.file_offset)?;
                hashes.insert(s.file, digest(&buf));
            }
            self.pieces.insert(p, hashes);
        }
        Ok(())
    }

    /// Whether the received files' bytes in piece `p` are as recorded,
    /// read with `read(file, offset, buf)`.
    pub fn matches(
        &self,
        info: &Info,
        p: u32,
        received: &[bool],
        mut read: impl FnMut(usize, u64, &mut [u8]) -> bool,
    ) -> bool {
        let Some(hashes) = self.pieces.get(&p) else {
            return false;
        };
        let r = info.piece_range(p);
        let mut ours = info
            .spans(r.start, r.end - r.start)
            .filter(|s| received[s.file])
            .peekable();
        let mut buf = Vec::new();
        ours.peek().is_some()
            && ours.all(|s| {
                buf.resize(s.len as usize, 0);
                hashes
                    .get(&s.file)
                    .is_some_and(|h| read(s.file, s.file_offset, &mut buf) && *h == digest(&buf))
            })
    }
}

/// Removes the edge store of `info` below `backend`, if there is one.
pub fn remove_store(backend: &Local, info: &Info) {
    if let Some(p) = beside(info, STORE) {
        let _ = backend.remove_file(&p);
    }
}

/// The left-out files' bytes of the pieces they share with files received.
pub struct EdgeStore {
    info: Arc<Info>,
    file: Box<dyn WriteAt>,
    /// Each shared piece's slot.
    slots: HashMap<u32, u64>,
    /// Which files are left out.
    left_out: Vec<bool>,
    /// Whether the store was there before: an interrupted fetch's.
    pub existed: bool,
}

impl EdgeStore {
    /// Opens the store for receiving the files `received` of `info`, or
    /// `None` when no piece is shared with a file left out.
    pub fn open(backend: &Local, info: &Arc<Info>, received: &[bool]) -> io::Result<Option<EdgeStore>> {
        let left_out: Vec<bool> = (0..info.files.len())
            .map(|f| !received[f] && !info.files[f].attr.pad && !info.files[f].attr.symlink)
            .collect();
        let shared: Vec<u32> = (0..info.num_pieces())
            .filter(|&p| {
                let files: Vec<usize> = crate::recv::files_of(info, p).collect();
                files.iter().any(|&f| received[f]) && files.iter().any(|&f| left_out[f])
            })
            .collect();
        let Some(path) = beside(info, STORE).filter(|_| !shared.is_empty()) else {
            return Ok(None);
        };
        let existed = backend.stat(&path).ok().flatten().is_some();
        let file = backend.open_write(&path)?;
        file.set_len(shared.len() as u64 * info.piece_length)?;
        Ok(Some(EdgeStore {
            info: info.clone(),
            file,
            slots: shared.into_iter().zip(0..).collect(),
            left_out,
            existed,
        }))
    }

    pub fn left_out(&self, f: usize) -> bool {
        self.left_out[f]
    }

    pub fn shares(&self, p: u32) -> bool {
        self.slots.contains_key(&p)
    }

    /// Where torrent offset `at` is in the store.
    fn locate(&self, at: u64) -> io::Result<u64> {
        let pl = self.info.piece_length;
        let p = (at / pl) as u32;
        let slot = self.slots.get(&p).ok_or(io::ErrorKind::NotFound)?;
        Ok(slot * pl + at % pl)
    }

    /// Runs `each(torrent offset, range in buf, store offset or None)` over
    /// `len` bytes from `offset`, cut where files and pieces end; the store
    /// offset is given for left-out files' bytes.
    fn route(
        &self,
        offset: u64,
        len: u64,
        mut each: impl FnMut(u64, std::ops::Range<usize>, Option<u64>) -> io::Result<()>,
    ) -> io::Result<()> {
        let pl = self.info.piece_length;
        for s in self.info.spans(offset, len) {
            let (mut at, end) = (offset + s.buf_offset, offset + s.buf_offset + s.len);
            while at < end {
                let stop = end.min((at / pl + 1) * pl);
                let range = (at - offset) as usize..(stop - offset) as usize;
                let to = if self.left_out[s.file] {
                    Some(self.locate(at)?)
                } else {
                    None
                };
                each(at, range, to)?;
                at = stop;
            }
        }
        Ok(())
    }
}

/// A storage whose left-out files' bytes are kept in an [`EdgeStore`].
pub struct Edged<S> {
    pub inner: S,
    pub store: Arc<EdgeStore>,
}

impl<S: std::ops::Deref<Target = T> + Send + Sync + 'static, T: Storage + ?Sized> Storage for Edged<S> {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.store.route(offset, buf.len() as u64, |at, range, to| match to {
            Some(o) => self.store.file.read_exact_at(&mut buf[range], o),
            None => self.inner.read(at, &mut buf[range]),
        })
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.store.route(offset, data.len() as u64, |at, range, to| match to {
            Some(o) => self.store.file.write_all_at(&data[range], o),
            None => self.inner.write(at, &data[range]),
        })
    }
}
