//! Where a torrent's bytes live.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use muzamana_backend::{Backend, HandleCache, ReadAt, RelPath, WriteAt};
use muzamana_torrent::Info;
use sha1::{Digest, Sha1};

/// Positioned access to a torrent's concatenated bytes. Called from blocking
/// threads, several at once.
pub trait Storage: Send + Sync + 'static {
    /// Fills `buf` from torrent offset `offset`. Padding reads as zeros.
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()>;
    /// Writes `data` at torrent offset `offset`. Padding is discarded.
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()>;
}

/// Hashes piece `piece` as it currently is in `storage`.
pub fn hash_piece(storage: &dyn Storage, info: &Info, piece: u32) -> io::Result<[u8; 20]> {
    let range = info.piece_range(piece);
    let mut buf = vec![0u8; (range.end - range.start) as usize];
    storage.read(range.start, &mut buf)?;
    Ok(Sha1::digest(&buf).into())
}

/// A torrent's files on a [`Backend`], one path per file. Padding files and
/// files given no path are never touched.
pub struct FileStorage {
    info: Arc<Info>,
    backend: Arc<dyn Backend>,
    paths: RwLock<Vec<Option<RelPath>>>,
    writable: bool,
    sized: Vec<AtomicBool>,
    readers: HandleCache<dyn ReadAt>,
    writers: HandleCache<dyn WriteAt>,
}

/// Open files kept per storage. Enough for many connections streaming
/// different files, few enough to stay clear of descriptor limits.
const OPEN_FILES: usize = 64;

impl FileStorage {
    /// `paths[i]` is where `info.files[i]` lives; padding entries are ignored.
    /// A writable storage creates files at their final length on first write.
    pub fn new(info: Arc<Info>, backend: Arc<dyn Backend>, paths: Vec<Option<RelPath>>, writable: bool) -> FileStorage {
        assert_eq!(paths.len(), info.files.len(), "one path per file");
        let paths = paths
            .into_iter()
            .zip(info.files.iter())
            .map(|(p, f)| if f.attr.pad { None } else { p })
            .collect();
        FileStorage {
            sized: (0..info.files.len()).map(|_| AtomicBool::new(false)).collect(),
            info,
            backend,
            paths: RwLock::new(paths),
            writable,
            readers: HandleCache::new(OPEN_FILES),
            writers: HandleCache::new(OPEN_FILES),
        }
    }

    /// Points file `file` somewhere else, as after renaming it into place.
    pub fn set_path(&self, file: usize, path: Option<RelPath>) {
        self.readers.evict(file);
        self.writers.evict(file);
        self.paths.write().unwrap()[file] = path;
    }

    pub fn path(&self, file: usize) -> Option<RelPath> {
        self.paths.read().unwrap()[file].clone()
    }

    /// Closes every open handle, so files can be renamed or removed.
    pub fn close_all(&self) {
        self.readers.clear();
        self.writers.clear();
    }

    pub fn close(&self, file: usize) {
        self.readers.evict(file);
        self.writers.evict(file);
    }

    fn writer(&self, file: usize) -> io::Result<Option<Arc<dyn WriteAt>>> {
        let Some(path) = self.path(file) else {
            return Ok(None);
        };
        let len = self.info.files[file].length;
        let h = self.writers.get_or_open(file, || {
            let h: Arc<dyn WriteAt> = Arc::from(self.backend.open_write(&path)?);
            if !self.sized[file].swap(true, Ordering::AcqRel) {
                h.set_len(len)?;
            }
            Ok(h)
        })?;
        Ok(Some(h))
    }

    fn reader(&self, file: usize) -> io::Result<Option<Arc<dyn ReadAt>>> {
        if self.writable {
            return Ok(self.writer(file)?.map(|w| {
                let r: Arc<dyn ReadAt> = Arc::new(WriterAsReader(w));
                r
            }));
        }
        let Some(path) = self.path(file) else {
            return Ok(None);
        };
        Ok(Some(
            self.readers
                .get_or_open(file, || Ok(Arc::from(self.backend.open_read(&path)?)))?,
        ))
    }
}

struct WriterAsReader(Arc<dyn WriteAt>);

impl ReadAt for WriterAsReader {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.0.read_at(buf, offset)
    }
}

impl Storage for FileStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        for span in self.info.spans(offset, buf.len() as u64) {
            let dst = &mut buf[span.buf_offset as usize..(span.buf_offset + span.len) as usize];
            match self.reader(span.file)? {
                Some(r) => r.read_exact_at(dst, span.file_offset).map_err(|e| {
                    io::Error::new(
                        e.kind(),
                        format!(
                            "reading {}: {e}",
                            self.path(span.file).map(|p| p.to_string()).unwrap_or_default()
                        ),
                    )
                })?,
                None => dst.fill(0),
            }
        }
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        if !self.writable {
            return Err(io::Error::new(io::ErrorKind::PermissionDenied, "storage is read-only"));
        }
        for span in self.info.spans(offset, data.len() as u64) {
            if let Some(w) = self.writer(span.file)? {
                w.write_all_at(
                    &data[span.buf_offset as usize..(span.buf_offset + span.len) as usize],
                    span.file_offset,
                )?;
            }
        }
        Ok(())
    }
}

/// A torrent held in memory, for tests.
pub struct MemStorage(pub RwLock<Vec<u8>>);

impl MemStorage {
    pub fn new(data: Vec<u8>) -> MemStorage {
        MemStorage(RwLock::new(data))
    }
}

impl Storage for MemStorage {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let d = self.0.read().unwrap();
        let s = offset as usize;
        buf.copy_from_slice(d.get(s..s + buf.len()).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut d = self.0.write().unwrap();
        let s = offset as usize;
        d.get_mut(s..s + data.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?
            .copy_from_slice(data);
        Ok(())
    }
}
