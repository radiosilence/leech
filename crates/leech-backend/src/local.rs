//! The local filesystem.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

use crate::{Backend, Capabilities, DirEntry, Kind, Meta, ReadAt, RelPath, Timestamp, WriteAt};

#[derive(Debug, Clone)]
pub struct Local {
    root: PathBuf,
}

impl Local {
    pub fn new(root: impl Into<PathBuf>) -> Local {
        Local { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Metadata for any local path, following a final symlink when `follow`;
    /// `None` when nothing is there.
    pub fn stat_path(path: &Path, follow: bool) -> io::Result<Option<Meta>> {
        let m = if follow {
            fs::metadata(path)
        } else {
            fs::symlink_metadata(path)
        };
        Ok(not_found_is_none(m)?.map(|m| meta_of(&m)))
    }

    pub fn path(&self, rel: &RelPath) -> PathBuf {
        let mut p = self.root.clone();
        for c in rel.components() {
            p.push(c);
        }
        p
    }
}

pub(crate) fn meta_of(m: &fs::Metadata) -> Meta {
    let ft = m.file_type();
    let kind = if ft.is_symlink() {
        Kind::Symlink
    } else if ft.is_dir() {
        Kind::Dir
    } else if ft.is_file() {
        Kind::File
    } else {
        Kind::Other
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let mut h = Sha256::new();
        h.update(b"leech-local-v1");
        for v in [m.dev(), m.ino(), m.size()] {
            h.update(v.to_le_bytes());
        }
        for (s, ns) in [(m.mtime(), m.mtime_nsec()), (m.ctime(), m.ctime_nsec())] {
            h.update(s.to_le_bytes());
            h.update(ns.to_le_bytes());
        }
        Meta {
            kind,
            size: m.size(),
            mtime: Timestamp {
                secs: m.mtime(),
                nanos: m.mtime_nsec().clamp(0, 999_999_999) as u32,
            },
            mode: m.mode() & 0o7777,
            identity: Some(h.finalize().into()),
        }
    }
    #[cfg(not(unix))]
    {
        let mtime = m
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| Timestamp {
                secs: d.as_secs() as i64,
                nanos: d.subsec_nanos(),
            })
            .unwrap_or_default();
        Meta {
            kind,
            size: m.len(),
            mtime,
            mode: if m.permissions().readonly() { 0o444 } else { 0o644 },
            identity: None,
        }
    }
}

struct LocalFile(File);

impl ReadAt for LocalFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        #[cfg(unix)]
        {
            std::os::unix::fs::FileExt::read_at(&self.0, buf, offset)
        }
        #[cfg(windows)]
        {
            std::os::windows::fs::FileExt::seek_read(&self.0, buf, offset)
        }
    }
}

impl WriteAt for LocalFile {
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::FileExt::write_all_at(&self.0, buf, offset)
        }
        #[cfg(windows)]
        {
            let (mut buf, mut offset) = (buf, offset);
            while !buf.is_empty() {
                let n = std::os::windows::fs::FileExt::seek_write(&self.0, buf, offset)?;
                buf = &buf[n..];
                offset += n as u64;
            }
            Ok(())
        }
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }

    fn sync_all(&self) -> io::Result<()> {
        self.0.sync_all()
    }
}

fn not_found_is_none<T>(r: io::Result<T>) -> io::Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

impl Backend for Local {
    fn describe(&self) -> String {
        self.root.display().to_string()
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            symlinks: cfg!(unix),
            permissions: cfg!(unix),
            random_writes: true,
        }
    }

    fn stat(&self, path: &RelPath) -> io::Result<Option<Meta>> {
        Ok(not_found_is_none(fs::symlink_metadata(self.path(path)))?.map(|m| meta_of(&m)))
    }

    fn read_dir(&self, path: &RelPath) -> io::Result<Vec<io::Result<DirEntry>>> {
        let mut out = Vec::new();
        for e in fs::read_dir(self.path(path))? {
            let e = e?;
            let name = match e.file_name().into_string() {
                Ok(name) => name,
                Err(n) => {
                    out.push(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{} is not UTF-8", Path::new(&n).display()),
                    )));
                    continue;
                }
            };
            match e.metadata() {
                Ok(m) => out.push(Ok(DirEntry {
                    name,
                    meta: meta_of(&m),
                })),
                // Deleted between listing and stat: as if never listed.
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => out.push(Err(err)),
            }
        }
        Ok(out)
    }

    fn open_read(&self, path: &RelPath) -> io::Result<Box<dyn ReadAt>> {
        Ok(Box::new(LocalFile(File::open(self.path(path))?)))
    }

    fn open_write(&self, path: &RelPath) -> io::Result<Box<dyn WriteAt>> {
        let p = self.path(path);
        let open = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&p)
        };
        let f = match open() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if let Some(parent) = p.parent() {
                    fs::create_dir_all(parent)?;
                }
                open()?
            }
            r => r?,
        };
        Ok(Box::new(LocalFile(f)))
    }

    fn create_dir_all(&self, path: &RelPath) -> io::Result<()> {
        fs::create_dir_all(self.path(path))
    }

    fn rename(&self, from: &RelPath, to: &RelPath) -> io::Result<()> {
        fs::rename(self.path(from), self.path(to))
    }

    fn remove_file(&self, path: &RelPath) -> io::Result<()> {
        fs::remove_file(self.path(path))
    }

    fn remove_dir(&self, path: &RelPath) -> io::Result<()> {
        fs::remove_dir(self.path(path))
    }

    fn remove_all(&self, path: &RelPath) -> io::Result<()> {
        let p = self.path(path);
        match fs::symlink_metadata(&p) {
            Ok(m) if m.is_dir() => fs::remove_dir_all(&p),
            Ok(_) => fs::remove_file(&p),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn read_link(&self, path: &RelPath) -> io::Result<String> {
        let t = fs::read_link(self.path(path))?;
        t.into_os_string()
            .into_string()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "symlink target is not UTF-8"))
    }

    fn symlink(&self, target: &str, path: &RelPath) -> io::Result<()> {
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(target, self.path(path))
        }
        #[cfg(not(unix))]
        {
            let _ = (target, path);
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "symlinks are not supported here",
            ))
        }
    }

    fn set_mtime(&self, path: &RelPath, mtime: Timestamp) -> io::Result<()> {
        let since = std::time::Duration::new(mtime.secs.unsigned_abs(), 0);
        let t = if mtime.secs >= 0 {
            std::time::UNIX_EPOCH + since
        } else {
            std::time::UNIX_EPOCH - since
        } + std::time::Duration::from_nanos(mtime.nanos.into());
        fs::set_times_nofollow(self.path(path), fs::FileTimes::new().set_modified(t))
    }

    fn set_mode(&self, path: &RelPath, mode: u32) -> io::Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(self.path(path), fs::Permissions::from_mode(mode & 0o7777))
        }
        #[cfg(not(unix))]
        {
            let _ = (path, mode);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_files_and_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let b = Local::new(dir.path());
        let p = RelPath::new("deep/er/file").unwrap();
        let f = b.open_write(&p).unwrap();
        f.write_all_at(b"world", 6).unwrap();
        f.write_all_at(b"hello ", 0).unwrap();
        drop(f);
        let mut buf = [0u8; 11];
        b.open_read(&p).unwrap().read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"hello world");

        let t = Timestamp {
            secs: 1_600_000_000,
            nanos: 5,
        };
        b.set_mtime(&p, t).unwrap();
        b.set_mode(&p, 0o640).unwrap();
        let m = b.stat(&p).unwrap().unwrap();
        assert_eq!((m.kind, m.size, m.mtime.secs, m.mode), (Kind::File, 11, t.secs, 0o640));
        assert_eq!(b.stat(&RelPath::new("missing").unwrap()).unwrap(), None);

        let before = m.identity;
        b.open_write(&p).unwrap().write_all_at(b"H", 0).unwrap();
        assert_ne!(b.stat(&p).unwrap().unwrap().identity, before);
    }

    #[cfg(unix)]
    #[test]
    fn handles_symlinks_without_following() {
        let dir = tempfile::tempdir().unwrap();
        let b = Local::new(dir.path());
        let link = RelPath::new("link").unwrap();
        b.symlink("does/not/exist", &link).unwrap();
        assert_eq!(b.stat(&link).unwrap().unwrap().kind, Kind::Symlink);
        assert_eq!(b.read_link(&link).unwrap(), "does/not/exist");
        b.set_mtime(&link, Timestamp { secs: 1, nanos: 0 }).unwrap();
        b.remove_all(&link).unwrap();
        assert!(b.stat(&link).unwrap().is_none());
    }
}
