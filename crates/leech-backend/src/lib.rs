//! Storage backends: where leech lists, reads and writes files.
//!
//! A [`Backend`] is rooted somewhere (a directory, later a bucket or a remote
//! account) and addresses everything below that root by [`RelPath`]. The
//! methods are synchronous and meant to be called from blocking threads; the
//! engine reads and writes 16 KiB blocks at random offsets, which local disks
//! serve best through positioned reads and writes on open handles.

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

mod local;

pub use local::Local;

/// A validated path below a backend's root: `/`-separated components, none of
/// them empty, `.` or `..`. The empty path is the root itself.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Default, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RelPath(String);

impl RelPath {
    pub fn root() -> RelPath {
        RelPath(String::new())
    }

    pub fn new(s: &str) -> io::Result<RelPath> {
        let s = s.trim_matches('/');
        if s.is_empty() {
            return Ok(RelPath::root());
        }
        if let Some(bad) = s.split('/').find(|c| !is_valid_component(c)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid path component {bad:?} in {s:?}"),
            ));
        }
        Ok(RelPath(s.to_string()))
    }

    pub fn from_components<S: AsRef<str>>(parts: &[S]) -> io::Result<RelPath> {
        let mut p = RelPath::root();
        for c in parts {
            p = p.join(c.as_ref())?;
        }
        Ok(p)
    }

    pub fn join(&self, component: &str) -> io::Result<RelPath> {
        if !is_valid_component(component) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid path component {component:?}"),
            ));
        }
        Ok(RelPath(if self.0.is_empty() {
            component.to_string()
        } else {
            format!("{}/{component}", self.0)
        }))
    }

    /// Joins a relative path below this one.
    pub fn join_rel(&self, other: &RelPath) -> RelPath {
        match (self.0.is_empty(), other.0.is_empty()) {
            (true, _) => other.clone(),
            (_, true) => self.clone(),
            _ => RelPath(format!("{}/{}", self.0, other.0)),
        }
    }

    pub fn is_root(&self) -> bool {
        self.0.is_empty()
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn components(&self) -> impl Iterator<Item = &str> {
        self.0.split('/').filter(|c| !c.is_empty())
    }

    pub fn parent(&self) -> Option<RelPath> {
        if self.0.is_empty() {
            return None;
        }
        Some(match self.0.rfind('/') {
            Some(i) => RelPath(self.0[..i].to_string()),
            None => RelPath::root(),
        })
    }

    pub fn file_name(&self) -> Option<&str> {
        self.0.rsplit('/').next().filter(|s| !s.is_empty())
    }

    /// Whether `self` is `other` or lies below it.
    pub fn starts_with(&self, other: &RelPath) -> bool {
        other.0.is_empty()
            || self.0 == other.0
            || (self.0.starts_with(&other.0) && self.0.as_bytes().get(other.0.len()) == Some(&b'/'))
    }
}

fn is_valid_component(c: &str) -> bool {
    !(c.is_empty() || c == "." || c == ".." || c.contains('/') || c.contains('\0'))
}

impl fmt::Display for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            f.write_str(".")
        } else {
            f.write_str(&self.0)
        }
    }
}

impl fmt::Debug for RelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

impl TryFrom<String> for RelPath {
    type Error = io::Error;
    fn try_from(s: String) -> io::Result<RelPath> {
        RelPath::new(&s)
    }
}

impl From<RelPath> for String {
    fn from(p: RelPath) -> String {
        p.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    File,
    Dir,
    Symlink,
    /// Sockets, devices and FIFOs: listed, never transferred.
    Other,
}

/// A point in time as seconds and nanoseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, serde::Serialize, serde::Deserialize)]
pub struct Timestamp {
    pub secs: i64,
    pub nanos: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Meta {
    pub kind: Kind,
    pub size: u64,
    pub mtime: Timestamp,
    /// Permission bits (`0o7777`).
    pub mode: u32,
    /// Changes whenever the content can have: device, inode, size and
    /// change time. Used to key cached piece hashes.
    pub identity: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct DirEntry {
    pub name: String,
    pub meta: Meta,
}

/// A file open for positioned reads.
pub trait ReadAt: Send + Sync {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;

    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read_at(buf, offset) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// A file open for positioned reads and writes.
pub trait WriteAt: ReadAt {
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;
    fn set_len(&self, len: u64) -> io::Result<()>;
    fn sync_all(&self) -> io::Result<()>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Capabilities {
    pub symlinks: bool,
    pub permissions: bool,
    /// Files can be written at arbitrary offsets in any order.
    pub random_writes: bool,
}

pub trait Backend: Send + Sync + fmt::Debug {
    /// Where this backend points, for messages.
    fn describe(&self) -> String;

    fn capabilities(&self) -> Capabilities;

    /// Metadata for `path` without following a final symlink; `None` when
    /// nothing is there.
    fn stat(&self, path: &RelPath) -> io::Result<Option<Meta>>;

    /// The entries of directory `path`. An entry that could not be read
    /// (a name that is not UTF-8, say) is an error in the list rather than a
    /// failure of the whole listing.
    fn read_dir(&self, path: &RelPath) -> io::Result<Vec<io::Result<DirEntry>>>;

    fn open_read(&self, path: &RelPath) -> io::Result<Box<dyn ReadAt>>;

    /// Opens `path` for reading and writing, creating it and its parents if
    /// needed. Never truncates.
    fn open_write(&self, path: &RelPath) -> io::Result<Box<dyn WriteAt>>;

    fn create_dir_all(&self, path: &RelPath) -> io::Result<()>;

    /// Moves `from` over `to`, replacing a file there atomically.
    fn rename(&self, from: &RelPath, to: &RelPath) -> io::Result<()>;

    fn remove_file(&self, path: &RelPath) -> io::Result<()>;

    /// Removes an empty directory.
    fn remove_dir(&self, path: &RelPath) -> io::Result<()>;

    /// Removes `path` and everything below it.
    fn remove_all(&self, path: &RelPath) -> io::Result<()>;

    fn read_link(&self, path: &RelPath) -> io::Result<String>;

    fn symlink(&self, target: &str, path: &RelPath) -> io::Result<()>;

    /// Sets the modification time, of a symlink itself if `path` is one.
    fn set_mtime(&self, path: &RelPath, mtime: Timestamp) -> io::Result<()>;

    fn set_mode(&self, path: &RelPath, mode: u32) -> io::Result<()>;
}

/// Everything found below a directory by [`walk`].
#[derive(Debug, Default)]
pub struct Walk {
    /// Entries below the root, paths relative to it, sorted by path.
    pub entries: Vec<(RelPath, Meta)>,
    /// Directories that could not be listed, or entries in them that could
    /// not be read. A listing with errors is incomplete, so nothing should be
    /// deleted on the strength of it.
    pub errors: Vec<(RelPath, io::Error)>,
}

/// Lists everything below `root` (not following symlinks) with `threads`
/// directories read at once. Names that are not valid [`RelPath`]
/// components (not UTF-8, for instance) are reported as errors and skipped.
pub fn walk(backend: &dyn Backend, root: &RelPath, threads: usize) -> Walk {
    walk_filtered(backend, root, threads, &|_, _| true)
}

/// [`walk`], leaving out entries for which `keep` (given the path relative
/// to `root`) is false. A directory left out is not descended into.
pub fn walk_filtered(
    backend: &dyn Backend,
    root: &RelPath,
    threads: usize,
    keep: &(dyn Fn(&RelPath, &Meta) -> bool + Sync),
) -> Walk {
    struct Shared {
        queue: Vec<RelPath>,
        busy: usize,
        result: Walk,
    }
    let shared = Mutex::new(Shared {
        queue: vec![root.clone()],
        busy: 0,
        result: Walk::default(),
    });
    let wake = Condvar::new();
    let listed = AtomicUsize::new(0);

    std::thread::scope(|s| {
        for _ in 0..threads.max(1) {
            s.spawn(|| {
                loop {
                    let dir = {
                        let mut g = shared.lock().unwrap();
                        loop {
                            if let Some(d) = g.queue.pop() {
                                g.busy += 1;
                                break Some(d);
                            }
                            if g.busy == 0 {
                                break None;
                            }
                            g = wake.wait(g).unwrap();
                        }
                    };
                    let Some(dir) = dir else {
                        wake.notify_all();
                        return;
                    };
                    let listing = backend.read_dir(&dir);
                    listed.fetch_add(1, Ordering::Relaxed);
                    let mut g = shared.lock().unwrap();
                    match listing {
                        Ok(entries) => {
                            for e in entries {
                                let (path, e) = match e.and_then(|e| Ok((dir.join(&e.name)?, e))) {
                                    Ok(found) => found,
                                    Err(err) => {
                                        g.result.errors.push((path_below(root, &dir), err));
                                        continue;
                                    }
                                };
                                let rel = path_below(root, &path);
                                if !keep(&rel, &e.meta) {
                                    continue;
                                }
                                if e.meta.kind == Kind::Dir {
                                    g.queue.push(path);
                                }
                                g.result.entries.push((rel, e.meta));
                            }
                        }
                        Err(err) => g.result.errors.push((path_below(root, &dir), err)),
                    }
                    g.busy -= 1;
                    drop(g);
                    wake.notify_all();
                }
            });
        }
    });

    let mut result = shared.into_inner().unwrap().result;
    result.entries.sort_by(|a, b| a.0.cmp(&b.0));
    result
}

fn path_below(root: &RelPath, path: &RelPath) -> RelPath {
    if root.is_root() {
        return path.clone();
    }
    RelPath(path.0[root.0.len()..].trim_start_matches('/').to_string())
}

/// A small cache of open handles, so a file is not reopened for every block.
pub struct HandleCache<H: ?Sized> {
    capacity: usize,
    entries: Mutex<Vec<(usize, Arc<H>)>>,
}

impl<H: ?Sized> HandleCache<H> {
    pub fn new(capacity: usize) -> Self {
        HandleCache {
            capacity: capacity.max(1),
            entries: Mutex::new(Vec::new()),
        }
    }

    /// The handle for `key`, opening it with `open` on a miss. The most
    /// recently used handles are kept.
    pub fn get_or_open(&self, key: usize, open: impl FnOnce() -> io::Result<Arc<H>>) -> io::Result<Arc<H>> {
        {
            let mut g = self.entries.lock().unwrap();
            if let Some(i) = g.iter().position(|(k, _)| *k == key) {
                let e = g.remove(i);
                let h = e.1.clone();
                g.push(e);
                return Ok(h);
            }
        }
        let h = open()?;
        let mut g = self.entries.lock().unwrap();
        if !g.iter().any(|(k, _)| *k == key) {
            if g.len() >= self.capacity {
                g.remove(0);
            }
            g.push((key, h.clone()));
        }
        Ok(h)
    }

    pub fn evict(&self, key: usize) {
        self.entries.lock().unwrap().retain(|(k, _)| *k != key);
    }

    pub fn clear(&self) {
        self.entries.lock().unwrap().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relpaths_validate_and_compose() {
        let p = RelPath::new("/a/b/").unwrap();
        assert_eq!(p.as_str(), "a/b");
        assert_eq!(p.parent().unwrap().as_str(), "a");
        assert_eq!(p.file_name(), Some("b"));
        assert!(RelPath::new("a/../b").is_err());
        assert!(RelPath::new("a//b").is_err());
        assert!(p.starts_with(&RelPath::new("a").unwrap()));
        assert!(!RelPath::new("ab").unwrap().starts_with(&RelPath::new("a").unwrap()));
        assert_eq!(RelPath::root().join("x").unwrap().as_str(), "x");
        assert_eq!(RelPath::root().parent(), None);
        assert_eq!(String::from(p), "a/b");
    }

    #[test]
    fn walks_in_parallel_and_sorts() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..20 {
            let d = dir.path().join(format!("d{i}")).join("sub");
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("f"), [i as u8; 3]).unwrap();
        }
        let b = Local::new(dir.path());
        let w = walk(&b, &RelPath::root(), 4);
        assert!(w.errors.is_empty());
        assert_eq!(w.entries.len(), 60);
        assert!(w.entries.windows(2).all(|p| p[0].0 < p[1].0));
        let sub = walk(&b, &RelPath::new("d3").unwrap(), 2);
        let names: Vec<_> = sub.entries.iter().map(|e| e.0.as_str().to_string()).collect();
        assert_eq!(names, ["sub", "sub/f"]);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_name_that_is_not_utf8_is_reported_not_fatal() {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("fine"), b"x").unwrap();
        std::fs::write(dir.path().join(std::ffi::OsStr::from_bytes(b"bad\xff")), b"x").unwrap();
        let w = walk(&Local::new(dir.path()), &RelPath::root(), 2);
        assert_eq!(w.entries.len(), 1);
        assert_eq!(w.entries[0].0.as_str(), "fine");
        assert_eq!(w.errors.len(), 1);
    }

    #[test]
    fn handle_cache_keeps_recent_entries() {
        let cache = HandleCache::<u32>::new(2);
        let opens = AtomicUsize::new(0);
        let open = |v| {
            opens.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::new(v))
        };
        cache.get_or_open(1, || open(1)).unwrap();
        cache.get_or_open(2, || open(2)).unwrap();
        cache.get_or_open(1, || open(1)).unwrap();
        cache.get_or_open(3, || open(3)).unwrap();
        cache.get_or_open(1, || open(1)).unwrap();
        assert_eq!(opens.load(Ordering::Relaxed), 3);
        cache.get_or_open(2, || open(2)).unwrap();
        assert_eq!(opens.load(Ordering::Relaxed), 4);
    }
}
