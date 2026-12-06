//! `--watch`: waiting for a source to change, so a copy can run again for
//! as long as leech is left running. The source's end runs the watcher:
//! this process for a local source, `leech serve` for one on a host.
//!
//! The native watcher (inotify, FSEvents) is used where it can cover the
//! tree. Where it cannot (a watch limit reached, a file system without
//! change notification, an error from the platform), the tree is rescanned
//! every [`POLL`] instead, and the watcher says so once.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use leech_backend::{Kind, RelPath};
use notify::{EventKind, RecursiveMode, Watcher as _};
use tokio::sync::mpsc;

use crate::filter::Filter;

/// Changes closer together than this are taken as one.
const SETTLE: Duration = Duration::from_millis(300);

/// How often a tree the native watcher cannot cover is rescanned.
/// `LEECH_WATCH_POLL` (seconds) forces rescanning at that interval, for
/// tests.
const POLL: Duration = Duration::from_secs(10);

enum Msg {
    Path(PathBuf),
    /// The platform dropped events: anything may have changed.
    Rescan,
    /// The native watcher failed, and can no longer be relied on.
    Failed(notify::Error),
}

pub struct Watcher {
    _inner: Box<dyn notify::Watcher + Send>,
    tx: mpsc::UnboundedSender<Msg>,
    rx: mpsc::UnboundedReceiver<Msg>,
    /// The source directory, or for one file the directory holding it.
    root: PathBuf,
    /// For one file, its name.
    file: Option<std::ffi::OsString>,
    mode: RecursiveMode,
    filter: Filter,
    /// Rescanning rather than notified of changes.
    polling: bool,
    /// Why rescanning started, until it has been said.
    notice: Option<String>,
}

impl Watcher {
    /// Watches `src`, a directory (and everything below it) or one file,
    /// ignoring what `filter` leaves out of a copy. It may take a while on
    /// a large tree.
    pub fn new(src: &Path, filter: Filter) -> anyhow::Result<Watcher> {
        let forced = std::env::var("LEECH_WATCH_POLL")
            .ok()
            .and_then(|s| s.parse().ok())
            .map(Duration::from_secs);
        Watcher::with(src, filter, forced)
    }

    fn with(src: &Path, filter: Filter, forced: Option<Duration>) -> anyhow::Result<Watcher> {
        let src = src
            .canonicalize()
            .with_context(|| format!("{}: cannot watch", src.display()))?;
        let (root, file, mode) = if src.is_dir() {
            (src, None, RecursiveMode::Recursive)
        } else {
            // A file is watched through its directory: editors replace a
            // file rather than write to it, which ends a watch on the file.
            let parent = src.parent().context("watching a file with no directory")?.to_path_buf();
            (
                parent,
                src.file_name().map(|n| n.to_owned()),
                RecursiveMode::NonRecursive,
            )
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let native = match forced {
            Some(_) => Err("LEECH_WATCH_POLL is set".to_string()),
            None => native(&root, mode, &tx).map_err(|e| why(&e)),
        };
        let (inner, notice): (Box<dyn notify::Watcher + Send>, _) = match native {
            Ok(w) => (Box::new(w), None),
            Err(why) => {
                let every = forced.unwrap_or(POLL);
                let w = poller(&root, mode, &tx, every)?;
                (Box::new(w), Some(notice(&root, &why, every)))
            }
        };
        Ok(Watcher {
            _inner: inner,
            tx,
            rx,
            root,
            file,
            mode,
            filter,
            polling: notice.is_some(),
            notice,
        })
    }

    /// Why the watcher is rescanning rather than notified of changes, once.
    pub fn notice(&mut self) -> Option<String> {
        self.notice.take()
    }

    /// Waits for a change a copy would carry, then for changes to stop
    /// arriving for a moment, so a burst of them is one copy.
    pub async fn changed(&mut self) -> anyhow::Result<()> {
        loop {
            let m = self.rx.recv().await.context("watching for changes stopped")?;
            if self.counts(m).await? {
                break;
            }
        }
        loop {
            match tokio::time::timeout(SETTLE, self.rx.recv()).await {
                Ok(Some(m)) => {
                    self.counts(m).await?;
                }
                Ok(None) => anyhow::bail!("watching for changes stopped"),
                Err(_) => return Ok(()),
            }
        }
    }

    /// Whether `m` is a change worth a copy, falling back to rescanning
    /// when the native watcher fails.
    async fn counts(&mut self, m: Msg) -> anyhow::Result<bool> {
        Ok(match m {
            Msg::Path(p) => self.wanted(&p),
            Msg::Rescan => true,
            // A rescan that cannot read part of the tree says so each time.
            Msg::Failed(_) if self.polling => false,
            // About one path (a directory gone before it could be watched,
            // say): the watcher still covers the rest, but that path may
            // have changed.
            Msg::Failed(e) if !coverage_lost(&e) => true,
            Msg::Failed(e) => {
                let (root, mode, tx) = (self.root.clone(), self.mode, self.tx.clone());
                let w = tokio::task::spawn_blocking(move || poller(&root, mode, &tx, POLL)).await??;
                self._inner = Box::new(w);
                self.polling = true;
                self.notice = Some(notice(&self.root, &why(&e), POLL));
                // What changed while the watcher was failing is unknown.
                true
            }
        })
    }

    fn wanted(&self, p: &Path) -> bool {
        let Ok(rel) = p.strip_prefix(&self.root) else {
            // Some platforms report the root itself under another name.
            return self.file.is_none();
        };
        if let Some(name) = &self.file {
            return rel.as_os_str() == name.as_os_str();
        }
        let Some(rel) = rel.to_str() else {
            return true;
        };
        if rel.is_empty() {
            return true;
        }
        !excluded(&self.filter, rel, p.is_dir())
    }
}

fn handler(tx: &mpsc::UnboundedSender<Msg>) -> impl Fn(notify::Result<notify::Event>) + Send + 'static {
    let tx = tx.clone();
    move |res| match res {
        // Dropped events with no path say nothing about where; those with
        // one (FSEvents coalescing below a directory) are filtered by it.
        Ok(e) if e.need_rescan() && e.paths.is_empty() => {
            let _ = tx.send(Msg::Rescan);
        }
        Ok(e) if e.need_rescan() || !matches!(e.kind, EventKind::Access(_)) => {
            for p in e.paths {
                let _ = tx.send(Msg::Path(p));
            }
        }
        Ok(_) => {}
        Err(e) => {
            let _ = tx.send(Msg::Failed(e));
        }
    }
}

fn native(
    root: &Path,
    mode: RecursiveMode,
    tx: &mpsc::UnboundedSender<Msg>,
) -> notify::Result<notify::RecommendedWatcher> {
    let mut w = notify::recommended_watcher(handler(tx))?;
    w.watch(root, mode)?;
    Ok(w)
}

fn poller(
    root: &Path,
    mode: RecursiveMode,
    tx: &mpsc::UnboundedSender<Msg>,
    every: Duration,
) -> anyhow::Result<notify::PollWatcher> {
    let mut w = notify::PollWatcher::new(handler(tx), notify::Config::default().with_poll_interval(every))
        .context("starting to rescan for changes")?;
    w.watch(root, mode)
        .with_context(|| format!("{}: cannot watch", root.display()))?;
    Ok(w)
}

/// Whether `e` means the native watcher no longer covers the tree, rather
/// than that one path could not be watched.
fn coverage_lost(e: &notify::Error) -> bool {
    match &e.kind {
        notify::ErrorKind::MaxFilesWatch | notify::ErrorKind::Generic(_) => true,
        notify::ErrorKind::Io(io) => io.kind() != std::io::ErrorKind::NotFound,
        _ => false,
    }
}

fn why(e: &notify::Error) -> String {
    match e.kind {
        notify::ErrorKind::MaxFilesWatch => {
            "the limit on watches is reached; raising fs.inotify.max_user_watches lifts it".into()
        }
        _ => e.to_string(),
    }
}

fn notice(root: &Path, why: &str, every: Duration) -> String {
    format!(
        "{}: cannot be watched for changes ({why}); rescanning every {}s instead",
        root.display(),
        every.as_secs()
    )
}

/// Whether `rel` lies in, or is, something `filter` leaves out.
fn excluded(filter: &Filter, rel: &str, is_dir: bool) -> bool {
    let parts: Vec<&str> = rel.split('/').collect();
    for i in 1..=parts.len() {
        let Ok(path) = RelPath::new(&parts[..i].join("/")) else {
            return false;
        };
        let kind = if i < parts.len() || is_dir {
            Kind::Dir
        } else {
            Kind::File
        };
        if filter.excludes(&path, kind) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::FilterSpec;

    fn filter(patterns: &[&str]) -> Filter {
        Filter::new(&FilterSpec {
            exclude: patterns.iter().map(|p| p.to_string()).collect(),
        })
        .unwrap()
    }

    #[test]
    fn ignores_what_a_copy_leaves_out() {
        let f = filter(&["node_modules", "*.tmp", "/build"]);
        assert!(excluded(&f, "node_modules/x/y.js", false));
        assert!(excluded(&f, "a/b.tmp", false));
        assert!(excluded(&f, "build/out", false));
        assert!(excluded(&f, "dir/.photo.jpg.leech.part", false));
        assert!(!excluded(&f, "src/build/out", false));
        assert!(!excluded(&f, "src/main.rs", false));
    }

    #[tokio::test]
    async fn sees_a_new_file_and_settles() {
        let t = tempfile::tempdir().unwrap();
        let mut w = Watcher::with(t.path(), filter(&["*.tmp"]), None).unwrap();
        assert!(w.notice().is_none());
        // FSEvents can report the directory's own creation, made just
        // before watching began.
        let _ = tokio::time::timeout(Duration::from_millis(800), w.changed()).await;
        std::fs::write(t.path().join("skip.tmp"), b"x").unwrap();
        let quiet = tokio::time::timeout(Duration::from_millis(800), w.changed()).await;
        assert!(quiet.is_err(), "an excluded file counted as a change");
        std::fs::write(t.path().join("new.txt"), b"x").unwrap();
        tokio::time::timeout(Duration::from_secs(5), w.changed())
            .await
            .expect("no change seen")
            .unwrap();
    }

    #[tokio::test]
    async fn a_burst_of_changes_is_one() {
        let t = tempfile::tempdir().unwrap();
        let mut w = Watcher::with(t.path(), filter(&[]), None).unwrap();
        let root = t.path().canonicalize().unwrap();
        let _ = tokio::time::timeout(Duration::from_millis(800), w.changed()).await;
        for i in 0..5 {
            w.tx.send(Msg::Path(root.join(format!("f{i}")))).unwrap();
        }
        tokio::time::timeout(Duration::from_secs(2), w.changed())
            .await
            .expect("no change seen")
            .unwrap();
        let again = tokio::time::timeout(Duration::from_millis(600), w.changed()).await;
        assert!(again.is_err(), "one burst counted twice");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rescans_when_it_cannot_watch() {
        let t = tempfile::tempdir().unwrap();
        let mut w = Watcher::with(t.path(), filter(&[]), Some(Duration::from_secs(1))).unwrap();
        assert!(w.notice().is_some_and(|n| n.contains("rescanning every 1s")));
        assert!(w.notice().is_none(), "said twice");
        std::fs::write(t.path().join("new.txt"), b"x").unwrap();
        tokio::time::timeout(Duration::from_secs(5), w.changed())
            .await
            .expect("no change seen")
            .unwrap();
    }

    #[tokio::test]
    async fn a_path_that_cannot_be_watched_is_a_change_not_a_fallback() {
        let t = tempfile::tempdir().unwrap();
        let mut w = Watcher::with(t.path(), filter(&[]), None).unwrap();
        let _ = tokio::time::timeout(Duration::from_millis(800), w.changed()).await;
        w.tx.send(Msg::Failed(
            notify::Error::new(notify::ErrorKind::PathNotFound).add_path(t.path().join("gone")),
        ))
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), w.changed())
            .await
            .expect("the failure was not a change")
            .unwrap();
        assert!(!w.polling);
        assert!(w.notice().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failing_watcher_gives_way_to_rescanning() {
        let t = tempfile::tempdir().unwrap();
        let mut w = Watcher::with(t.path(), filter(&[]), None).unwrap();
        w.tx.send(Msg::Failed(notify::Error::new(notify::ErrorKind::MaxFilesWatch)))
            .unwrap();
        // What happened while it failed is unknown, so it counts as a change.
        tokio::time::timeout(Duration::from_secs(2), w.changed())
            .await
            .expect("the failure was not a change")
            .unwrap();
        assert!(w.notice().is_some_and(|n| n.contains("max_user_watches")));
        w.tx.send(Msg::Failed(notify::Error::generic("again"))).unwrap();
        let quiet = tokio::time::timeout(Duration::from_millis(600), w.changed()).await;
        assert!(quiet.is_err(), "a failure while rescanning counted");
        assert!(w.notice().is_none());
    }
}
