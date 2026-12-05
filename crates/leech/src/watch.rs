//! `--watch`: waiting for a local source to change, so a copy can run again
//! for as long as leech is left running.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use leech_backend::{Kind, RelPath};
use notify::{EventKind, RecursiveMode, Watcher as _};
use tokio::sync::mpsc;

use crate::filter::Filter;

/// Changes closer together than this are taken as one.
const SETTLE: Duration = Duration::from_millis(300);

pub struct Watcher {
    _inner: notify::RecommendedWatcher,
    rx: mpsc::UnboundedReceiver<PathBuf>,
    /// The source directory, or for one file the directory holding it.
    root: PathBuf,
    /// For one file, its name.
    file: Option<std::ffi::OsString>,
    filter: Filter,
}

impl Watcher {
    /// Watches `src`, a directory (and everything below it) or one file,
    /// ignoring what `filter` leaves out of a copy.
    pub fn new(src: &Path, filter: Filter) -> anyhow::Result<Watcher> {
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
        let mut inner = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if let Ok(event) = res
                && !matches!(event.kind, EventKind::Access(_))
            {
                for p in event.paths {
                    let _ = tx.send(p);
                }
            }
        })
        .context("starting to watch for changes")?;
        inner
            .watch(&root, mode)
            .with_context(|| format!("{}: cannot watch", root.display()))?;
        Ok(Watcher {
            _inner: inner,
            rx,
            root,
            file,
            filter,
        })
    }

    /// Waits for a change a copy would carry, then for changes to stop
    /// arriving for a moment, so a burst of them is one copy.
    pub async fn changed(&mut self) -> anyhow::Result<()> {
        loop {
            let p = self.rx.recv().await.context("watching for changes stopped")?;
            if self.wanted(&p) {
                break;
            }
        }
        loop {
            match tokio::time::timeout(SETTLE, self.rx.recv()).await {
                Ok(Some(_)) => continue,
                Ok(None) => anyhow::bail!("watching for changes stopped"),
                Err(_) => return Ok(()),
            }
        }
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
        let mut w = Watcher::new(t.path(), filter(&["*.tmp"])).unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::write(t.path().join("skip.tmp"), b"x").unwrap();
        let quiet = tokio::time::timeout(Duration::from_millis(800), w.changed()).await;
        assert!(quiet.is_err(), "an excluded file counted as a change");
        std::fs::write(t.path().join("new.txt"), b"x").unwrap();
        tokio::time::timeout(Duration::from_secs(5), w.changed())
            .await
            .expect("no change seen")
            .unwrap();
    }
}
