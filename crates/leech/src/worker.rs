//! One end of a transfer: carries out control requests against the local
//! file system. `leech serve` runs one for the far end of an SSH connection;
//! a local path gets one in process.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::Context;
use leech_backend::{Backend, Kind, Local, RelPath, walk_filtered};
use leech_engine::tls::{Identity, Pinned};
use leech_torrent::create::Progress;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{Mutex, mpsc};

use crate::filter::Filter;
use crate::proto::{
    ApplyReply, Changes, Entry, Event, FilterSpec, HelloReply, ListEntry, ManifestReply, Op, PROTOCOL, Request,
    StatReply,
};
use crate::recv::{self, Receiving};
use crate::send::{self, Prepared, Sending};

pub struct Worker {
    identity: Identity,
    events: mpsc::UnboundedSender<Event>,
    state: Mutex<State>,
    /// The source `watch` watches. Kept through `stop`, which ends a copy
    /// but not the watch between copies.
    watching: std::sync::Mutex<Option<Watching>>,
}

/// A source being watched, its watcher running on a task of its own so
/// that changes are counted whether or not anyone is asking.
struct Watching {
    seen: tokio::sync::watch::Receiver<Seen>,
    task: tokio::task::AbortHandle,
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Debug, Clone, Default)]
struct Seen {
    count: u64,
    /// Why the watch fell back to rescanning, and at which count.
    notice: Option<(u64, String)>,
    /// Why the watch ended.
    stopped: Option<String>,
}

#[derive(Default)]
struct State {
    building: Option<Arc<Progress>>,
    /// Torrents built, by batch: the one being sent and the one built
    /// ahead of it.
    prepared: Vec<(u32, Prepared)>,
    sending: Option<Sending>,
    receiving: Option<(u32, Arc<Receiving>)>,
    /// Set by `stop`, so a `receive` still checking files when it came does
    /// not start afterwards.
    stopped: bool,
}

/// `~` and `~/…` are below the home directory; an empty path is the
/// current directory, which over SSH is the home directory too.
pub fn expand(path: &str) -> PathBuf {
    if path.is_empty() {
        return PathBuf::from(".");
    }
    if (path == "~" || path.starts_with("~/"))
        && let Some(home) = std::env::var_os("HOME")
    {
        return PathBuf::from(home).join(path[1..].trim_start_matches('/'));
    }
    PathBuf::from(path)
}

fn reply(v: impl Serialize) -> anyhow::Result<Value> {
    Ok(serde_json::to_value(v)?)
}

fn parse_fingerprint(hex: &str) -> anyhow::Result<[u8; 32]> {
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| hex.get(i..i + 2).and_then(|b| u8::from_str_radix(b, 16).ok()))
        .collect::<Option<_>>()
        .context("bad TLS fingerprint")?;
    bytes.try_into().ok().context("bad TLS fingerprint length")
}

fn threads() -> usize {
    std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(4, 16)
}

impl Worker {
    pub fn new(events: mpsc::UnboundedSender<Event>) -> anyhow::Result<Worker> {
        Ok(Worker {
            identity: Identity::generate().context("making a TLS certificate")?,
            events,
            state: Mutex::new(State::default()),
            watching: std::sync::Mutex::new(None),
        })
    }

    fn pinned(&self, peer: Option<&str>) -> anyhow::Result<Option<Pinned>> {
        peer.map(|fp| Ok(Pinned::new(&self.identity, parse_fingerprint(fp)?)?))
            .transpose()
    }

    pub async fn handle(&self, req: Request) -> anyhow::Result<Value> {
        match req {
            Request::Hello => reply(HelloReply {
                protocol: PROTOCOL.into(),
                version: env!("CARGO_PKG_VERSION").into(),
                fingerprint: leech_torrent::hex(&self.identity.fingerprint()),
            }),
            Request::Stat { path, follow } => {
                let path = expand(&path);
                reply(tokio::task::spawn_blocking(move || stat(&path, follow)).await??)
            }
            Request::Manifest { root, filter } => {
                let filter = Filter::new(&filter)?;
                let root = expand(&root);
                reply(tokio::task::spawn_blocking(move || manifest(root, &filter)).await?)
            }
            Request::Build {
                root,
                files,
                batch,
                piece_length,
            } => self.build(&root, files, batch, piece_length).await,
            Request::Seed {
                batch,
                net,
                tls,
                limit,
                peers,
            } => {
                let pinned = self.pinned(tls.as_deref())?;
                let mut st = self.state.lock().await;
                let (_, prepared) = st
                    .prepared
                    .iter()
                    .find(|(b, _)| *b == batch)
                    .context("nothing has been built to send")?;
                let (sending, started) =
                    send::seed(prepared, &net, pinned.as_ref(), limit, peers, self.stamped(batch)).await?;
                if let Some(old) = st.sending.replace(sending) {
                    old.stop();
                }
                reply(started)
            }
            Request::Receive {
                batch,
                root,
                info,
                files,
                net,
                tls,
                limit,
            } => {
                let pinned = self.pinned(tls.as_deref())?;
                self.state.lock().await.stopped = false;
                let (receiving, started) =
                    recv::receive(&root, &info, files, &net, pinned.as_ref(), limit, self.stamped(batch)).await?;
                let mut st = self.state.lock().await;
                if st.stopped {
                    receiving.stop();
                    anyhow::bail!("stopped");
                }
                if let Some((_, old)) = st.receiving.replace((batch, Arc::new(receiving))) {
                    old.stop();
                }
                reply(started)
            }
            Request::Wait => {
                let r = self.state.lock().await.receiving.as_ref().map(|(_, r)| r.clone());
                let r = r.context("nothing is being received")?;
                reply(r.wait().await.map_err(anyhow::Error::msg)?)
            }
            Request::GiveUp { batch, pieces, reason } => {
                if let Some((b, r)) = &self.state.lock().await.receiving
                    && *b == batch
                {
                    r.give_up(pieces, reason);
                }
                reply(())
            }
            // A host session handles Bye itself; elsewhere it is Stop.
            Request::Claim { .. } => reply(()),
            Request::Stop | Request::Bye => {
                self.stop().await;
                reply(())
            }
            Request::Apply { root, ops } => {
                let backend = Local::new(expand(&root));
                reply(tokio::task::spawn_blocking(move || apply(&backend, &ops)).await?)
            }
            Request::List { path } => {
                let path = expand(&path);
                reply(tokio::task::spawn_blocking(move || list(&path)).await??)
            }
            Request::Watch { path, filter } => self.watch(&path, &filter).await,
            Request::Changed { after, now } => {
                let seen = self.watching.lock().unwrap().as_ref().map(|w| w.seen.clone());
                let mut seen = seen.context(crate::proto::NOT_WATCHING)?;
                let now = seen
                    .wait_for(|s| now || s.count > after || s.stopped.is_some())
                    .await
                    .map_err(|_| anyhow::anyhow!("watching for changes stopped"))?
                    .clone();
                if let Some(why) = now.stopped {
                    anyhow::bail!(why);
                }
                reply(Changes {
                    count: now.count,
                    notice: now.notice.filter(|(at, _)| *at > after).map(|(_, n)| n),
                })
            }
        }
    }

    /// Stops hashing, sending and receiving.
    pub async fn stop(&self) {
        let mut st = self.state.lock().await;
        st.stopped = true;
        if let Some(p) = &st.building {
            p.cancel.store(true, Ordering::Relaxed);
        }
        if let Some(s) = st.sending.take() {
            s.stop();
        }
        if let Some((_, r)) = st.receiving.take() {
            r.stop();
        }
    }

    /// Where the events of work on `batch` go: on to the other end, marked
    /// with the batch.
    fn stamped(&self, batch: u32) -> mpsc::UnboundedSender<Event> {
        if batch == 0 {
            return self.events.clone();
        }
        let (tx, mut rx) = mpsc::unbounded_channel();
        let out = self.events.clone();
        tokio::spawn(async move {
            while let Some(mut e) = rx.recv().await {
                match &mut e {
                    Event::Hashing { batch: b, .. } | Event::Unreadable { batch: b, .. } => *b = batch,
                    Event::Progress(s) => s.batch = batch,
                    _ => {}
                }
                if out.send(e).is_err() {
                    break;
                }
            }
        });
        tx
    }

    async fn watch(&self, path: &str, filter: &FilterSpec) -> anyhow::Result<Value> {
        let filter = Filter::new(filter)?;
        let path = expand(path);
        let mut w = tokio::task::spawn_blocking(move || crate::watch::Watcher::new(&path, filter)).await??;
        let notice = w.notice();
        let (tx, seen) = tokio::sync::watch::channel(Seen::default());
        let task = tokio::spawn(async move {
            loop {
                match w.changed().await {
                    Ok(()) => {
                        let notice = w.notice();
                        tx.send_modify(|s| {
                            s.count += 1;
                            if let Some(n) = notice {
                                s.notice = Some((s.count, n));
                            }
                        });
                    }
                    Err(e) => {
                        tx.send_modify(|s| s.stopped = Some(format!("{e:#}")));
                        break;
                    }
                }
            }
        })
        .abort_handle();
        *self.watching.lock().unwrap() = Some(Watching { seen, task });
        reply(Changes { count: 0, notice })
    }

    /// Builds the torrent of `batch`. It may run while the batch before it
    /// is sent or received: neither holds the state while it works.
    async fn build(
        &self,
        root: &str,
        files: Vec<RelPath>,
        batch: u32,
        piece_length: Option<u64>,
    ) -> anyhow::Result<Value> {
        let backend = Arc::new(Local::new(expand(root)));
        let progress = Arc::new(Progress::default());
        self.state.lock().await.building = Some(progress.clone());
        let events = self.stamped(batch);
        let mut opts = send::private_options();
        opts.piece_length = piece_length;
        if let Some(ms) = std::env::var("LEECH_TEST_BUILD_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
        {
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }
        let result = send::build_reporting(backend, files, opts, progress, move |e| {
            let _ = events.send(e);
        })
        .await;
        let mut st = self.state.lock().await;
        st.building = None;
        let (prepared, built) = result?;
        st.prepared.retain(|(b, _)| *b != batch);
        if let Some(p) = prepared {
            st.prepared.push((batch, p));
        }
        // The batch being sent and the one built ahead of it, at most.
        let keep = st.prepared.len().saturating_sub(2);
        st.prepared.drain(..keep);
        reply(built)
    }
}

fn stat(path: &Path, follow: bool) -> io::Result<Option<StatReply>> {
    let Some(m) = Local::stat_path(path, follow)? else {
        return Ok(None);
    };
    let target = if m.kind == Kind::Symlink {
        Some(link_target(path)?)
    } else {
        None
    };
    Ok(Some(StatReply {
        kind: m.kind,
        size: m.size,
        mtime: m.mtime,
        mode: m.mode,
        target,
    }))
}

fn link_target(path: &Path) -> io::Result<String> {
    std::fs::read_link(path)?
        .into_os_string()
        .into_string()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "symlink target is not UTF-8"))
}

fn shown(path: &RelPath) -> &str {
    if path.is_root() { "." } else { path.as_str() }
}

fn manifest(root: PathBuf, filter: &Filter) -> ManifestReply {
    let backend = Local::new(root);
    let walk = walk_filtered(&backend, &RelPath::root(), threads(), &|p, m| {
        !filter.excludes(p, m.kind)
    });
    let mut errors: Vec<String> = walk.errors.iter().map(|(p, e)| format!("{}: {e}", shown(p))).collect();
    let mut entries = Vec::with_capacity(walk.entries.len());
    for (path, m) in walk.entries {
        let target = if m.kind == Kind::Symlink {
            match backend.read_link(&path) {
                Ok(t) => Some(t),
                Err(e) => {
                    errors.push(format!("{path}: {e}"));
                    continue;
                }
            }
        } else {
            None
        };
        entries.push(Entry {
            path,
            kind: m.kind,
            size: m.size,
            mtime: m.mtime,
            mode: m.mode,
            target,
        });
    }
    ManifestReply { entries, errors }
}

fn remove(backend: &Local, path: &RelPath) -> io::Result<()> {
    match backend.stat(path)? {
        None => Ok(()),
        Some(m) if m.kind == Kind::Dir => backend.remove_all(path),
        Some(_) => backend.remove_file(path),
    }
}

fn apply(backend: &Local, ops: &[Op]) -> ApplyReply {
    let mut failed = Vec::new();
    for op in ops {
        let (path, result) = match op {
            Op::Mkdir { path } => (path, backend.create_dir_all(path)),
            Op::Remove { path } => (path, remove(backend, path)),
            Op::Symlink { path, target } => (
                path,
                path.parent()
                    .map_or(Ok(()), |p| backend.create_dir_all(&p))
                    .and_then(|_| backend.symlink(target, path)),
            ),
            Op::Empty { path } => (path, backend.open_write(path).and_then(|f| f.set_len(0))),
            Op::SetMeta { path, mode, mtime } => (
                path,
                mode.map_or(Ok(()), |m| backend.set_mode(path, m & 0o7777))
                    .and_then(|_| mtime.map_or(Ok(()), |t| backend.set_mtime(path, t))),
            ),
        };
        if let Err(e) = result {
            failed.push((path.clone(), e.to_string()));
        }
    }
    ApplyReply { failed }
}

fn list(path: &Path) -> io::Result<Vec<ListEntry>> {
    let backend = Local::new(path);
    let mut out: Vec<ListEntry> = backend
        .read_dir(&RelPath::root())?
        .into_iter()
        .filter_map(Result::ok)
        .map(|e| ListEntry {
            name: e.name,
            kind: e.meta.kind,
            size: e.meta.size,
            mtime: e.meta.mtime,
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_round_trip() {
        let fp = [0xab; 32];
        assert_eq!(parse_fingerprint(&leech_torrent::hex(&fp)).unwrap(), fp);
        assert!(parse_fingerprint("abc").is_err());
        assert!(parse_fingerprint(&"zz".repeat(32)).is_err());
    }

    #[test]
    fn applies_operations_and_reports_failures() {
        let dir = tempfile::tempdir().unwrap();
        let b = Local::new(dir.path());
        let p = |s: &str| RelPath::new(s).unwrap();
        std::fs::create_dir_all(dir.path().join("old/inner")).unwrap();
        std::fs::write(dir.path().join("old/inner/f"), b"x").unwrap();
        let r = apply(
            &b,
            &[
                Op::Mkdir { path: p("a/b") },
                Op::Empty { path: p("a/b/e") },
                Op::Symlink {
                    path: p("a/l"),
                    target: "b/e".into(),
                },
                Op::Remove { path: p("old") },
                Op::Remove { path: p("never-there") },
                Op::SetMeta {
                    path: p("missing"),
                    mode: Some(0o600),
                    mtime: None,
                },
            ],
        );
        assert_eq!(r.failed.len(), 1);
        assert_eq!(r.failed[0].0, p("missing"));
        assert_eq!(std::fs::metadata(dir.path().join("a/b/e")).unwrap().len(), 0);
        assert_eq!(std::fs::read_link(dir.path().join("a/l")).unwrap(), Path::new("b/e"));
        assert!(!dir.path().join("old").exists());
    }

    #[test]
    fn manifests_leave_out_excluded_entries_and_part_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("keep/node_modules/x")).unwrap();
        std::fs::write(dir.path().join("keep/a.txt"), b"a").unwrap();
        std::fs::write(dir.path().join("keep/.a.txt.leech.part"), b"a").unwrap();
        std::fs::write(dir.path().join("keep/node_modules/x/y"), b"y").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink("a.txt", dir.path().join("keep/link")).unwrap();
        let filter = Filter::new(&crate::proto::FilterSpec {
            exclude: vec!["node_modules/".into()],
        })
        .unwrap();
        let m = manifest(dir.path().to_path_buf(), &filter);
        let paths: Vec<&str> = m.entries.iter().map(|e| e.path.as_str()).collect();
        #[cfg(unix)]
        assert_eq!(paths, ["keep", "keep/a.txt", "keep/link"]);
        #[cfg(unix)]
        assert_eq!(m.entries[2].target.as_deref(), Some("a.txt"));
        assert!(m.errors.is_empty());
    }
}
