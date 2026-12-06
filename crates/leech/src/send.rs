//! Sending: hashing files into a private torrent, then serving it.

use std::io;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use leech_backend::{Backend, HandleCache, Kind, Local, ReadAt, RelPath};
use leech_engine::tls::Pinned;
use leech_engine::{Bitfield, Event as TorrentEvent, FileStorage, Order, Session, Torrent, TorrentSpec};
use leech_torrent::Info;
use leech_torrent::create::{self, Options, PieceCache, Progress, Source, SourceFile};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::hashcache::HashCache;
use crate::net;
use crate::proto::{BuildReply, Entry, Event, Net, PeerProgress, Started};

pub struct Prepared {
    pub info: Arc<Info>,
    pub storage: Arc<FileStorage>,
}

struct BackendSource<'a> {
    backend: &'a dyn Backend,
    paths: &'a [RelPath],
    handles: HandleCache<dyn ReadAt>,
    /// The first file that could not be read in full.
    failed: std::sync::Mutex<Option<(usize, String)>>,
}

impl Source for BackendSource<'_> {
    fn read_at(&self, file: usize, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let read = self
            .handles
            .get_or_open(file, || Ok(Arc::from(self.backend.open_read(&self.paths[file])?)))
            .and_then(|h| h.read_exact_at(buf, offset));
        if let Err(e) = &read {
            let why = if e.kind() == io::ErrorKind::UnexpectedEof {
                "shrank while it was read".to_string()
            } else {
                e.to_string()
            };
            self.failed.lock().unwrap().get_or_insert((file, why));
        }
        read
    }
}

/// Hashes `files` below `backend`'s root into a torrent made with `opts`.
/// Files that are gone, are no longer regular files, or cannot be read in
/// full are left out and reported; when that leaves none, there is no
/// torrent.
pub fn build(
    backend: Arc<Local>,
    files: &[RelPath],
    opts: &Options,
    progress: &Progress,
) -> io::Result<(Option<Prepared>, BuildReply)> {
    let cache = HashCache::open();
    let mut files = files.to_vec();
    let mut skipped = Vec::new();
    loop {
        let mut sources = Vec::new();
        let mut entries = Vec::new();
        let mut paths = Vec::new();
        let mut gone = Vec::new();
        for path in &files {
            match backend.stat(path) {
                Ok(Some(m)) if m.kind == Kind::File => {
                    sources.push(SourceFile {
                        path: path.components().map(str::to_string).collect(),
                        length: m.size,
                        executable: m.mode & 0o111 != 0,
                        mtime: Some(m.mtime.secs),
                        identity: m.identity,
                    });
                    entries.push(Entry {
                        path: path.clone(),
                        kind: Kind::File,
                        size: m.size,
                        mtime: m.mtime,
                        mode: m.mode,
                        target: None,
                    });
                    paths.push(path.clone());
                }
                Ok(Some(_)) => gone.push((path.clone(), "no longer a regular file".to_string())),
                Ok(None) => gone.push((path.clone(), "vanished before it could be sent".to_string())),
                Err(e) => gone.push((path.clone(), e.to_string())),
            }
        }
        files.retain(|f| !gone.iter().any(|(g, _)| g == f));
        skipped.extend(gone);
        if sources.is_empty() && !skipped.is_empty() {
            let reply = BuildReply {
                info: String::new(),
                files: Vec::new(),
                skipped,
            };
            return Ok((None, reply));
        }
        if sources.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "none of the files could be read",
            ));
        }
        if sources.iter().all(|s| s.length == 0) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "every file is empty"));
        }
        let src = BackendSource {
            backend: &*backend,
            paths: &paths,
            handles: HandleCache::new(64),
            failed: std::sync::Mutex::new(None),
        };
        progress.hashed.store(0, std::sync::atomic::Ordering::Relaxed);
        progress.cached.store(0, std::sync::atomic::Ordering::Relaxed);
        let result = create::build(
            &sources,
            opts,
            &src,
            cache.as_ref().map(|c| c as &dyn PieceCache),
            progress,
        );
        if let Some(c) = &cache {
            c.flush();
        }
        let built = match result {
            Ok(b) => b,
            Err(e) => match src.failed.into_inner().unwrap() {
                Some((i, why)) if e.kind() != io::ErrorKind::Interrupted => {
                    let path = paths[i].clone();
                    files.retain(|f| *f != path);
                    skipped.push((path, why));
                    continue;
                }
                _ => return Err(e),
            },
        };
        let storage_paths = built.source_of.iter().map(|s| s.map(|i| paths[i].clone())).collect();
        let info = Arc::new(built.info);
        let storage = Arc::new(FileStorage::new(info.clone(), backend.clone(), storage_paths, false));
        let reply = BuildReply {
            info: base64::engine::general_purpose::STANDARD.encode(info.raw()),
            files: entries,
            skipped: std::mem::take(&mut skipped),
        };
        return Ok((Some(Prepared { info, storage }), reply));
    }
}

/// Options for the private torrent of a transfer between two leech
/// instances: a random nonce keeps its info hash from being guessed.
pub fn private_options() -> Options {
    let mut opts = Options::new("leech");
    opts.private = true;
    opts.nonce = Some(rand::random());
    opts
}

/// [`build`] on a blocking thread, passing its progress to `report` four
/// times a second and once at the end.
pub async fn build_reporting(
    backend: Arc<Local>,
    files: Vec<RelPath>,
    opts: Options,
    progress: Arc<Progress>,
    report: impl Fn(Event) + Send + Sync + 'static,
) -> anyhow::Result<(Option<Prepared>, BuildReply)> {
    use std::sync::atomic::Ordering::Relaxed;
    let report = {
        let progress = progress.clone();
        Arc::new(move || {
            let (hashed, cached) = (progress.hashed.load(Relaxed), progress.cached.load(Relaxed));
            report(Event::Hashing {
                done: hashed + cached,
                total: progress.total.load(Relaxed),
                cached,
                batch: 0,
            });
        })
    };
    let ticker = {
        let report = report.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(250));
            loop {
                tick.tick().await;
                report();
            }
        })
    };
    let result = {
        let progress = progress.clone();
        tokio::task::spawn_blocking(move || build(backend, &files, &opts, &progress)).await
    };
    ticker.abort();
    report();
    Ok(result??)
}

pub struct Sending {
    pub torrent: Torrent,
    session: Session,
    /// Ends the task passing the torrent's events on.
    done: CancellationToken,
}

impl Sending {
    pub fn stop(&self) {
        self.done.cancel();
        self.torrent.stop();
        self.session.shutdown();
    }
}

impl Drop for Sending {
    fn drop(&mut self) {
        self.done.cancel();
    }
}

/// Serves `prepared` on `net`.
pub async fn seed(
    prepared: &Prepared,
    net: &Net,
    tls: Option<&Pinned>,
    limit: Option<u64>,
    peers: bool,
    events: mpsc::UnboundedSender<Event>,
) -> anyhow::Result<(Sending, Started)> {
    let setup = net::session(net, tls).await?;
    let n = prepared.info.num_pieces();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut spec = TorrentSpec::new(prepared.info.clone(), prepared.storage.clone(), Bitfield::full(n));
    spec.order = Order::Sequential;
    spec.upload = true;
    spec.accept_incoming = setup.dial.is_none();
    spec.stall_timeout = Duration::from_secs(30);
    spec.events = Some(tx);
    spec.limit = limit.map(|r| Arc::new(leech_engine::RateLimit::new(r)));
    if let Some((_, connections)) = &setup.dial {
        spec.connections_per_peer = *connections;
    }
    let torrent = setup.session.add(spec);
    if let Some((peer, _)) = setup.dial {
        torrent.add_peers([peer]);
    }
    let done = CancellationToken::new();
    let watched = peers.then(|| torrent.clone());
    let ended = done.clone();
    tokio::spawn(async move {
        let mut reported = std::collections::HashSet::new();
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            let e = tokio::select! {
                _ = ended.cancelled() => return,
                e = rx.recv() => match e {
                    Some(e) => e,
                    None => return,
                },
                _ = tick.tick(), if watched.is_some() => {
                    let Some(t) = &watched else { continue };
                    let s = t.stats();
                    let _ = events.send(Event::Peers {
                        connections: s.peers.len() as u32,
                        peers: PeerProgress::list(&s.peers),
                    });
                    continue;
                }
            };
            let event = match e {
                TorrentEvent::StorageError { piece, error, .. } if reported.insert(piece) => {
                    Event::Unreadable { piece, error, batch: 0 }
                }
                TorrentEvent::ConnectFailed { addr, error } => Event::ConnectFailed {
                    addr: addr.to_string(),
                    error,
                },
                _ => continue,
            };
            let _ = events.send(event);
        }
    });
    let total = prepared.info.payload_length();
    Ok((
        Sending {
            torrent,
            session: setup.session,
            done,
        },
        Started {
            port: setup.port,
            have: total,
            total,
        },
    ))
}
