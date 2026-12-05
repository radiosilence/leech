//! Receiving: a torrent written to temporary files beside their
//! destinations, each moved into place as soon as all of its pieces are
//! verified.
//!
//! Before anything is fetched, what is already on disk is checked: a
//! temporary file left by an interrupted transfer, or the old version of a
//! destination file. Pieces that match are kept, so a resumed transfer
//! fetches only what is missing and a changed file only what changed. A file
//! whose old version matches throughout is left in place.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Context;
use base64::Engine as _;
use leech_backend::{Backend, HandleCache, Kind, Local, ReadAt, RelPath};
use leech_engine::tls::Pinned;
use leech_engine::{
    Bitfield, Event as TorrentEvent, FileStorage, Order, PeerAddr, Session, Storage, Torrent, TorrentSpec, hash_piece,
};
use leech_torrent::Info;
use sha2::Digest as _;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::filter::PART_SUFFIX;
use crate::net;
use crate::proto::{Event, Net, RecvFile, Snapshot, Started, Summary};

/// A piece that fails its check this many times is given up on, with the
/// files it holds: their source is most likely changing under the transfer.
const MAX_HASH_FAILURES: u32 = 3;
const PROGRESS_EVERY: Duration = Duration::from_millis(250);

/// Where a file's data goes until it is complete: `.name.leech.part` in the
/// same directory, so the final rename stays on one file system.
pub fn part_path(path: &RelPath) -> RelPath {
    let name = path.file_name().unwrap_or("file");
    let part = if name.len() + 1 + PART_SUFFIX.len() <= 255 {
        format!(".{name}{PART_SUFFIX}")
    } else {
        let h = leech_torrent::hex(&sha2::Sha256::digest(name.as_bytes())[..8]);
        format!(".{h}{PART_SUFFIX}")
    };
    path.parent()
        .unwrap_or_default()
        .join(&part)
        .expect("a part file name is a valid component")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Existing {
    None,
    /// A part file from an earlier attempt.
    Part(u64),
    /// The destination's current version, this long.
    Old(u64),
}

/// Reads torrent bytes from whatever is already on disk for each file.
struct OnDisk {
    info: Arc<Info>,
    backend: Arc<Local>,
    paths: Vec<Option<RelPath>>,
    handles: HandleCache<dyn ReadAt>,
}

impl OnDisk {
    /// Reads `buf.len()` bytes of file `f` at `offset`.
    fn read_file(&self, f: usize, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let path = self.paths[f].as_ref().ok_or(io::ErrorKind::NotFound)?;
        let h = self
            .handles
            .get_or_open(f, || Ok(Arc::from(self.backend.open_read(path)?)))?;
        h.read_exact_at(buf, offset)
    }
}

impl Storage for OnDisk {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        for span in self.info.spans(offset, buf.len() as u64) {
            let dst = &mut buf[span.buf_offset as usize..(span.buf_offset + span.len) as usize];
            if self.info.files[span.file].attr.pad {
                dst.fill(0);
                continue;
            }
            let path = self.paths[span.file].as_ref().ok_or(io::ErrorKind::NotFound)?;
            let h = self
                .handles
                .get_or_open(span.file, || Ok(Arc::from(self.backend.open_read(path)?)))?;
            h.read_exact_at(dst, span.file_offset)?;
        }
        Ok(())
    }

    fn write(&self, _: u64, _: &[u8]) -> io::Result<()> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

/// The files (padding aside) that piece `p` holds part of.
pub fn files_of(info: &Info, p: u32) -> impl Iterator<Item = usize> + '_ {
    let r = info.piece_range(p);
    info.spans(r.start, r.end - r.start)
        .map(|s| s.file)
        .filter(|&f| !info.files[f].attr.pad)
}

struct Checked {
    have: Bitfield,
    /// Pieces shared with files left out whose received files' bytes are
    /// as they were when the piece was last verified: they count as present
    /// without being fetched.
    trusted: Bitfield,
    in_place: Vec<bool>,
    /// Files left out whose complete destination files serve the pieces
    /// they share with files received.
    lent: Vec<bool>,
}

/// Where [`Edges`] are kept for a multi-file torrent: beside its directory,
/// so that nothing the torrent holds can be named the same.
fn edges_path(info: &Info) -> Option<RelPath> {
    let name = if info.name.len() + 1 + EDGES_SUFFIX.len() <= 255 {
        format!(".{}{EDGES_SUFFIX}", info.name)
    } else {
        let h = leech_torrent::hex(&sha2::Sha256::digest(info.name.as_bytes())[..8]);
        format!(".{h}{EDGES_SUFFIX}")
    };
    info.multi_file.then(|| RelPath::new(&name).ok()).flatten()
}

pub const EDGES_SUFFIX: &str = ".leech-pick";

/// What picked fetches of a torrent know beyond the files they received.
/// A piece can be verified only whole, so one shared with a file left out
/// is written partly to that file's part file.
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct Edges {
    info_hash: String,
    /// For each piece shared with files left out, the SHA-256 of each
    /// received file's bytes in it when it was verified, so that the files
    /// received are found complete again once those part files are gone.
    #[serde(default)]
    pieces: BTreeMap<u32, BTreeMap<usize, String>>,
    /// Part files a picked fetch made for files left out, removed when one
    /// completes. Part files that were there before are not among them.
    #[serde(default)]
    spill: BTreeSet<RelPath>,
    /// Directories made only to hold `spill`.
    #[serde(default)]
    made: BTreeSet<RelPath>,
}

impl Edges {
    fn load(backend: &Local, info: &Info) -> Edges {
        let hash = info.info_hash().hex();
        edges_path(info)
            .and_then(|p| std::fs::read(backend.root().join(p.as_str())).ok())
            .and_then(|b| serde_json::from_slice::<Edges>(&b).ok())
            .filter(|e| e.info_hash == hash)
            .unwrap_or(Edges {
                info_hash: hash,
                ..Edges::default()
            })
    }

    fn save(&self, backend: &Local, info: &Info) -> io::Result<()> {
        let Some(path) = edges_path(info) else {
            return Ok(());
        };
        let at = backend.root().join(path.as_str());
        if self.pieces.is_empty() && self.spill.is_empty() && self.made.is_empty() {
            return match std::fs::remove_file(at) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
                _ => Ok(()),
            };
        }
        std::fs::write(at, serde_json::to_vec(self).map_err(io::Error::other)?)
    }
}

fn digest(bytes: &[u8]) -> String {
    leech_torrent::hex(&sha2::Sha256::digest(bytes))
}

/// Works out which pieces are already on disk, copying those found in old
/// destination files into part files. The destination files of files left
/// out (`others`) are read, never moved or written. Runs on blocking
/// threads.
fn check(
    info: &Arc<Info>,
    backend: &Arc<Local>,
    dests: &[Option<RelPath>],
    others: &[Option<RelPath>],
    parts: &[Option<RelPath>],
    edges: &Edges,
    events: &mpsc::UnboundedSender<Event>,
) -> io::Result<Checked> {
    let n = info.num_pieces();
    let existing: Vec<Existing> = (0..info.files.len())
        .map(|f| {
            let Some(part) = &parts[f] else {
                return Existing::None;
            };
            let file_len = |p: &RelPath| {
                backend
                    .stat(p)
                    .ok()
                    .flatten()
                    .filter(|m| m.kind == Kind::File && m.size > 0)
                    .map(|m| m.size)
            };
            if let Some(len) = file_len(part) {
                // A part file left by a transfer of another version of the
                // file: cut or grow it to this one's length.
                let want = info.files[f].length;
                if len != want && backend.open_write(part).and_then(|w| w.set_len(want)).is_err() {
                    return Existing::None;
                }
                Existing::Part(len.min(want))
            } else if let Some(len) = dests[f].as_ref().or(others[f].as_ref()).and_then(file_len) {
                Existing::Old(len)
            } else {
                Existing::None
            }
        })
        .collect();
    let available = |f: usize, end: u64| match existing[f] {
        Existing::Part(len) | Existing::Old(len) => end <= len,
        Existing::None => false,
    };
    let candidates: Vec<u32> = (0..n)
        .filter(|&p| {
            let r = info.piece_range(p);
            info.spans(r.start, r.end - r.start)
                .all(|s| info.files[s.file].attr.pad || available(s.file, s.file_offset + s.len))
        })
        .collect();
    let mut in_place = vec![false; info.files.len()];
    if candidates.is_empty() && edges.pieces.is_empty() {
        return Ok(Checked {
            have: Bitfield::new(n),
            trusted: Bitfield::new(n),
            in_place,
            lent: vec![false; info.files.len()],
        });
    }

    let source = OnDisk {
        info: info.clone(),
        backend: backend.clone(),
        paths: (0..info.files.len())
            .map(|f| match existing[f] {
                Existing::Part(_) => parts[f].clone(),
                Existing::Old(_) => dests[f].clone().or_else(|| others[f].clone()),
                Existing::None => None,
            })
            .collect(),
        handles: HandleCache::new(64),
    };
    let total: u64 = candidates.iter().map(|&p| info.piece_size(p)).sum();
    let done = AtomicU64::new(0);
    let next = AtomicUsize::new(0);
    let have = Mutex::new(Bitfield::new(n));
    let threads = std::thread::available_parallelism()
        .map_or(4, |t| t.get())
        .min(candidates.len());
    let report = |done: u64| {
        let _ = events.send(Event::Checking { done, total });
    };
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    let Some(&p) = candidates.get(i) else { return };
                    if let Ok(h) = hash_piece(&source, info, p)
                        && h == info.pieces[p as usize]
                    {
                        have.lock().unwrap().set(p);
                    }
                    let d = done.fetch_add(info.piece_size(p), Ordering::Relaxed) + info.piece_size(p);
                    if i.is_multiple_of(64) {
                        report(d);
                    }
                }
            });
        }
    });
    report(total);
    let mut have = have.into_inner().unwrap();

    // A file left out lends its destination's bytes only when every piece
    // it shares with files received matched: the others are fetched, and
    // written to its part file.
    let mut lent = vec![false; info.files.len()];
    for f in 0..info.files.len() {
        if dests[f].is_some() || !matches!(existing[f], Existing::Old(_)) {
            continue;
        }
        let shared: Vec<u32> = info
            .file_pieces(f)
            .filter(|&p| files_of(info, p).any(|g| dests[g].is_some()))
            .collect();
        lent[f] = shared.iter().all(|&p| have.get(p));
        if !lent[f] {
            for p in shared {
                have.clear(p);
            }
        }
    }

    let mut trusted = Bitfield::new(n);
    let mut buf = Vec::new();
    for (&p, hashes) in &edges.pieces {
        if p >= n || have.get(p) {
            continue;
        }
        let r = info.piece_range(p);
        let mut ours = info
            .spans(r.start, r.end - r.start)
            .filter(|s| dests[s.file].is_some())
            .peekable();
        if ours.peek().is_none() {
            continue;
        }
        let same = ours.all(|s| {
            buf.resize(s.len as usize, 0);
            available(s.file, s.file_offset + s.len)
                && hashes
                    .get(&s.file)
                    .is_some_and(|h| source.read_file(s.file, s.file_offset, &mut buf).is_ok() && *h == digest(&buf))
        });
        if same {
            trusted.set(p);
        }
    }

    // An old file that matches throughout stays where it is; other old
    // files lend their matching pieces to new part files.
    for (f, e) in existing.iter().enumerate() {
        if let Existing::Old(len) = *e
            && dests[f].is_some()
        {
            let pieces = info.file_pieces(f);
            in_place[f] = len == info.files[f].length && pieces.clone().all(|p| have.get(p) || trusted.get(p));
        }
    }
    // A trusted piece's bytes are not copied, so an old file moving to a
    // part file has it fetched.
    for p in 0..n {
        if trusted.get(p)
            && files_of(info, p).any(|f| dests[f].is_some() && matches!(existing[f], Existing::Old(_)) && !in_place[f])
        {
            trusted.clear(p);
        }
    }
    let copy_to: Vec<Option<RelPath>> = (0..info.files.len())
        .map(|f| match existing[f] {
            Existing::Old(_) if dests[f].is_some() && !in_place[f] => parts[f].clone(),
            _ => None,
        })
        .collect();
    let copies: Vec<u32> = have
        .ones()
        .filter(|&p| files_of(info, p).any(|f| copy_to[f].is_some()))
        .collect();
    if !copies.is_empty() {
        let sink = FileStorage::new(info.clone(), backend.clone(), copy_to, true);
        let next = AtomicUsize::new(0);
        let failed = Mutex::new(None);
        std::thread::scope(|s| {
            for _ in 0..threads.min(copies.len()) {
                s.spawn(|| {
                    let mut buf = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(&p) = copies.get(i) else { return };
                        let r = info.piece_range(p);
                        buf.resize((r.end - r.start) as usize, 0);
                        if let Err(e) = source.read(r.start, &mut buf).and_then(|_| sink.write(r.start, &buf)) {
                            failed.lock().unwrap().get_or_insert(e);
                            return;
                        }
                    }
                });
            }
        });
        if let Some(e) = failed.into_inner().unwrap() {
            return Err(e);
        }
    }
    Ok(Checked {
        have,
        trusted,
        in_place,
        lent,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileState {
    Pending,
    Done,
    Failed,
}

struct Tracked {
    dest: RelPath,
    part: RelPath,
    meta: RecvFile,
    length: u64,
    remaining: u32,
    in_place: bool,
    state: FileState,
}

pub struct Receiving {
    torrent: Torrent,
    session: Session,
    cancel: CancellationToken,
    give_up: mpsc::UnboundedSender<(Vec<u32>, String)>,
    result: watch::Receiver<Option<Result<Summary, String>>>,
}

impl Receiving {
    /// Resolves when the transfer is over, complete or not.
    pub async fn wait(&self) -> Result<Summary, String> {
        let mut rx = self.result.clone();
        let r = rx.wait_for(Option::is_some).await;
        match r {
            Ok(v) => v.clone().expect("waited for a result"),
            Err(_) => Err("the transfer ended without a result".into()),
        }
    }

    pub fn stop(&self) {
        self.cancel.cancel();
        self.torrent.stop();
        self.session.shutdown();
    }

    pub fn torrent(&self) -> &Torrent {
        &self.torrent
    }

    /// Stops fetching `pieces`, failing the files in them with `reason`.
    pub fn give_up(&self, pieces: Vec<u32>, reason: String) {
        let _ = self.give_up.send((pieces, reason));
    }
}

/// Where a receiving torrent gets its data.
pub struct Swarm {
    pub session: Session,
    /// Addresses to dial.
    pub peers: Vec<PeerAddr>,
    pub connections_per_peer: usize,
    /// Accept connections from peers not dialled.
    pub accept_incoming: bool,
    /// An ordinary public torrent: pieces rarest first, and uploaded to
    /// other peers while downloading.
    pub public: bool,
    /// Bytes a second to hold the transfer to.
    pub limit: Option<u64>,
}

/// Starts fetching the torrent `info` (base64) into `root`, from the peer
/// `net` describes.
pub async fn receive(
    root: &str,
    info: &str,
    files: Vec<RecvFile>,
    net: &Net,
    tls: Option<&Pinned>,
    limit: Option<u64>,
    events: mpsc::UnboundedSender<Event>,
) -> anyhow::Result<(Receiving, Started)> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(info)
        .context("torrent info is not base64")?;
    let info = Arc::new(Info::from_bytes(&raw).context("torrent info")?);
    let setup = net::session(net, tls).await?;
    let swarm = Swarm {
        session: setup.session,
        peers: setup.dial.iter().map(|(p, _)| p.clone()).collect(),
        connections_per_peer: setup.dial.as_ref().map_or(1, |(_, n)| *n),
        accept_incoming: setup.dial.is_none(),
        public: false,
        limit,
    };
    receive_from(root, info, files.into_iter().map(Some).collect(), swarm, events).await
}

/// The files of `info` that are received: padding and symlinks are not.
pub fn received_files(info: &Info) -> impl Iterator<Item = usize> + '_ {
    (0..info.files.len()).filter(|&f| !info.files[f].attr.pad && !info.files[f].attr.symlink)
}

/// Starts fetching `info` into `root` from `swarm`, the i-th of
/// [`received_files`] going to `files[i]`, or left out where that is
/// `None`. Only the pieces of the files received are fetched. Those shared
/// with a file left out are written to its part file, as they must be
/// whole to be verified, unless the left-out file is already complete at
/// its destination. Once the transfer is complete, the part files made for
/// files left out, and directories made only for them, are removed, and
/// [`Edges`] records the shared pieces so that the files received are found
/// complete next time.
pub async fn receive_from(
    root: &str,
    info: Arc<Info>,
    files: Vec<Option<RecvFile>>,
    swarm: Swarm,
    events: mpsc::UnboundedSender<Event>,
) -> anyhow::Result<(Receiving, Started)> {
    let real: Vec<usize> = received_files(&info).collect();
    anyhow::ensure!(
        real.len() == files.len(),
        "the torrent holds {} files but {} destinations were given",
        real.len(),
        files.len()
    );
    let backend = Arc::new(Local::new(crate::worker::expand(root)));
    backend.create_dir_all(&RelPath::root())?;
    let mut dests = vec![None; info.files.len()];
    let mut parts = vec![None; info.files.len()];
    let mut metas = vec![None; info.files.len()];
    for (&f, rf) in real.iter().zip(files) {
        let Some(rf) = rf else { continue };
        anyhow::ensure!(!rf.path.is_root(), "a file cannot be received as the destination root");
        parts[f] = Some(part_path(&rf.path));
        dests[f] = Some(rf.path.clone());
        metas[f] = Some(rf);
    }

    let mut wanted = Bitfield::new(info.num_pieces());
    for p in 0..info.num_pieces() {
        if files_of(&info, p).any(|f| dests[f].is_some()) {
            wanted.set(p);
        }
    }
    let mut edges = if swarm.public {
        Edges::load(&backend, &info)
    } else {
        Edges::default()
    };
    let before = (edges.spill.len(), edges.made.len());
    // Part files of files now received are theirs, not spill.
    edges.spill.retain(|p| !parts.iter().flatten().any(|q| q == p));
    let mut others = vec![None; info.files.len()];
    for p in wanted.ones() {
        for f in files_of(&info, p) {
            if dests[f].is_none() && parts[f].is_none() && !info.files[f].attr.symlink {
                let dest = RelPath::from_components(&info.file_dest(f))?;
                let part = part_path(&dest);
                if backend.stat(&part).ok().flatten().is_none() {
                    let mut at = part.parent();
                    while let Some(dir) = at.filter(|d| !d.is_root()) {
                        if backend.stat(&dir).ok().flatten().is_some() || edges.made.contains(&dir) {
                            break;
                        }
                        at = dir.parent();
                        edges.made.insert(dir);
                    }
                    edges.spill.insert(part.clone());
                }
                others[f] = Some(dest);
                parts[f] = Some(part);
            }
        }
    }
    // Saved first, so that a fetch interrupted now still has its part
    // files removed by the next one to complete.
    if (edges.spill.len(), edges.made.len()) != before {
        edges.save(&backend, &info)?;
    }

    let checked = {
        let (info, backend, events) = (info.clone(), backend.clone(), events.clone());
        let (dests, others, parts) = (dests.clone(), others.clone(), parts.clone());
        tokio::task::spawn_blocking(move || check(&info, &backend, &dests, &others, &parts, &edges, &events)).await??
    };
    let fetched = |p: u32| wanted.get(p) && !checked.trusted.get(p);
    let unwanted: Vec<u32> = (0..info.num_pieces()).filter(|&p| !fetched(p)).collect();
    let total = if unwanted.is_empty() {
        info.payload_length()
    } else {
        (0..info.num_pieces())
            .filter(|&p| fetched(p))
            .map(|p| {
                let r = info.piece_range(p);
                info.spans(r.start, r.end - r.start)
                    .filter(|s| !info.files[s.file].attr.pad)
                    .map(|s| s.len)
                    .sum::<u64>()
            })
            .sum()
    };

    let paths = (0..info.files.len())
        .map(|f| {
            if checked.lent[f] {
                others[f].clone()
            } else if checked.in_place[f] {
                dests[f].clone()
            } else {
                parts[f].clone()
            }
        })
        .collect();
    let storage = Arc::new(FileStorage::new(info.clone(), backend.clone(), paths, true));
    let (tx, rx) = mpsc::unbounded_channel();
    let mut spec = TorrentSpec::new(info.clone(), storage.clone(), checked.have.clone());
    spec.order = if swarm.public {
        Order::RarestFirst
    } else {
        Order::Sequential
    };
    spec.upload = swarm.public;
    spec.accept_incoming = swarm.accept_incoming;
    spec.connections_per_peer = swarm.connections_per_peer.max(1);
    spec.stall_timeout = Duration::from_secs(30);
    spec.events = Some(tx);
    spec.limit = swarm.limit.map(|r| Arc::new(leech_engine::RateLimit::new(r)));
    spec.unwanted = unwanted;
    let torrent = swarm.session.add(spec);
    torrent.add_peers(swarm.peers);

    let tracked: Vec<Option<Tracked>> = (0..info.files.len())
        .map(|f| {
            let meta = metas[f].clone()?;
            let remaining = info
                .file_pieces(f)
                .filter(|&p| !checked.have.get(p) && !checked.trusted.get(p))
                .count() as u32;
            Some(Tracked {
                dest: dests[f].clone()?,
                part: parts[f].clone()?,
                meta,
                length: info.files[f].length,
                remaining,
                in_place: checked.in_place[f],
                state: FileState::Pending,
            })
        })
        .collect();
    let have_bytes = torrent.stats().verified_bytes;
    let cancel = CancellationToken::new();
    let (result_tx, result) = watch::channel(None);
    let (give_up, give_up_rx) = mpsc::unbounded_channel();
    let finisher = Finisher {
        info: info.clone(),
        backend,
        storage,
        torrent: torrent.clone(),
        files: tracked,
        events,
        files_done: 0,
        bytes_done: 0,
        reconnects: 0,
        failed: Vec::new(),
        counted: checked.have.clone(),
        total,
        wanted,
        public: swarm.public,
    };
    tokio::spawn(finisher.run(rx, give_up_rx, cancel.clone(), result_tx));
    let port = swarm
        .accept_incoming
        .then(|| swarm.session.local_addr().map(|a| a.port()))
        .flatten();
    Ok((
        Receiving {
            torrent,
            session: swarm.session,
            cancel,
            give_up,
            result,
        },
        Started {
            port,
            have: have_bytes,
            total,
        },
    ))
}

struct Finisher {
    info: Arc<Info>,
    backend: Arc<Local>,
    storage: Arc<FileStorage>,
    torrent: Torrent,
    files: Vec<Option<Tracked>>,
    events: mpsc::UnboundedSender<Event>,
    files_done: u64,
    bytes_done: u64,
    reconnects: u64,
    failed: Vec<(RelPath, String)>,
    /// Pieces counted off their files' `remaining`.
    counted: Bitfield,
    /// The payload bytes of the pieces fetched.
    total: u64,
    /// A public torrent, whose picked fetches keep [`Edges`].
    public: bool,
    /// The pieces holding files received.
    wanted: Bitfield,
}

impl Finisher {
    /// Counts piece `p` off its files, returning those now ready to finish.
    fn verified(&mut self, p: u32) -> Vec<usize> {
        if self.counted.get(p) {
            return Vec::new();
        }
        self.counted.set(p);
        let mut ready = Vec::new();
        for f in files_of(&self.info, p) {
            if let Some(t) = self.files[f].as_mut() {
                t.remaining = t.remaining.saturating_sub(1);
                if t.remaining == 0 && t.state == FileState::Pending {
                    ready.push(f);
                }
            }
        }
        ready
    }

    async fn run(
        mut self,
        mut rx: mpsc::UnboundedReceiver<TorrentEvent>,
        mut give_up: mpsc::UnboundedReceiver<(Vec<u32>, String)>,
        cancel: CancellationToken,
        result: watch::Sender<Option<Result<Summary, String>>>,
    ) {
        for f in 0..self.files.len() {
            if self.files[f].as_ref().is_some_and(|t| t.remaining == 0) {
                self.finish_file(f).await;
            }
        }
        let mut tick = tokio::time::interval(PROGRESS_EVERY);
        let mut error = None;
        let mut complete = self.torrent.is_complete();
        while !complete {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tick.tick() => self.progress(),
                Some((pieces, reason)) = give_up.recv() => {
                    for p in pieces {
                        self.give_up(p, &reason);
                    }
                }
                e = rx.recv() => match e {
                    None => break,
                    Some(TorrentEvent::Verified(p)) => {
                        for f in self.verified(p) {
                            self.finish_file(f).await;
                        }
                    }
                    Some(TorrentEvent::HashFailed { piece, failures }) if failures >= MAX_HASH_FAILURES => {
                        self.give_up(
                            piece,
                            "its data kept failing verification; the source probably changed during the transfer",
                        );
                    }
                    Some(TorrentEvent::PeerDisconnected { .. }) => self.reconnects += 1,
                    Some(TorrentEvent::ConnectFailed { addr, error }) => {
                        let _ = self.events.send(Event::ConnectFailed { addr: addr.to_string(), error });
                    }
                    // Out of space, or nowhere to write at all: every file
                    // would fail the same way.
                    Some(TorrentEvent::StorageError {
                        kind: io::ErrorKind::StorageFull | io::ErrorKind::ReadOnlyFilesystem | io::ErrorKind::QuotaExceeded,
                        error: e,
                        ..
                    }) => {
                        error = Some(e);
                        break;
                    }
                    Some(TorrentEvent::StorageError { piece, error: e, .. }) => {
                        self.give_up(piece, &format!("writing failed: {e}"));
                    }
                    Some(TorrentEvent::Complete) => complete = true,
                    Some(_) => {}
                },
            }
        }
        // Pieces verified just before completion may still be queued.
        while let Ok(e) = rx.try_recv() {
            if let TorrentEvent::Verified(p) = e {
                self.verified(p);
            }
        }
        for f in 0..self.files.len() {
            let pending = self.files[f].as_ref().is_some_and(|t| t.state == FileState::Pending);
            if pending && self.files[f].as_ref().is_some_and(|t| t.remaining == 0) {
                self.finish_file(f).await;
            }
        }
        self.progress();
        let stats = self.torrent.stats();
        self.torrent.stop();
        // Stopped early: whatever is left was not received.
        for t in self.files.iter().flatten() {
            if t.state == FileState::Pending {
                self.failed
                    .push((t.dest.clone(), "the transfer stopped before it was complete".into()));
            }
        }
        let complete = error.is_none() && self.failed.is_empty();
        if complete && self.public {
            self.tidy().await;
        }
        let summary = Summary {
            files: self.files_done,
            bytes: self.bytes_done,
            downloaded: stats.downloaded,
            wasted: stats.wasted,
            complete,
            failed: std::mem::take(&mut self.failed),
        };
        let _ = result.send(Some(match error {
            Some(e) => Err(format!("writing failed: {e}")),
            None => Ok(summary),
        }));
    }

    /// After a complete transfer: records the pieces shared with files left
    /// out in [`Edges`] and removes the part files and directories that held
    /// their bytes.
    async fn tidy(&mut self) {
        let (info, backend) = (self.info.clone(), self.backend.clone());
        let dests: Vec<Option<RelPath>> = self.files.iter().map(|t| t.as_ref().map(|t| t.dest.clone())).collect();
        let wanted = self.wanted.clone();
        let r = tokio::task::spawn_blocking(move || {
            let mut edges = Edges::load(&backend, &info);
            edges.pieces.retain(|&p, _| !wanted.get(p));
            let mut buf = Vec::new();
            for p in wanted.ones() {
                if files_of(&info, p).all(|f| dests[f].is_some()) {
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
                edges.pieces.insert(p, hashes);
            }
            for part in std::mem::take(&mut edges.spill) {
                let _ = backend.remove_file(&part);
            }
            let mut made: Vec<RelPath> = std::mem::take(&mut edges.made).into_iter().collect();
            made.sort_by_key(|d| std::cmp::Reverse(d.components().count()));
            for dir in &made {
                let _ = backend.remove_dir(dir);
            }
            edges.save(&backend, &info)
        })
        .await;
        if let Ok(Err(e)) = r {
            let _ = self.events.send(Event::Warning {
                message: format!("could not record the picked files' shared pieces: {e}"),
            });
        }
    }

    fn progress(&self) {
        let s = self.torrent.stats();
        let _ = self.events.send(Event::Progress(Snapshot {
            verified: s.verified_bytes,
            total: self.total,
            downloaded: s.downloaded,
            uploaded: s.uploaded,
            rate: s.peers.iter().map(|p| p.rate_down).sum(),
            upload_rate: s.peers.iter().map(|p| p.rate_up).sum(),
            connections: s.peers.len() as u32,
            files_done: self.files_done,
            files_total: self.files.iter().flatten().count() as u64,
            wasted: s.wasted,
            hash_failures: s.hash_failures,
            reconnects: self.reconnects,
        }));
    }

    async fn finish_file(&mut self, f: usize) {
        let Some(t) = self.files[f].as_mut() else { return };
        if t.state != FileState::Pending {
            return;
        }
        let (backend, storage) = (self.backend.clone(), self.storage.clone());
        let (dest, part, meta, in_place) = (t.dest.clone(), t.part.clone(), t.meta.clone(), t.in_place);
        let empty = t.length == 0;
        let r = tokio::task::spawn_blocking(move || {
            storage.close(f);
            let at = if in_place { &dest } else { &part };
            if empty {
                // Nothing was written, so nothing is there yet.
                backend.open_write(at)?.set_len(0)?;
            }
            backend.set_mode(at, meta.mode & 0o7777)?;
            if let Some(t) = meta.mtime {
                backend.set_mtime(at, t)?;
            }
            if !in_place {
                backend.rename(&part, &dest)?;
                storage.set_path(f, Some(dest.clone()));
            }
            io::Result::Ok(())
        })
        .await
        .unwrap_or_else(|e| Err(io::Error::other(e)));
        let t = self.files[f].as_mut().expect("tracked above");
        match r {
            Ok(()) => {
                t.state = FileState::Done;
                self.files_done += 1;
                self.bytes_done += t.length;
                let _ = self.events.send(Event::FileDone {
                    path: t.dest.clone(),
                    size: t.length,
                });
            }
            Err(e) => {
                t.state = FileState::Failed;
                let error = format!("moving into place: {e}");
                self.failed.push((t.dest.clone(), error.clone()));
                let _ = self.events.send(Event::FileFailed {
                    path: t.dest.clone(),
                    error,
                });
            }
        }
    }

    /// Stops fetching `piece` and fails the files in it, with every piece
    /// that held only failed files.
    fn give_up(&mut self, piece: u32, reason: &str) {
        let doomed: Vec<usize> = files_of(&self.info, piece).collect();
        for &f in &doomed {
            let Some(t) = self.files[f].as_mut() else { continue };
            if t.state != FileState::Pending {
                continue;
            }
            t.state = FileState::Failed;
            let error = reason.to_string();
            self.failed.push((t.dest.clone(), error.clone()));
            let _ = self.events.send(Event::FileFailed {
                path: t.dest.clone(),
                error,
            });
        }
        let mut unwant = vec![piece];
        for &f in &doomed {
            for p in self.info.file_pieces(f) {
                let only_failed = files_of(&self.info, p)
                    .all(|g| self.files[g].as_ref().is_none_or(|t| t.state == FileState::Failed));
                if only_failed {
                    unwant.push(p);
                }
            }
        }
        self.torrent.unwant(unwant);
    }
}
