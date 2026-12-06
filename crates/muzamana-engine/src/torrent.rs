//! One torrent in a session: its peers, its picker and the checks on what
//! arrives.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use muzamana_torrent::{Info, InfoHash};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tokio_util::sync::CancellationToken;

use crate::bitfield::Bitfield;
use crate::picker::{ConnId, Order, Picker};
use crate::session::SessionInner;
use crate::storage::{Storage, hash_piece};
use crate::transport::{Link, PeerAddr, Via};
use crate::wire::{BlockRef, Handshake};

/// What a torrent should do, given when it is added to a session.
pub struct TorrentSpec {
    pub info: Arc<Info>,
    pub storage: Arc<dyn Storage>,
    /// Pieces already present and verified.
    pub have: Bitfield,
    /// Pieces not to fetch: the torrent completes without them.
    pub unwanted: Vec<u32>,
    pub order: Order,
    /// Connections to open to each peer address. A private transfer opens
    /// several to its one peer, so a stalled TCP connection costs a fraction
    /// of the throughput rather than all of it.
    pub connections_per_peer: usize,
    /// Most connections at once, in and out.
    pub max_connections: usize,
    /// Answer other peers' requests.
    pub upload: bool,
    /// Accept incoming connections for this torrent.
    pub accept_incoming: bool,
    /// A connection with requests outstanding that delivers nothing for this
    /// long is closed (and, for a known address, opened again).
    pub stall_timeout: Duration,
    pub events: Option<mpsc::UnboundedSender<Event>>,
    /// Holds the data sent and received, together, to a rate.
    pub limit: Option<Arc<crate::RateLimit>>,
}

impl TorrentSpec {
    pub fn new(info: Arc<Info>, storage: Arc<dyn Storage>, have: Bitfield) -> TorrentSpec {
        TorrentSpec {
            info,
            storage,
            have,
            unwanted: Vec::new(),
            order: Order::RarestFirst,
            connections_per_peer: 1,
            max_connections: 50,
            upload: true,
            accept_incoming: true,
            stall_timeout: Duration::from_secs(30),
            events: None,
            limit: None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum Event {
    Verified(u32),
    HashFailed {
        piece: u32,
        failures: u32,
    },
    PeerConnected {
        conn: ConnId,
        addr: PeerAddr,
    },
    PeerDisconnected {
        conn: ConnId,
        addr: PeerAddr,
        error: Option<String>,
    },
    ConnectFailed {
        addr: PeerAddr,
        error: String,
    },
    Complete,
    /// Reading or writing piece `piece` failed.
    StorageError {
        piece: u32,
        kind: std::io::ErrorKind,
        error: String,
    },
}

/// Per-connection counters, shared between the connection's task and
/// [`Torrent::stats`].
#[derive(Debug, Default)]
pub(crate) struct PeerCounters {
    pub downloaded: AtomicU64,
    pub uploaded: AtomicU64,
    pub rate_down: AtomicU64,
    pub rate_up: AtomicU64,
    pub outstanding: AtomicU64,
    /// The peer is choking us.
    pub peer_choking: AtomicBool,
    /// We want something the peer has.
    pub am_interested: AtomicBool,
}

#[derive(Debug, Clone)]
pub struct PeerStats {
    pub conn: ConnId,
    pub addr: PeerAddr,
    pub outgoing: bool,
    /// The route the connection took.
    pub via: Via,
    pub tls: bool,
    pub client: Option<String>,
    pub downloaded: u64,
    pub uploaded: u64,
    /// Bytes a second, smoothed over a few seconds.
    pub rate_down: u64,
    pub rate_up: u64,
    pub outstanding: u64,
    /// Pieces the peer says it has.
    pub peer_pieces: u32,
    /// The peer will not send us anything until it unchokes us.
    pub peer_choking: bool,
    /// We want something the peer has.
    pub am_interested: bool,
    /// We are not sending the peer anything.
    pub am_choking: bool,
    /// The peer wants something we have.
    pub peer_interested: bool,
    pub connected_for: Duration,
}

#[derive(Debug, Clone, Default)]
pub struct Stats {
    pub pieces: u32,
    pub have_pieces: u32,
    /// Payload bytes in verified pieces, padding excluded.
    pub verified_bytes: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    /// Bytes received twice or thrown away by a failed hash check.
    pub wasted: u64,
    pub hash_failures: u64,
    pub connect_failures: u64,
    pub peers: Vec<PeerStats>,
    /// Pieces in progress, with the bytes of each received but not yet
    /// verified.
    pub partial: Vec<(u32, u64)>,
    /// Peer addresses known, connected or not.
    pub known_addrs: usize,
}

pub(crate) enum Cmd {
    Have(u32),
    Cancel(BlockRef),
    Choke(bool),
    NotInterested,
}

pub(crate) struct PeerEntry {
    pub addr: PeerAddr,
    pub peer_id: [u8; 20],
    pub bits: Bitfield,
    pub tx: mpsc::UnboundedSender<Cmd>,
    pub counters: Arc<PeerCounters>,
    pub client: Option<String>,
    pub since: Instant,
    pub link: Link,
    pub interested: bool,
    pub choked: bool,
    pub last_unchoked: Option<Instant>,
}

#[derive(Debug)]
struct AddrState {
    active: usize,
    failures: u32,
    next_attempt: Instant,
    /// Added by the caller rather than found: never given up on.
    pinned: bool,
}

pub(crate) struct State {
    pub picker: Picker,
    pub peers: HashMap<ConnId, PeerEntry>,
    addrs: HashMap<PeerAddr, AddrState>,
    /// Outgoing connections still connecting or handshaking.
    dialing: usize,
    next_conn: ConnId,
    failures: HashMap<u32, u32>,
}

impl State {
    fn addr_failed(&mut self, addr: &PeerAddr) {
        let Some(st) = self.addrs.get_mut(addr) else { return };
        st.active = st.active.saturating_sub(1);
        st.failures += 1;
        st.next_attempt = Instant::now() + backoff(st.failures);
        if !st.pinned && st.failures >= MAX_ADDR_FAILURES {
            self.addrs.remove(addr);
        }
    }
}

pub(crate) struct TorrentShared {
    pub session: Arc<SessionInner>,
    pub info: Arc<Info>,
    pub hash: InfoHash,
    pub storage: Arc<dyn Storage>,
    pub connections_per_peer: usize,
    pub max_connections: usize,
    pub upload: bool,
    pub accept_incoming: bool,
    pub stall_timeout: Duration,
    pub limit: Option<Arc<crate::RateLimit>>,
    pub state: Mutex<State>,
    events: Option<mpsc::UnboundedSender<Event>>,
    pub downloaded: AtomicU64,
    pub uploaded: AtomicU64,
    pub wasted: AtomicU64,
    hash_failures: AtomicU64,
    connect_failures: AtomicU64,
    verified_bytes: AtomicU64,
    complete: watch::Sender<bool>,
    pub cancel: CancellationToken,
    /// Bounds block reads and writes in flight across the torrent.
    pub disk: Arc<Semaphore>,
    hashing: Arc<Semaphore>,
    dial: Notify,
}

/// Disk operations in flight per torrent.
const DISK_OPS: usize = 64;
/// Reconnect delay after a connection to a known address ends.
const RECONNECT_DELAY: Duration = Duration::from_millis(500);
/// Failures before an address that was found (rather than given) is dropped.
const MAX_ADDR_FAILURES: u32 = 4;
/// A connection that lasts this long, or moves any data, resets its
/// address's failure count.
const HEALTHY: Duration = Duration::from_secs(10);

fn backoff(failures: u32) -> Duration {
    Duration::from_millis(500 * (1u64 << failures.min(6))).min(Duration::from_secs(30))
}

/// A torrent added to a [`crate::Session`].
#[derive(Clone)]
pub struct Torrent(pub(crate) Arc<TorrentShared>);

impl Torrent {
    pub(crate) fn start(session: Arc<SessionInner>, spec: TorrentSpec) -> Torrent {
        let info = spec.info;
        let mut picker = Picker::new(info.clone(), spec.have, spec.order);
        for p in spec.unwanted {
            picker.unwant(p);
        }
        let verified_bytes: u64 = picker.have().ones().map(|p| payload_in(&info, p)).sum();
        let complete = picker.is_complete();
        let shared = Arc::new(TorrentShared {
            hash: info.info_hash(),
            cancel: session.cancel.child_token(),
            session,
            storage: spec.storage,
            connections_per_peer: spec.connections_per_peer.max(1),
            max_connections: spec.max_connections.max(1),
            upload: spec.upload,
            accept_incoming: spec.accept_incoming,
            stall_timeout: spec.stall_timeout,
            limit: spec.limit,
            state: Mutex::new(State {
                picker,
                peers: HashMap::new(),
                addrs: HashMap::new(),
                dialing: 0,
                next_conn: 1,
                failures: HashMap::new(),
            }),
            events: spec.events,
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
            wasted: AtomicU64::new(0),
            hash_failures: AtomicU64::new(0),
            connect_failures: AtomicU64::new(0),
            verified_bytes: AtomicU64::new(verified_bytes),
            complete: watch::Sender::new(complete),
            disk: Arc::new(Semaphore::new(DISK_OPS)),
            hashing: Arc::new(Semaphore::new(
                std::thread::available_parallelism().map_or(4, |n| n.get()),
            )),
            dial: Notify::new(),
            info,
        });
        tokio::spawn(dialer(shared.clone()));
        if !shared.info.private {
            tokio::spawn(choker(shared.clone()));
        }
        Torrent(shared)
    }

    pub fn info_hash(&self) -> InfoHash {
        self.0.hash
    }

    pub fn info(&self) -> &Arc<Info> {
        &self.0.info
    }

    /// Adds addresses to connect to. Addresses added here are retried for as
    /// long as the torrent runs.
    pub fn add_peers(&self, addrs: impl IntoIterator<Item = PeerAddr>) {
        self.0.add_addrs(addrs, true);
    }

    /// Adds addresses found by the DHT or another peer. One that keeps
    /// failing is forgotten.
    pub fn add_discovered(&self, addrs: impl IntoIterator<Item = PeerAddr>) {
        self.0.add_addrs(addrs, false);
    }

    pub fn is_complete(&self) -> bool {
        *self.0.complete.borrow()
    }

    /// Stops fetching `pieces`; the torrent completes without them.
    pub fn unwant(&self, pieces: impl IntoIterator<Item = u32>) {
        let t = &self.0;
        let mut s = t.state.lock().unwrap();
        for p in pieces {
            s.picker.unwant(p);
        }
        // Under the lock, so that `Complete` comes once and after the
        // `Verified` events of every piece that led to it.
        if s.picker.is_complete() && !t.is_complete() {
            t.complete.send_replace(true);
            t.emit(Event::Complete);
        }
    }

    /// Resolves once every wanted piece is verified.
    pub async fn wait_complete(&self) {
        let mut rx = self.0.complete.subscribe();
        let _ = rx.wait_for(|c| *c).await;
    }

    pub fn stats(&self) -> Stats {
        let t = &self.0;
        let s = t.state.lock().unwrap();
        let now = Instant::now();
        Stats {
            pieces: t.info.num_pieces(),
            have_pieces: s.picker.have().count(),
            verified_bytes: t.verified_bytes.load(Ordering::Relaxed),
            downloaded: t.downloaded.load(Ordering::Relaxed),
            uploaded: t.uploaded.load(Ordering::Relaxed),
            wasted: t.wasted.load(Ordering::Relaxed),
            hash_failures: t.hash_failures.load(Ordering::Relaxed),
            connect_failures: t.connect_failures.load(Ordering::Relaxed),
            known_addrs: s.addrs.len(),
            partial: s.picker.received().filter(|&(_, b)| b > 0).collect(),
            peers: s
                .peers
                .iter()
                .map(|(&conn, p)| PeerStats {
                    conn,
                    addr: p.addr.clone(),
                    outgoing: p.link.via != Via::Incoming,
                    via: p.link.via,
                    tls: p.link.tls,
                    client: p.client.clone(),
                    downloaded: p.counters.downloaded.load(Ordering::Relaxed),
                    uploaded: p.counters.uploaded.load(Ordering::Relaxed),
                    rate_down: p.counters.rate_down.load(Ordering::Relaxed),
                    rate_up: p.counters.rate_up.load(Ordering::Relaxed),
                    outstanding: p.counters.outstanding.load(Ordering::Relaxed),
                    peer_pieces: p.bits.count(),
                    peer_choking: p.counters.peer_choking.load(Ordering::Relaxed),
                    am_interested: p.counters.am_interested.load(Ordering::Relaxed),
                    am_choking: p.choked,
                    peer_interested: p.interested,
                    connected_for: now.duration_since(p.since),
                })
                .collect(),
        }
    }

    /// Closes every connection and stops connecting. Pieces in flight are
    /// abandoned; what is verified stays verified.
    pub fn stop(&self) {
        self.0.cancel.cancel();
        self.0.session.torrents.lock().unwrap().remove(&self.0.hash);
    }
}

fn payload_in(info: &Info, piece: u32) -> u64 {
    let r = info.piece_range(piece);
    info.spans(r.start, r.end - r.start)
        .filter(|s| !info.files[s.file].attr.pad)
        .map(|s| s.len)
        .sum()
}

impl TorrentShared {
    pub(crate) fn emit(&self, e: Event) {
        if let Some(tx) = &self.events {
            let _ = tx.send(e);
        }
    }

    pub(crate) fn is_complete(&self) -> bool {
        *self.complete.borrow()
    }

    pub(crate) fn add_addrs(&self, addrs: impl IntoIterator<Item = PeerAddr>, pinned: bool) {
        let mut s = self.state.lock().unwrap();
        let now = Instant::now();
        for a in addrs {
            s.addrs
                .entry(a)
                .and_modify(|st| st.pinned |= pinned)
                .or_insert(AddrState {
                    active: 0,
                    failures: 0,
                    next_attempt: now,
                    pinned,
                });
        }
        drop(s);
        self.dial.notify_one();
    }

    /// Registers a connection that has completed its handshake. `None` when
    /// the torrent does not want another connection to this peer.
    pub(crate) fn register(
        &self,
        addr: PeerAddr,
        theirs: &Handshake,
        link: Link,
        tx: mpsc::UnboundedSender<Cmd>,
    ) -> Option<(ConnId, Arc<PeerCounters>)> {
        let mut s = self.state.lock().unwrap();
        if s.peers.len() >= self.max_connections {
            return None;
        }
        let same_peer = s.peers.values().filter(|p| p.peer_id == theirs.peer_id).count();
        let limit = if self.info.private {
            self.connections_per_peer.max(16)
        } else {
            1
        };
        if same_peer >= limit {
            return None;
        }
        let id = s.next_conn;
        s.next_conn += 1;
        let counters = Arc::new(PeerCounters {
            peer_choking: AtomicBool::new(true),
            ..PeerCounters::default()
        });
        s.peers.insert(
            id,
            PeerEntry {
                addr: addr.clone(),
                peer_id: theirs.peer_id,
                bits: Bitfield::new(self.info.num_pieces()),
                tx,
                counters: counters.clone(),
                client: None,
                since: Instant::now(),
                link,
                interested: false,
                choked: true,
                last_unchoked: None,
            },
        );
        drop(s);
        self.emit(Event::PeerConnected { conn: id, addr });
        Some((id, counters))
    }

    /// Forgets a connection, returning its requests to the picker.
    pub(crate) fn unregister(
        &self,
        conn: ConnId,
        outstanding: impl IntoIterator<Item = BlockRef>,
        error: Option<String>,
    ) {
        let mut s = self.state.lock().unwrap();
        for b in outstanding {
            s.picker.release(conn, b);
        }
        let Some(p) = s.peers.remove(&conn) else { return };
        s.picker.peer_gone(&p.bits);
        drop(s);
        self.emit(Event::PeerDisconnected {
            conn,
            addr: p.addr,
            error,
        });
    }

    /// A block write finished (or failed).
    pub(crate) fn block_written(self: &Arc<Self>, b: BlockRef, result: std::io::Result<()>) {
        let mut s = self.state.lock().unwrap();
        match result {
            Ok(()) => {
                if s.picker.write_done(b.piece) {
                    drop(s);
                    self.spawn_verify(b.piece);
                }
            }
            Err(e) => {
                s.picker.write_failed(b);
                drop(s);
                self.emit(Event::StorageError {
                    piece: b.piece,
                    kind: e.kind(),
                    error: e.to_string(),
                });
            }
        }
    }

    fn spawn_verify(self: &Arc<Self>, piece: u32) {
        let t = self.clone();
        tokio::spawn(async move {
            let Ok(_permit) = t.hashing.clone().acquire_owned().await else {
                return;
            };
            let (storage, info) = (t.storage.clone(), t.info.clone());
            let result = tokio::task::spawn_blocking(move || hash_piece(&*storage, &info, piece)).await;
            let ok = matches!(&result, Ok(Ok(h)) if *h == t.info.pieces[piece as usize]);
            if let Ok(Err(e)) = &result {
                t.emit(Event::StorageError {
                    piece,
                    kind: e.kind(),
                    error: e.to_string(),
                });
            }
            t.verified(piece, ok);
        });
    }

    fn verified(self: &Arc<Self>, piece: u32, ok: bool) {
        let mut s = self.state.lock().unwrap();
        let blamed = s.picker.on_verified(piece, ok);
        if ok {
            self.verified_bytes
                .fetch_add(payload_in(&self.info, piece), Ordering::Relaxed);
            let complete = s.picker.is_complete();
            for p in s.peers.values() {
                if !p.bits.get(piece) {
                    let _ = p.tx.send(Cmd::Have(piece));
                }
                if complete {
                    let _ = p.tx.send(Cmd::NotInterested);
                }
            }
            // Under the lock, so that events arrive in the order the pieces
            // were verified: `Complete` after the last `Verified`.
            self.emit(Event::Verified(piece));
            if complete && !self.is_complete() {
                self.complete.send_replace(true);
                self.emit(Event::Complete);
            }
        } else {
            let failures = {
                let n = s.failures.entry(piece).or_insert(0);
                *n += 1;
                *n
            };
            drop(s);
            self.wasted.fetch_add(self.info.piece_size(piece), Ordering::Relaxed);
            self.hash_failures.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(piece, failures, ?blamed, "piece failed its hash check");
            self.emit(Event::HashFailed { piece, failures });
        }
    }

    /// A dial finished: `ok` when it reached a handshake.
    fn dial_done(&self, addr: &PeerAddr, ok: bool, error: Option<String>) {
        let mut s = self.state.lock().unwrap();
        s.dialing = s.dialing.saturating_sub(1);
        if !ok {
            s.addr_failed(addr);
        }
        drop(s);
        if let Some(e) = error {
            self.connect_failures.fetch_add(1, Ordering::Relaxed);
            self.emit(Event::ConnectFailed {
                addr: addr.clone(),
                error: e,
            });
        }
    }

    /// An outgoing connection that had been established ended after `lived`,
    /// having moved `moved` payload bytes. One that was refused, or ended
    /// quickly without moving anything, counts as a failure, so a peer that
    /// keeps closing on us is retried with backoff; one cut off mid-transfer
    /// is reopened at once.
    fn dial_closed(&self, addr: &PeerAddr, lived: Duration, moved: u64, refused: bool) {
        let mut s = self.state.lock().unwrap();
        if refused || (moved == 0 && lived < HEALTHY) {
            s.addr_failed(addr);
        } else if let Some(st) = s.addrs.get_mut(addr) {
            st.active = st.active.saturating_sub(1);
            st.failures = 0;
            st.next_attempt = Instant::now() + RECONNECT_DELAY;
        }
        drop(s);
        self.dial.notify_one();
    }
}

/// Keeps connections open to known addresses, retrying with backoff.
async fn dialer(t: Arc<TorrentShared>) {
    loop {
        tokio::select! {
            _ = t.cancel.cancelled() => return,
            _ = t.dial.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
        }
        // A finished download that does not upload has no use for peers.
        if t.is_complete() && !t.upload {
            continue;
        }
        let now = Instant::now();
        let mut to_dial = Vec::new();
        {
            let mut s = t.state.lock().unwrap();
            let State {
                peers, addrs, dialing, ..
            } = &mut *s;
            let mut total = peers.len() + *dialing;
            for (addr, st) in addrs.iter_mut() {
                while st.active < t.connections_per_peer && st.next_attempt <= now && total < t.max_connections {
                    st.active += 1;
                    total += 1;
                    *dialing += 1;
                    to_dial.push(addr.clone());
                }
            }
        }
        for addr in to_dial {
            let t = t.clone();
            tokio::spawn(async move {
                match crate::session::dial(&t, &addr).await {
                    Ok((stream, theirs, link)) => {
                        t.dial_done(&addr, true, None);
                        let since = Instant::now();
                        let (r, moved) = crate::peer::run(t.clone(), stream, theirs, addr.clone(), link).await;
                        let refused = matches!(&r, Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists);
                        t.dial_closed(&addr, since.elapsed(), moved, refused);
                    }
                    Err(e) => t.dial_done(&addr, false, Some(e.to_string())),
                }
            });
        }
    }
}

/// Upload slots in a swarm: interested peers take turns.
const UPLOAD_SLOTS: usize = 8;
const CHOKE_INTERVAL: Duration = Duration::from_secs(10);

async fn choker(t: Arc<TorrentShared>) {
    let mut tick = tokio::time::interval(CHOKE_INTERVAL);
    loop {
        tokio::select! {
            _ = t.cancel.cancelled() => return,
            _ = tick.tick() => {}
        }
        if !t.upload {
            continue;
        }
        let mut s = t.state.lock().unwrap();
        let mut interested: Vec<(ConnId, Option<Instant>)> = s
            .peers
            .iter()
            .filter(|(_, p)| p.interested)
            .map(|(&id, p)| (id, p.last_unchoked))
            .collect();
        // Longest-waiting first, so every interested peer gets a turn.
        interested.sort_by_key(|&(_, last)| last);
        let unchoke: Vec<ConnId> = interested.iter().take(UPLOAD_SLOTS).map(|&(id, _)| id).collect();
        let now = Instant::now();
        for (id, p) in s.peers.iter_mut() {
            let want_unchoked = unchoke.contains(id);
            if want_unchoked && p.choked {
                p.choked = false;
                p.last_unchoked = Some(now);
                let _ = p.tx.send(Cmd::Choke(false));
            } else if !want_unchoked && !p.choked {
                p.choked = true;
                let _ = p.tx.send(Cmd::Choke(true));
            }
        }
    }
}
