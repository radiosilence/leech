//! One connection to a peer, after the handshake.
//!
//! The connection's task reads and handles messages; a writer task owns the
//! socket's write half. Control messages reach the writer through an
//! unbounded channel and piece data through a small bounded one, so the
//! reading side never waits on the socket: two peers uploading to each other
//! cannot stall with both waiting to write.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, FramedWrite};

use crate::bitfield::Bitfield;
use crate::ext::{ExtHandshake, METADATA_PIECE, MetadataMsg, UT_METADATA};
use crate::picker::{BlockOutcome, ConnId};
use crate::torrent::{Cmd, Event, PeerCounters, State, TorrentShared};
use crate::transport::{Link, PeerAddr, PeerStream};
use crate::window::{Latency, Window};
use crate::wire::{BLOCK, BlockRef, Codec, Handshake, Message};

/// Requests we queue for one peer, and advertise as `reqq`.
const MAX_QUEUED: usize = 2048;
/// Bytes of a peer's requests being read or waiting for the socket: at least
/// this, more as the connection's rate and read latency need (see
/// [`Window`]), and never more than the cap, which bounds the memory one
/// connection holds.
const UPLOAD_FLOOR: u64 = 16 * BLOCK as u64;
const UPLOAD_CAP: u64 = 8 << 20;
/// Piece messages waiting for the socket. Small, so a cancel or a choke
/// still reaches most requests before their data is sent.
const DATA_QUEUE: usize = 4;
/// Largest block we serve. Peers ask for 16 KiB; some ask for more.
const MAX_BLOCK: u32 = 128 * 1024;
/// Requests kept outstanding beyond what the connection's rate and round
/// trip call for (see [`Window`]), and all there are before either is
/// measured.
const MIN_QUEUE: usize = 16;
/// The request queue never falls below this many seconds of the smoothed
/// rate, nor below `INITIAL_QUEUE`: the fixed sizing of earlier versions,
/// which fills paths of tens of milliseconds once the rate is known. The
/// measured window raises the queue above it at the start of a connection,
/// before a rate has been timed, and on round trips too long for it.
const QUEUE_SECONDS: f64 = 3.0;
const INITIAL_QUEUE: usize = 64;
/// Requests another connection has held this long are asked for here too.
const STALE_AFTER: Duration = Duration::from_secs(15);
/// Keepalive interval. Short, so NAT and proxy state on the path survives.
const KEEPALIVE: Duration = Duration::from_secs(30);
/// A peer that sends nothing at all for this long, keepalives included, is
/// gone.
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// After the peer rejects a request it was expected to serve, wait this long
/// before asking it for more, rather than asking again at once.
const REJECT_PAUSE: Duration = Duration::from_secs(1);

type Upload = Pin<Box<dyn Future<Output = io::Result<Served>> + Send>>;

/// An upload finished: its block's length and, if the block was read and
/// handed to the writer, how long the read took.
struct Served {
    len: u64,
    read: Option<Duration>,
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "connection closed")
}

fn protocol(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// The torrent already has as many connections to this peer as it wants.
pub(crate) fn refused() -> io::Error {
    io::Error::new(io::ErrorKind::AlreadyExists, "connection not wanted")
}

struct Conn {
    t: Arc<TorrentShared>,
    id: ConnId,
    counters: Arc<PeerCounters>,
    ctrl: mpsc::UnboundedSender<Message>,
    data: mpsc::Sender<Message>,
    fast: bool,
    am_choking: bool,
    /// `am_choking`, for upload tasks deciding whether to still send.
    choking: Arc<AtomicBool>,
    am_interested: bool,
    peer_choking: bool,
    got_bitfield: bool,
    /// Requests sent and not yet answered: when each was sent, and whether
    /// it was sent with little ahead of it while `recv` was probing.
    outstanding: HashMap<BlockRef, (Instant, bool)>,
    uploads_queued: VecDeque<BlockRef>,
    uploads: FuturesUnordered<Upload>,
    /// Bytes of the uploads in `uploads`.
    uploads_bytes: u64,
    /// Sizes the requests kept outstanding.
    recv: Window,
    /// Sizes the uploads in flight.
    send: Window,
    peer_ext: ExtHandshake,
    last_progress: Instant,
    /// Under a rate limit, when the connection may next be read.
    read_after: Option<tokio::time::Instant>,
    last_sent: Instant,
    last_received: Instant,
    paused_until: Option<Instant>,
    rate_down: f64,
    rate_up: f64,
    tick_down: u64,
    up_total: u64,
    scratch: Vec<BlockRef>,
}

/// Runs a connection until it closes. The handshake has been exchanged.
/// Returns how it ended and the payload bytes it moved either way.
pub(crate) async fn run(
    t: Arc<TorrentShared>,
    stream: PeerStream,
    theirs: Handshake,
    addr: PeerAddr,
    link: Link,
) -> (io::Result<()>, u64) {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
    let Some((id, counters)) = t.register(addr.clone(), &theirs, link, cmd_tx) else {
        return (Err(refused()), 0);
    };
    let (rd, wr) = tokio::io::split(stream);
    let mut reader = FramedRead::with_capacity(rd, Codec, 256 * 1024);
    let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
    let (data_tx, data_rx) = mpsc::channel(DATA_QUEUE);
    let mut writer = tokio::spawn(write_loop(FramedWrite::new(wr, Codec), ctrl_rx, data_rx));

    let now = Instant::now();
    let mut c = Conn {
        t: t.clone(),
        id,
        counters,
        ctrl: ctrl_tx,
        data: data_tx,
        fast: theirs.supports_fast(),
        am_choking: true,
        choking: Arc::new(AtomicBool::new(true)),
        am_interested: false,
        peer_choking: true,
        got_bitfield: false,
        outstanding: HashMap::new(),
        uploads_queued: VecDeque::new(),
        uploads: FuturesUnordered::new(),
        uploads_bytes: 0,
        recv: Window::new(Latency::Shortest, now),
        send: Window::new(Latency::Typical, now),
        peer_ext: ExtHandshake::default(),
        last_progress: now,
        read_after: None,
        last_sent: now,
        last_received: now,
        paused_until: None,
        rate_down: 0.0,
        rate_up: 0.0,
        tick_down: 0,
        up_total: 0,
        scratch: Vec::new(),
    };

    let result = async {
        c.greet(theirs.supports_extensions())?;
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let gate = c.read_after;
            tokio::select! {
                _ = t.cancel.cancelled() => return Ok(()),
                w = &mut writer => return w.unwrap_or_else(|e| Err(io::Error::other(e))),
                _ = tokio::time::sleep_until(gate.unwrap_or_else(tokio::time::Instant::now)), if gate.is_some() => {
                    c.read_after = None;
                    // Time spent held back by the limit is not a stall.
                    c.last_progress = Instant::now();
                }
                frame = reader.next(), if gate.is_none() => match frame {
                    Some(msg) => {
                        c.last_received = Instant::now();
                        c.on_message(msg?).await?
                    }
                    None => return Ok(()),
                },
                Some(cmd) = cmd_rx.recv() => c.on_cmd(cmd)?,
                Some(done) = c.uploads.next(), if !c.uploads.is_empty() => c.on_served(done?),
                _ = tick.tick() => c.on_tick()?,
            }
            c.start_uploads();
            c.fill_requests()?;
        }
    }
    .await;

    writer.abort();
    let error = result.as_ref().err().map(|e: &io::Error| e.to_string());
    t.unregister(id, c.outstanding.keys().copied().collect::<Vec<_>>(), error);
    let moved = c.counters.downloaded.load(Ordering::Relaxed) + c.counters.uploaded.load(Ordering::Relaxed);
    (result, moved)
}

async fn write_loop(
    mut sink: FramedWrite<tokio::io::WriteHalf<PeerStream>, Codec>,
    mut ctrl: mpsc::UnboundedReceiver<Message>,
    mut data: mpsc::Receiver<Message>,
) -> io::Result<()> {
    loop {
        let msg = tokio::select! {
            biased;
            m = ctrl.recv() => match m {
                Some(m) => m,
                None => return Ok(()),
            },
            Some(m) = data.recv() => m,
        };
        sink.feed(msg).await?;
        // Batch whatever else is queued into the same flush, control first.
        loop {
            if let Ok(m) = ctrl.try_recv() {
                sink.feed(m).await?;
            } else if let Ok(m) = data.try_recv() {
                sink.feed(m).await?;
            } else {
                break;
            }
        }
        sink.flush().await?;
    }
}

impl Conn {
    fn send(&mut self, m: Message) -> io::Result<()> {
        self.last_sent = Instant::now();
        self.ctrl.send(m).map_err(|_| closed())
    }

    fn greet(&mut self, extensions: bool) -> io::Result<()> {
        let have = self.t.state.lock().unwrap().picker.have().clone();
        let msg = if self.fast && have.is_full() {
            Message::HaveAll
        } else if self.fast && have.count() == 0 {
            Message::HaveNone
        } else {
            Message::Bitfield(Bytes::copy_from_slice(have.as_bytes()))
        };
        self.send(msg)?;
        if extensions {
            let hs = ExtHandshake {
                ut_metadata: Some(UT_METADATA),
                metadata_size: Some(self.t.info.raw().len() as u64),
                client: Some(self.t.session.client.clone()),
                reqq: Some(MAX_QUEUED as u32),
                listen_port: self.t.session.local_addr.map(|a| a.port()),
            };
            self.send(Message::Extended {
                id: 0,
                payload: hs.encode(),
            })?;
        }
        // A private torrent's peers are known by the info hash (or a pinned
        // certificate), so they are served from the start.
        if self.t.upload && self.t.info.private {
            self.set_choke(false)?;
        }
        Ok(())
    }

    fn set_choke(&mut self, choke: bool) -> io::Result<()> {
        if self.am_choking == choke {
            return Ok(());
        }
        self.am_choking = choke;
        self.choking.store(choke, Ordering::Relaxed);
        if choke {
            // Requests not yet started are dropped; a fast peer is told so.
            for b in std::mem::take(&mut self.uploads_queued) {
                if self.fast {
                    self.send(Message::Reject(b))?;
                }
            }
        }
        {
            let mut s = self.t.state.lock().unwrap();
            if let Some(p) = s.peers.get_mut(&self.id) {
                p.choked = choke;
                if !choke {
                    p.last_unchoked = Some(Instant::now());
                }
            }
        }
        self.send(if choke { Message::Choke } else { Message::Unchoke })
    }

    fn set_interested(&mut self, interested: bool) -> io::Result<()> {
        self.am_interested = interested;
        self.counters.am_interested.store(interested, Ordering::Relaxed);
        self.send(if interested {
            Message::Interested
        } else {
            Message::NotInterested
        })
    }

    fn release_all(&mut self) {
        if self.outstanding.is_empty() {
            return;
        }
        let mut s = self.t.state.lock().unwrap();
        for (b, _) in self.outstanding.drain() {
            s.picker.release(self.id, b);
        }
        self.counters.outstanding.store(0, Ordering::Relaxed);
    }

    /// Updates interest after learning what the peer has.
    fn update_interest(&mut self) -> io::Result<()> {
        let wants = {
            let s = self.t.state.lock().unwrap();
            s.peers
                .get(&self.id)
                .map(|p| s.picker.wants_from(&p.bits))
                .unwrap_or(false)
        };
        if wants != self.am_interested {
            self.set_interested(wants)?;
        }
        Ok(())
    }

    fn set_peer_bits(&mut self, bits: Bitfield) -> io::Result<()> {
        if self.got_bitfield {
            return Err(protocol("bitfield sent twice"));
        }
        self.got_bitfield = true;
        let mut s = self.t.state.lock().unwrap();
        s.picker.peer_bitfield(&bits);
        if let Some(p) = s.peers.get_mut(&self.id) {
            p.bits = bits;
        }
        Ok(())
    }

    async fn on_message(&mut self, msg: Message) -> io::Result<()> {
        let n = self.t.info.num_pieces();
        match msg {
            Message::KeepAlive | Message::Suggest(_) | Message::AllowedFast(_) | Message::Port(_) => {}
            Message::Unknown { .. } => {}
            Message::Choke | Message::Unchoke => {
                let choking = matches!(msg, Message::Choke);
                self.peer_choking = choking;
                self.counters.peer_choking.store(choking, Ordering::Relaxed);
                if choking {
                    self.release_all();
                }
            }
            Message::Interested | Message::NotInterested => {
                let interested = matches!(msg, Message::Interested);
                let unchoke_now = {
                    let mut s = self.t.state.lock().unwrap();
                    let unchoked = s.peers.values().filter(|p| !p.choked).count();
                    if let Some(p) = s.peers.get_mut(&self.id) {
                        p.interested = interested;
                    }
                    interested && unchoked < 8 && self.t.upload
                };
                if unchoke_now {
                    self.set_choke(false)?;
                }
            }
            Message::Have(p) => {
                if p >= n {
                    return Err(protocol(format!("have for piece {p} of {n}")));
                }
                {
                    let mut s = self.t.state.lock().unwrap();
                    let fresh = s.peers.get_mut(&self.id).is_some_and(|e| e.bits.set(p));
                    if fresh {
                        s.picker.peer_has(p);
                    }
                }
                self.got_bitfield = true;
                if !self.am_interested {
                    self.update_interest()?;
                }
            }
            Message::Bitfield(b) => {
                let bits = Bitfield::from_bytes(&b, n).ok_or_else(|| protocol("bitfield of the wrong length"))?;
                self.set_peer_bits(bits)?;
                self.update_interest()?;
            }
            Message::HaveAll => {
                self.set_peer_bits(Bitfield::full(n))?;
                self.update_interest()?;
            }
            Message::HaveNone => {
                self.set_peer_bits(Bitfield::new(n))?;
            }
            Message::Request(b) => self.on_request(b)?,
            Message::Cancel(b) => self.uploads_queued.retain(|q| *q != b),
            Message::Reject(b) => {
                if self.outstanding.remove(&b).is_some() {
                    self.t.state.lock().unwrap().picker.release(self.id, b);
                    self.counters
                        .outstanding
                        .store(self.outstanding.len() as u64, Ordering::Relaxed);
                    if !self.peer_choking {
                        self.paused_until = Some(Instant::now() + REJECT_PAUSE);
                    }
                }
            }
            Message::Piece { piece, offset, data } => self.on_piece(piece, offset, data).await?,
            Message::Extended { id, payload } => self.on_extended(id, payload)?,
        }
        Ok(())
    }

    fn on_request(&mut self, b: BlockRef) -> io::Result<()> {
        let valid = b.piece < self.t.info.num_pieces()
            && b.len > 0
            && b.len <= MAX_BLOCK
            && (b.offset as u64 + b.len as u64) <= self.t.info.piece_size(b.piece);
        if !valid {
            return Err(protocol(format!("bad request {b:?}")));
        }
        let have = self.t.state.lock().unwrap().picker.have().get(b.piece);
        if self.am_choking || !have || !self.t.upload || self.uploads_queued.len() >= MAX_QUEUED {
            if self.fast {
                self.send(Message::Reject(b))?;
            }
            return Ok(());
        }
        self.uploads_queued.push_back(b);
        Ok(())
    }

    fn on_served(&mut self, s: Served) {
        self.uploads_bytes -= s.len;
        if let Some(read) = s.read {
            let now = Instant::now();
            self.send.latency(now, read, false);
            self.send.delivered(now, s.len);
        }
    }

    fn start_uploads(&mut self) {
        let target = self.send.target(Instant::now(), UPLOAD_FLOOR, UPLOAD_CAP);
        while self.uploads_bytes < target {
            let Some(b) = self.uploads_queued.pop_front() else {
                return;
            };
            self.uploads_bytes += b.len as u64;
            let t = self.t.clone();
            let ctrl = self.ctrl.clone();
            let data = self.data.clone();
            let choking = self.choking.clone();
            let counters = self.counters.clone();
            let fast = self.fast;
            self.uploads.push(Box::pin(async move {
                let len = b.len as u64;
                let skipped = Served { len, read: None };
                let started = Instant::now();
                let read = {
                    let _permit = t.disk.clone().acquire_owned().await.map_err(|_| closed())?;
                    let storage = t.storage.clone();
                    let at = b.piece as u64 * t.info.piece_length + b.offset as u64;
                    tokio::task::spawn_blocking(move || {
                        let mut buf = vec![0u8; b.len as usize];
                        storage.read(at, &mut buf).map(|_| Bytes::from(buf))
                    })
                    .await
                    .map_err(io::Error::other)?
                };
                let read_time = started.elapsed();
                let block = match read {
                    Ok(block) => block,
                    Err(e) => {
                        t.emit(Event::StorageError {
                            piece: b.piece,
                            kind: e.kind(),
                            error: e.to_string(),
                        });
                        if fast {
                            let _ = ctrl.send(Message::Reject(b));
                        }
                        return Ok(skipped);
                    }
                };
                if choking.load(Ordering::Relaxed) {
                    return Ok(skipped);
                }
                if let Some(l) = &t.limit {
                    l.take(len).await;
                    // The wait can be long enough for the peer to have been
                    // choked meanwhile.
                    if choking.load(Ordering::Relaxed) {
                        return Ok(skipped);
                    }
                }
                data.send(Message::Piece {
                    piece: b.piece,
                    offset: b.offset,
                    data: block,
                })
                .await
                .map_err(|_| closed())?;
                counters.uploaded.fetch_add(len, Ordering::Relaxed);
                t.uploaded.fetch_add(len, Ordering::Relaxed);
                Ok(Served {
                    len,
                    read: Some(read_time),
                })
            }));
        }
    }

    async fn on_piece(&mut self, piece: u32, offset: u32, data: Bytes) -> io::Result<()> {
        let b = BlockRef {
            piece,
            offset,
            len: data.len() as u32,
        };
        let len = data.len() as u64;
        // Over the limit, the connection is not read again until the debt
        // is paid, so TCP slows the sender down rather than data piling up;
        // everything else the connection does carries on meanwhile.
        if let Some(l) = &self.t.limit {
            let wait = l.reserve(len);
            if !wait.is_zero() {
                self.read_after = Some(tokio::time::Instant::now() + wait);
            }
        }
        let now = Instant::now();
        if let Some((asked, clean)) = self.outstanding.remove(&b) {
            self.recv.latency(now, now.duration_since(asked), clean);
        }
        self.counters
            .outstanding
            .store(self.outstanding.len() as u64, Ordering::Relaxed);
        self.last_progress = now;
        self.tick_down += len;
        self.counters.downloaded.fetch_add(len, Ordering::Relaxed);

        let outcome = self.t.state.lock().unwrap().picker.on_block(self.id, b);
        match outcome {
            BlockOutcome::Accepted { cancel } => {
                self.recv.delivered(now, len);
                self.t.downloaded.fetch_add(len, Ordering::Relaxed);
                if let Some(other) = cancel
                    && let Some(p) = self.t.state.lock().unwrap().peers.get(&other)
                {
                    let _ = p.tx.send(Cmd::Cancel(b));
                }
                // Waiting here for a disk slot holds back reading from this
                // peer, which is the backpressure a slow disk needs.
                let permit = self.t.disk.clone().acquire_owned().await.map_err(|_| closed())?;
                let t = self.t.clone();
                tokio::task::spawn_blocking(move || {
                    let at = b.piece as u64 * t.info.piece_length + b.offset as u64;
                    let r = t.storage.write(at, &data);
                    drop(permit);
                    t.block_written(b, r);
                });
            }
            BlockOutcome::Duplicate | BlockOutcome::Unexpected => {
                self.t.wasted.fetch_add(len, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn on_extended(&mut self, id: u8, payload: Bytes) -> io::Result<()> {
        if id == 0 {
            if let Some(hs) = ExtHandshake::parse(&payload) {
                if let Some(client) = &hs.client {
                    let mut s = self.t.state.lock().unwrap();
                    if let Some(p) = s.peers.get_mut(&self.id) {
                        p.client = Some(client.clone());
                    }
                }
                self.peer_ext = hs;
            }
            return Ok(());
        }
        if id != UT_METADATA {
            return Ok(());
        }
        let Some(their_id) = self.peer_ext.ut_metadata else {
            return Ok(());
        };
        if let Some(MetadataMsg::Request(piece)) = MetadataMsg::parse(&payload) {
            let raw = self.t.info.raw();
            let start = piece as usize * METADATA_PIECE;
            let reply = if start < raw.len() {
                MetadataMsg::Data {
                    piece,
                    total: raw.len() as u64,
                    data: Bytes::copy_from_slice(&raw[start..(start + METADATA_PIECE).min(raw.len())]),
                }
            } else {
                MetadataMsg::Reject(piece)
            };
            self.send(Message::Extended {
                id: their_id,
                payload: reply.encode(),
            })?;
        }
        Ok(())
    }

    fn on_cmd(&mut self, cmd: Cmd) -> io::Result<()> {
        match cmd {
            Cmd::Have(p) => self.send(Message::Have(p))?,
            Cmd::Cancel(b) => {
                if self.outstanding.remove(&b).is_some() {
                    self.counters
                        .outstanding
                        .store(self.outstanding.len() as u64, Ordering::Relaxed);
                    self.send(Message::Cancel(b))?;
                }
            }
            Cmd::Choke(choke) => self.set_choke(choke)?,
            Cmd::NotInterested => {
                if self.am_interested {
                    self.set_interested(false)?;
                }
            }
        }
        Ok(())
    }

    fn on_tick(&mut self) -> io::Result<()> {
        let now = Instant::now();
        let up_total = self.counters.uploaded.load(Ordering::Relaxed);
        self.rate_down += (self.tick_down as f64 - self.rate_down) * 0.3;
        self.rate_up += ((up_total - self.up_total) as f64 - self.rate_up) * 0.3;
        self.tick_down = 0;
        self.up_total = up_total;
        self.counters.rate_down.store(self.rate_down as u64, Ordering::Relaxed);
        self.counters.rate_up.store(self.rate_up as u64, Ordering::Relaxed);
        tracing::trace!(
            conn = ?self.id,
            outstanding = self.outstanding.len(),
            queue_target = self.queue_target(now),
            recv_rate = self.recv.rate(now) as u64,
            probing = self.recv.probing(now),
            uploads_bytes = self.uploads_bytes,
            uploads_queued = self.uploads_queued.len(),
            send_rate = self.send.rate(now) as u64,
            "pipeline"
        );

        if self.outstanding.is_empty() {
            self.last_progress = now;
        } else if now.duration_since(self.last_progress) > self.t.stall_timeout {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "no data for {}s with {} requests outstanding",
                    self.t.stall_timeout.as_secs(),
                    self.outstanding.len()
                ),
            ));
        }
        if now.duration_since(self.last_received) > IDLE_TIMEOUT {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("peer silent for {}s", IDLE_TIMEOUT.as_secs()),
            ));
        }
        if now.duration_since(self.last_sent) >= KEEPALIVE {
            self.send(Message::KeepAlive)?;
        }
        Ok(())
    }

    /// Requests to keep outstanding: the connection's measured rate × round
    /// trip with headroom, or the fixed sizing if that is more, within what
    /// the peer said it queues.
    fn queue_target(&self, now: Instant) -> usize {
        let peer_max = self.peer_ext.reqq.map_or(250, |r| r as usize).clamp(1, MAX_QUEUED);
        let block = BLOCK as u64;
        let measured = self.recv.target(now, MIN_QUEUE as u64 * block, peer_max as u64 * block) / block;
        let fixed = ((self.rate_down * QUEUE_SECONDS / BLOCK as f64) as usize).max(INITIAL_QUEUE);
        (measured as usize).max(fixed).clamp(1, peer_max)
    }

    fn fill_requests(&mut self) -> io::Result<()> {
        if self.peer_choking || !self.am_interested {
            return Ok(());
        }
        let now = Instant::now();
        if self.paused_until.is_some_and(|u| now < u) {
            return Ok(());
        }
        self.paused_until = None;
        let target = self.queue_target(now);
        let want = target.saturating_sub(self.outstanding.len());
        // Top up in batches rather than one request per block received.
        if want < (target / 8).clamp(1, 32) && !self.outstanding.is_empty() {
            return Ok(());
        }
        let mut picked = std::mem::take(&mut self.scratch);
        picked.clear();
        {
            let mut s = self.t.state.lock().unwrap();
            let State { picker, peers, .. } = &mut *s;
            let Some(p) = peers.get(&self.id) else {
                self.scratch = picked;
                return Ok(());
            };
            picker.pick(self.id, &p.bits, want, now, STALE_AFTER, &mut picked);
        }
        // A request sent while probing with little ahead of it measures the
        // path. While the fixed sizing holds the queue above that, the probe
        // does not complete, and need not: the measured window is then the
        // smaller of the two.
        let probing = self.recv.probing(now);
        for &b in &picked {
            let clean = probing && self.outstanding.len() < MIN_QUEUE;
            self.outstanding.insert(b, (now, clean));
            self.send(Message::Request(b))?;
        }
        self.counters
            .outstanding
            .store(self.outstanding.len() as u64, Ordering::Relaxed);
        if picked.is_empty() && self.outstanding.is_empty() && self.t.is_complete() && self.am_interested {
            self.set_interested(false)?;
        }
        self.scratch = picked;
        Ok(())
    }
}
