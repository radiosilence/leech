//! Copying a tree, or one file, from one place to another, rsync style.
//!
//! Each side is an [`Endpoint`]: a worker in this process for a local path,
//! `leech serve` over SSH for a remote one. Both are scanned, the plan is
//! worked out here, and the sender hashes what has to go into a private
//! torrent that the receiver fetches. The host always listens and this
//! process always dials, directly (or through a proxy) when the host's port
//! can be reached and through SSH when it cannot.
//!
//! The files to send go in batches, each its own torrent: the first small,
//! so data starts to move within seconds, and each after it larger, up to a
//! ceiling. The sender hashes the next batch while the last is sent, so a
//! copy takes about as long as the slower of hashing and sending rather than
//! both, and its progress is reported for the whole copy.
//!
//! An attempt that loses the SSH connection, or moves no data for too long,
//! is started again from the scan: finished files, the earlier batches'
//! among them, are then unchanged, and the receiver resumes the rest from
//! its part files.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use leech_backend::{Kind, RelPath};
use leech_engine::{Connector, PeerAddr};
use serde::Serialize;
use tokio::sync::mpsc;

use crate::location::{self, Location};
use crate::pick::{self, Chooser, Pick};
use crate::plan::{self, PlanOptions};
use crate::proto::{
    ApplyReply, BuildReply, Changes, Entry, Event, FilterSpec, HelloReply, ManifestReply, Net, Op, PeerProgress,
    RecvFile, Request, RouteSpec, Snapshot, Started, StatReply, Summary,
};
use crate::remote::{Endpoint, Lost, Ssh};
use crate::routes;
use crate::worker::Worker;

#[derive(Debug, Clone)]
pub struct Options {
    pub delete: bool,
    pub checksum: bool,
    pub dry_run: bool,
    pub exclude: Vec<String>,
    /// `--pick`: only the matching files the user chooses are copied.
    pub pick: Option<Arc<Pick>>,
    /// Shows the pick's checklist; without one every match is taken.
    pub chooser: Option<Chooser>,
    /// Connections to open to the peer.
    pub connections: usize,
    /// Pinned TLS on peer connections.
    pub tls: bool,
    /// `socks5://…` or `http://…` for peer connections.
    pub proxy: Option<String>,
    /// Carry peer connections inside SSH from the start.
    pub tunnel: bool,
    /// The remote shell command, `ssh` and its options.
    pub rsh: Vec<String>,
    /// The port the host listens on (0 for any).
    pub port: u16,
    /// The address to dial the host at, instead of its SSH host name.
    pub connect: Option<String>,
    pub remote_leech: Option<String>,
    /// Keep a leech installed on the host for next time.
    pub keep_remote: bool,
    /// Bytes a second to hold the data to.
    pub limit: Option<u64>,
    /// Failed attempts in a row, with no data moved, to give up after;
    /// `None` keeps trying until interrupted.
    pub retries: Option<u32>,
    /// An attempt that moves no data for this long is started again.
    pub stall: Duration,
    /// `--watch`: the source's end watches it for changes from the moment
    /// a [`Link`] is opened.
    pub watch: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            delete: false,
            checksum: false,
            dry_run: false,
            exclude: Vec::new(),
            pick: None,
            chooser: None,
            connections: 4,
            tls: true,
            proxy: None,
            tunnel: false,
            rsh: vec!["ssh".into()],
            port: 0,
            connect: None,
            remote_leech: None,
            keep_remote: true,
            limit: None,
            retries: None,
            stall: Duration::from_secs(120),
            watch: false,
        }
    }
}

/// How long a direct data connection may take before SSH carries the
/// transfer instead.
const DIRECT_TIMEOUT: Duration = Duration::from_secs(3);
/// How long each data connection gives the direct path before trying SSH.
const FALLBACK_PATIENCE: Duration = Duration::from_secs(5);
/// Before any data has arrived, an attempt is given this long.
const FIRST_DATA: Duration = Duration::from_secs(30);
/// Bytes in a copy's first batch: hashed in seconds even from a slow disk.
const FIRST_BATCH: u64 = 256 << 20;
/// Each batch is twice the last, up to this. Starting a batch takes a
/// second or two; at this size that is well under one per cent of sending
/// it, and the batch is still likely to be in the page cache when it is read
/// again to be sent.
const MAX_BATCH: u64 = 8 << 30;

/// The first and largest batch sizes. `LEECH_BATCH_BYTES=FIRST,MAX`
/// overrides them, for tests.
fn batch_sizes() -> (u64, u64) {
    std::env::var("LEECH_BATCH_BYTES")
        .ok()
        .and_then(|v| {
            let (a, b) = v.split_once(',')?;
            Some((a.trim().parse().ok()?, b.trim().parse().ok()?))
        })
        .unwrap_or((FIRST_BATCH, MAX_BATCH))
}

/// Splits `send`, in order, into batches of at least `first` bytes, each
/// twice the size of the last up to `max`. What is left at the end joins
/// the last batch when it is less than half a batch, so a copy smaller than
/// one and a half first batches is sent in one.
fn batches(send: &[Entry], first: u64, max: u64) -> Vec<Range<usize>> {
    let mut out: Vec<Range<usize>> = Vec::new();
    let (mut start, mut bytes, mut target) = (0, 0u64, first.max(1));
    for (i, e) in send.iter().enumerate() {
        bytes += e.size;
        if bytes >= target {
            out.push(start..i + 1);
            start = i + 1;
            bytes = 0;
            target = target.saturating_mul(2).min(max.max(first)).max(1);
        }
    }
    if start < send.len() {
        match out.last_mut() {
            Some(last) if bytes < target / 2 => last.end = send.len(),
            _ => out.push(start..send.len()),
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Src,
    Dst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Connecting,
    Scanning,
    Hashing,
    Checking,
    Transferring,
    Finishing,
    /// Asking peers for a public torrent's info dictionary.
    Metadata,
    /// Fetching a public torrent.
    Downloading,
    /// Serving a public torrent until interrupted.
    Seeding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Send,
    Delete,
    Mkdir,
    Symlink,
    Empty,
}

/// What a sync tells whoever shows its progress.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Report {
    Phase {
        phase: Phase,
    },
    Planned {
        files: u64,
        bytes: u64,
        unchanged: u64,
        deleted: u64,
    },
    /// A change a dry run would make.
    Change {
        change: Change,
        path: String,
        size: u64,
    },
    Event {
        side: Side,
        event: Event,
    },
    Note {
        message: String,
    },
    Warning {
        message: String,
    },
    /// A public torrent being shared.
    Shared {
        magnet: String,
        info_hash: String,
        name: String,
        bytes: u64,
        files: u64,
    },
    /// A copy sent in batches starting on one (counted from 0).
    Batch {
        batch: u32,
        batches: u32,
        files: u64,
        bytes: u64,
    },
    Retry {
        attempt: u32,
        /// The most failures in a row allowed, if limited.
        #[serde(skip_serializing_if = "Option::is_none")]
        retries: Option<u32>,
        error: String,
        wait: u64,
    },
}

pub type Reporter = Arc<dyn Fn(Report) + Send + Sync>;

#[derive(Debug, Clone, Default, Serialize)]
pub struct Outcome {
    /// Files whose content was sent (or would be, in a dry run).
    pub files: u64,
    pub bytes: u64,
    /// Bytes that crossed the network.
    pub downloaded: u64,
    pub unchanged: u64,
    pub deleted: u64,
    /// Paths that could not be copied, or changed, with why.
    pub failed: Vec<(String, String)>,
    /// Parts of either tree that could not be listed.
    pub errors: Vec<String>,
    pub dry_run: bool,
    pub attempts: u32,
    pub seconds: f64,
    /// Bytes sent to other peers of a public torrent.
    #[serde(skip_serializing_if = "is_zero")]
    pub uploaded: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Outcome {
    pub fn complete(&self) -> bool {
        self.failed.is_empty() && self.errors.is_empty()
    }
}

/// Nothing moved for too long.
#[derive(Debug, thiserror::Error)]
#[error("no data moved for {}s{}", .secs, .last_error.as_ref().map(|e| format!(" (last connection error: {e})")).unwrap_or_default())]
pub struct Stalled {
    secs: u64,
    last_error: Option<String>,
}

/// Whether a failed copy is worth trying again: the connection to the host
/// was lost or never made (an unreachable host, a timeout), or nothing
/// moved for too long, rather than the copy being impossible.
pub fn retryable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Lost>() || c.is::<Stalled>())
}

/// What an attempt got done before it failed, counted from its events.
#[derive(Debug, Default, Clone, Copy)]
struct Tally {
    files: u64,
    bytes: u64,
    downloaded: u64,
}

/// Copies `src` to `dst` once, retrying as [`cycle`] does.
pub async fn run(src: &Location, dst: &Location, opts: &Options, report: Reporter) -> anyhow::Result<Outcome> {
    let mut link = None;
    let result = cycle(&mut link, src, dst, opts, &report).await;
    if let Some(l) = link {
        l.close().await;
    }
    result
}

/// Copies `src` to `dst` over `link`, opening it first when there is none.
/// An attempt that loses a host for good, or moves no data for too long,
/// closes the link and starts again on a new one; the link left open is the
/// caller's to reuse or close.
pub async fn cycle(
    link: &mut Option<Link>,
    src: &Location,
    dst: &Location,
    opts: &Options,
    report: &Reporter,
) -> anyhow::Result<Outcome> {
    if src.is_remote() && dst.is_remote() {
        bail!("copying between two hosts is not supported: run leech on one of them");
    }
    let start = Instant::now();
    let mut tunnel = opts.tunnel;
    // Kept for every attempt, so a batch built again finds its piece hashes
    // cached.
    let mut piece_length = None;
    let mut attempt = 0;
    // Failed attempts since data last moved.
    let mut failures = 0;
    // Work done by attempts that failed: the last one finds those files
    // unchanged.
    let mut carried = Tally::default();
    loop {
        attempt += 1;
        let tally = Arc::new(Mutex::new(Tally::default()));
        let result = async {
            if link.is_none() {
                report(Report::Phase {
                    phase: Phase::Connecting,
                });
                // Kept where the caller can close it as soon as it exists,
                // so a run stopped while it is starting still ends the host
                // session.
                *link = Some(Link::connect(src, dst, opts, report).await?);
                if let Some(l) = link.as_mut()
                    && let Err(e) = l.start(report).await
                {
                    close(link).await;
                    return Err(e);
                }
            }
            let Some(l) = link.as_mut() else {
                bail!("no connection to copy over");
            };
            once(l, src, dst, opts, report, (&mut tunnel, &mut piece_length), &tally).await
        }
        .await;
        match result {
            Ok(mut o) => {
                o.attempts = attempt;
                o.seconds = start.elapsed().as_secs_f64();
                o.files += carried.files;
                o.bytes += carried.bytes;
                o.downloaded += carried.downloaded;
                o.unchanged = o.unchanged.saturating_sub(carried.files);
                return Ok(o);
            }
            Err(e) if retryable(&e) && opts.retries.is_none_or(|n| failures < n) => {
                close(link).await;
                let t = *tally.lock().unwrap();
                carried.files += t.files;
                carried.bytes += t.bytes;
                carried.downloaded += t.downloaded;
                // An attempt that moved data was worth making: the count,
                // and the wait, start over.
                failures = if t.downloaded > 0 { 1 } else { failures + 1 };
                let wait = (2u64 << (failures - 1).min(4)).min(30);
                report(Report::Retry {
                    attempt: failures,
                    retries: opts.retries,
                    error: format!("{e:#}"),
                    wait,
                });
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
            Err(e) => {
                if link.as_ref().is_some_and(Link::is_closed) {
                    close(link).await;
                }
                return Err(e);
            }
        }
    }
}

/// Closes `link`, if open. It stays in place until closed, so a close
/// that is itself interrupted can be made again.
pub async fn close(link: &mut Option<Link>) {
    if let Some(l) = link.as_ref() {
        l.close().await;
    }
    *link = None;
}

/// The two ends of a copy, open for as long as copies keep being made
/// between them: one copy, or every copy of a `--watch`.
pub struct Link {
    s: Arc<Endpoint>,
    d: Arc<Endpoint>,
    events: mpsc::UnboundedReceiver<(Side, Event)>,
    /// Reconnections to the host, when there is one.
    reconnects: Option<tokio::sync::watch::Receiver<u64>>,
    /// Changes to the watched source that a copy has started after.
    seen: u64,
    /// Names the run, for claiming it on a host.
    key: String,
    /// What `--watch` watches: the source's path and what is left out.
    watch: Option<(String, FilterSpec)>,
    /// The request waiting for the next change, kept between waits: a
    /// reconnection does not end it, and it is sent again by itself.
    asked: Option<std::pin::Pin<Box<dyn std::future::Future<Output = anyhow::Result<Changes>> + Send>>>,
}

impl Link {
    /// Opens both ends.
    async fn connect(src: &Location, dst: &Location, opts: &Options, report: &Reporter) -> anyhow::Result<Link> {
        let (events, rx) = mpsc::unbounded_channel();
        let (s, d) = tokio::try_join!(
            open(src, Side::Src, opts, &events, report),
            open(dst, Side::Dst, opts, &events, report)
        )?;
        Ok(Link {
            // A reconnection to the destination leaves nothing unknown
            // about the source.
            reconnects: s.reconnects(),
            s: Arc::new(s),
            d: Arc::new(d),
            events: rx,
            seen: 0,
            key: run_key(src, dst),
            watch: opts.watch.then(|| {
                (
                    src.path().to_string(),
                    FilterSpec {
                        exclude: opts.exclude.clone(),
                    },
                )
            }),
            asked: None,
        })
    }

    /// Claims the run on the host and, for `--watch`, starts watching the
    /// source.
    async fn start(&mut self, report: &Reporter) -> anyhow::Result<()> {
        for e in [&self.s, &self.d] {
            if matches!(**e, Endpoint::Remote(_)) {
                e.call(Request::Claim { key: self.key.clone() }).await?;
            }
        }
        if let Some((path, filter)) = &self.watch {
            // Watching starts before the first copy, so a change made
            // during it is not missed.
            let c = self
                .s
                .get::<Changes>(Request::Watch {
                    path: path.clone(),
                    filter: filter.clone(),
                })
                .await
                .with_context(|| format!("watching {path}"))?;
            self.asked = None;
            self.seen = c.count;
            if let Some(message) = c.notice {
                report(Report::Warning { message });
            }
        }
        Ok(())
    }

    /// Whether a host has gone for good.
    pub fn is_closed(&self) -> bool {
        self.s.is_closed() || self.d.is_closed()
    }

    /// Ends the sessions on any host.
    pub async fn close(&self) {
        tokio::join!(self.s.close(), self.d.close());
    }

    /// Waits, between copies, for the watched source to change since the
    /// last copy started, or for a lost connection to a host to be made
    /// again: what changed meanwhile cannot be known, so that calls for a
    /// copy too. Warnings from either end are passed on meanwhile. An error
    /// means the link is no use any more.
    pub async fn changed(&mut self, report: &Reporter) -> anyhow::Result<()> {
        enum Woke {
            Changed(anyhow::Result<Changes>),
            Reconnected,
            Lost(anyhow::Error),
            Event(Side, Event),
        }
        loop {
            let asked = self.asked.get_or_insert_with(|| {
                let (s, after) = (self.s.clone(), self.seen);
                Box::pin(async move { s.get::<Changes>(Request::Changed { after, now: false }).await })
            });
            let reconnects = self.reconnects.as_mut();
            let reconnected = async move {
                let Some(r) = reconnects else {
                    return std::future::pending().await;
                };
                if r.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            let woke = tokio::select! {
                r = asked.as_mut() => Woke::Changed(r),
                () = reconnected => Woke::Reconnected,
                e = self.s.lost() => Woke::Lost(e),
                e = self.d.lost() => Woke::Lost(e),
                Some((side, event)) = self.events.recv() => Woke::Event(side, event),
            };
            match woke {
                Woke::Changed(r) => {
                    self.asked = None;
                    let c = match r {
                        Ok(c) => c,
                        Err(e) if not_watching(&e) => return self.watch_again(report).await,
                        Err(e) => return Err(e),
                    };
                    if let Some(message) = c.notice {
                        report(Report::Warning { message });
                    }
                    // Asked before a catch-up copy that has covered it.
                    if c.count <= self.seen {
                        continue;
                    }
                    self.seen = c.count;
                    return Ok(());
                }
                Woke::Reconnected => {
                    // The copy about to start covers whatever the host has
                    // counted so far; the request waiting for a change was
                    // sent again and stays.
                    let now = self
                        .s
                        .get::<Changes>(Request::Changed {
                            after: self.seen,
                            now: true,
                        })
                        .await;
                    let now = match now {
                        Ok(c) => c,
                        Err(e) if not_watching(&e) => return self.watch_again(report).await,
                        Err(e) => return Err(e),
                    };
                    report(Report::Note {
                        message: "copying again in case anything changed while disconnected".into(),
                    });
                    self.seen = now.count;
                    if let Some(message) = now.notice {
                        report(Report::Warning { message });
                    }
                    return Ok(());
                }
                Woke::Lost(e) => return Err(e),
                Woke::Event(side, event @ Event::Warning { .. }) => report(Report::Event { side, event }),
                Woke::Event(..) => {}
            }
        }
    }

    /// Claims the run and watches the source again, for a host session
    /// that is not the one the watch was started in; a copy follows, since
    /// what changed meanwhile is unknown.
    async fn watch_again(&mut self, report: &Reporter) -> anyhow::Result<()> {
        report(Report::Note {
            message: "the host session was started afresh; watching the source again".into(),
        });
        self.start(report).await
    }
}

/// Whether `e` says the source's end is not watching anything.
fn not_watching(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains(crate::proto::NOT_WATCHING)
}

async fn open(
    loc: &Location,
    side: Side,
    opts: &Options,
    events: &mpsc::UnboundedSender<(Side, Event)>,
    report: &Reporter,
) -> anyhow::Result<Endpoint> {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let forward = events.clone();
    tokio::spawn(async move {
        while let Some(e) = rx.recv().await {
            if forward.send((side, e)).is_err() {
                break;
            }
        }
    });
    match loc {
        Location::Local(_) => Ok(Endpoint::Local(Worker::new(tx)?)),
        Location::Remote { host, .. } => {
            let mut ssh = Ssh::new(&opts.rsh, host, opts.remote_leech.clone());
            ssh.keep = opts.keep_remote;
            let report = report.clone();
            let note: crate::remote::Note = Arc::new(move |message| report(Report::Note { message }));
            // The host keeps this session going through dropped
            // connections, until it is told it is over.
            let session: String = (0..16)
                .map(|_| char::from_digit(rand::random_range(0..16), 16).unwrap_or('0'))
                .collect();
            Ok(Endpoint::Remote(ssh.connect(tx, note, Some(session)).await?))
        }
    }
}

/// Names a run, the same each time it is started again on this machine: a
/// digest of the machine, the user and both locations, so the host learns
/// nothing from it.
fn run_key(src: &Location, dst: &Location) -> String {
    use sha2::{Digest, Sha256};
    let place = |l: &Location| match l {
        Location::Local(p) => std::path::absolute(p).map_or_else(|_| p.clone(), |p| p.display().to_string()),
        Location::Remote { host, path } => format!("{host}:{path}"),
    };
    let user = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default();
    let digest = Sha256::digest(format!("{}\0{user}\0{}\0{}", machine(), place(src), place(dst)));
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(unix)]
fn machine() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: the buffer is as long as the length passed.
    if unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) } != 0 {
        return String::new();
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

#[cfg(not(unix))]
fn machine() -> String {
    std::env::var("COMPUTERNAME").unwrap_or_default()
}

/// When data last moved, for the stall watchdog.
struct Liveness {
    state: Mutex<LiveState>,
}

struct LiveState {
    downloaded: u64,
    since: Instant,
    any: bool,
    last_error: Option<String>,
}

impl Liveness {
    fn new() -> Liveness {
        Liveness {
            state: Mutex::new(LiveState {
                downloaded: 0,
                since: Instant::now(),
                any: false,
                last_error: None,
            }),
        }
    }

    fn reset(&self) {
        let mut s = self.state.lock().unwrap();
        s.since = Instant::now();
        s.downloaded = 0;
        s.any = false;
    }

    /// Starts the stall clock again, keeping what has been seen.
    fn rearm(&self) {
        self.state.lock().unwrap().since = Instant::now();
    }

    fn saw(&self, downloaded: u64) {
        let mut s = self.state.lock().unwrap();
        if downloaded > s.downloaded {
            s.downloaded = downloaded;
            s.since = Instant::now();
            s.any = true;
        }
    }

    /// Resolves once nothing has moved for too long.
    async fn stalled(&self, after: Duration) -> (Stalled, bool) {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let s = self.state.lock().unwrap();
            let limit = if s.any { after } else { FIRST_DATA.min(after) };
            if s.since.elapsed() >= limit {
                return (
                    Stalled {
                        secs: limit.as_secs(),
                        last_error: s.last_error.clone(),
                    },
                    s.any,
                );
            }
        }
    }
}

/// Puts the sender's connections, when this end is the sender and reports
/// them, in place of the receiver's in `s`; the rest of the receiver's
/// progress stands.
fn with_sender_peers(s: &mut Snapshot, sender: Option<&(u32, Vec<PeerProgress>)>) {
    if let Some((connections, peers)) = sender {
        s.connections = *connections;
        s.peers.clone_from(peers);
    }
}

/// The progress of a copy sent in batches, summed over its batches. Each
/// batch's events carry its number, so one that arrives late, after the
/// next batch has started, is still counted where it belongs.
#[derive(Debug, Default)]
struct Whole {
    /// Payload bytes and files of the whole copy, less any its builds left
    /// out.
    bytes: u64,
    files: u64,
    /// Bytes hashed of each batch, and of those how many were cached.
    hashed: BTreeMap<u32, (u64, u64)>,
    /// The latest figures of each batch received.
    received: BTreeMap<u32, Received>,
}

#[derive(Debug, Default, Clone, Copy)]
struct Received {
    verified: u64,
    downloaded: u64,
    files_done: u64,
    wasted: u64,
    hash_failures: u64,
}

impl Whole {
    /// Hashing of the whole copy, given where `batch` has got to: done,
    /// total and cached.
    fn hashing(&mut self, batch: u32, done: u64, cached: u64) -> (u64, u64, u64) {
        self.hashed.insert(batch, (done, cached));
        let (done, cached) = self.hashed.values().fold((0, 0), |a, h| (a.0 + h.0, a.1 + h.1));
        (done, self.bytes, cached)
    }

    /// Turns a batch's snapshot into one of the whole copy. The rate,
    /// files in progress and connections stay the batch's.
    fn progress(&mut self, s: &mut Snapshot) {
        self.received.insert(
            s.batch,
            Received {
                verified: s.verified,
                downloaded: s.downloaded,
                files_done: s.files_done,
                wasted: s.wasted,
                hash_failures: s.hash_failures,
            },
        );
        let mut sum = Received::default();
        for r in self.received.values() {
            sum.verified += r.verified;
            sum.downloaded += r.downloaded;
            sum.files_done += r.files_done;
            sum.wasted += r.wasted;
            sum.hash_failures += r.hash_failures;
        }
        s.verified = sum.verified;
        s.downloaded = sum.downloaded;
        s.files_done = sum.files_done;
        s.wasted = sum.wasted;
        s.hash_failures = sum.hash_failures;
        s.total = self.bytes;
        s.files_total = self.files;
    }
}

/// Passes events on, and acts on those that need it.
async fn pump(
    rx: &mut mpsc::UnboundedReceiver<(Side, Event)>,
    dst: Arc<Endpoint>,
    live: Arc<Liveness>,
    tally: Arc<Mutex<Tally>>,
    whole: Arc<Mutex<Option<Whole>>>,
    report: Reporter,
) {
    // The sender's connections, when it is this end and reports them.
    let mut sender_peers = None;
    while let Some((side, mut event)) = rx.recv().await {
        match &mut event {
            Event::Peers { connections, peers } => {
                sender_peers = Some((*connections, std::mem::take(peers)));
                continue;
            }
            Event::Progress(s) if side == Side::Dst => {
                if let Some(w) = whole.lock().unwrap().as_mut() {
                    w.progress(s);
                }
                live.saw(s.downloaded);
                tally.lock().unwrap().downloaded = s.downloaded;
                with_sender_peers(s, sender_peers.as_ref());
            }
            Event::FileDone { size, .. } if side == Side::Dst => {
                let mut t = tally.lock().unwrap();
                t.files += 1;
                t.bytes += *size;
            }
            Event::ConnectFailed { error, .. } => {
                live.state.lock().unwrap().last_error = Some(error.clone());
            }
            Event::Hashing {
                done,
                total,
                cached,
                batch,
            } if side == Side::Src => {
                if let Some(w) = whole.lock().unwrap().as_mut() {
                    (*done, *total, *cached) = w.hashing(*batch, *done, *cached);
                }
            }
            Event::Unreadable { piece, error, batch } if side == Side::Src => {
                let req = Request::GiveUp {
                    batch: *batch,
                    pieces: vec![*piece],
                    reason: format!("the sender could not read it: {error}"),
                };
                let dst = dst.clone();
                tokio::spawn(async move {
                    let _ = dst.call(req).await;
                });
                continue;
            }
            _ => {}
        }
        report(Report::Event { side, event });
    }
}

async fn once(
    link: &mut Link,
    src: &Location,
    dst: &Location,
    opts: &Options,
    report: &Reporter,
    kept: (&mut bool, &mut Option<u64>),
    tally: &Arc<Mutex<Tally>>,
) -> anyhow::Result<Outcome> {
    // A stop the last copy gave up on is made before anything else, so
    // nothing of that copy is still being sent or received.
    tokio::try_join!(link.s.settle(), link.d.settle())?;
    // Left over from the last copy.
    while link.events.try_recv().is_ok() {}
    // A reconnection from here on is ridden through by this copy or
    // followed by another.
    if let Some(r) = link.reconnects.as_mut() {
        r.borrow_and_update();
    }
    let live = Arc::new(Liveness::new());
    let whole = Arc::new(Mutex::new(None));
    let pump = pump(
        &mut link.events,
        link.d.clone(),
        live.clone(),
        tally.clone(),
        whole.clone(),
        report.clone(),
    );
    tokio::pin!(pump);
    let copy = Copy {
        src,
        dst,
        s: &link.s,
        d: &link.d,
        opts,
        report,
        live: &live,
        whole: &whole,
    };
    let mut pumping = true;
    let result = tokio::select! {
        r = copy.run(kept) => r,
        () = &mut pump => {
            pumping = false;
            Err(anyhow::anyhow!("the connections to both ends closed"))
        }
    };
    // A reconnection this copy rode through to the end calls for no other:
    // the host's watcher kept counting changes meanwhile.
    if result.is_ok()
        && let Some(r) = link.reconnects.as_mut()
    {
        r.borrow_and_update();
    }
    // Events still on their way are passed on while the ends stop.
    let stops = async { tokio::join!(link.s.stop(), link.d.stop()) };
    tokio::pin!(stops);
    loop {
        tokio::select! {
            _ = &mut stops => break,
            () = &mut pump, if pumping => pumping = false,
        }
    }
    result
}

/// Where the two sides' trees are.
struct Roots {
    /// The directory holding what is sent.
    src: String,
    /// The directory it goes into.
    dst: String,
    /// For one file: its name below `src`, and below `dst`.
    single: Option<(RelPath, RelPath)>,
    src_stat: StatReply,
    /// What is at the destination root (or file) now.
    dst_stat: Option<StatReply>,
}

impl Roots {
    fn src_name(&self, p: &RelPath) -> RelPath {
        match &self.single {
            Some((s, d)) if p == d => s.clone(),
            _ => p.clone(),
        }
    }

    fn dst_name(&self, p: &RelPath) -> RelPath {
        match &self.single {
            Some((s, d)) if p == s => d.clone(),
            _ => p.clone(),
        }
    }
}

fn entry(path: &RelPath, s: &StatReply) -> Entry {
    Entry {
        path: path.clone(),
        kind: s.kind,
        size: s.size,
        mtime: s.mtime,
        mode: s.mode,
        target: s.target.clone(),
    }
}

fn shown(p: &RelPath) -> String {
    if p.is_root() { ".".into() } else { p.to_string() }
}

fn shown_all(v: Vec<(RelPath, String)>) -> impl Iterator<Item = (String, String)> {
    v.into_iter().map(|(p, e)| (shown(&p), e))
}

struct Copy<'a> {
    src: &'a Location,
    dst: &'a Location,
    s: &'a Endpoint,
    d: &'a Endpoint,
    opts: &'a Options,
    report: &'a Reporter,
    live: &'a Liveness,
    whole: &'a Mutex<Option<Whole>>,
}

impl Copy<'_> {
    fn phase(&self, phase: Phase) {
        (self.report)(Report::Phase { phase });
    }

    async fn stat(e: &Endpoint, path: &str, follow: bool) -> anyhow::Result<Option<StatReply>> {
        e.get(Request::Stat {
            path: path.to_string(),
            follow,
        })
        .await
    }

    /// Works out the roots by rsync's rules: a source directory named with a
    /// trailing slash has its contents copied into the destination, one
    /// without goes inside it; a file goes into a destination directory, or
    /// becomes the destination.
    async fn roots(&self) -> anyhow::Result<Roots> {
        let (sp, dp) = (self.src.path(), self.dst.path());
        let st = Self::stat(self.s, sp, sp.ends_with('/'))
            .await?
            .with_context(|| format!("{}: no such file or directory", self.src))?;
        match st.kind {
            Kind::Dir => {
                let dst_root = match location::base_name(sp) {
                    Some(name) if !sp.ends_with('/') => location::join(location::trim_slashes(dp), name),
                    _ => dp.to_string(),
                };
                let ds = Self::stat(self.d, &dst_root, true).await?;
                if ds.as_ref().is_some_and(|d| d.kind != Kind::Dir) {
                    bail!("{}: exists and is not a directory", self.dst.with_path(dst_root));
                }
                Ok(Roots {
                    src: sp.to_string(),
                    dst: dst_root,
                    single: None,
                    src_stat: st,
                    dst_stat: ds,
                })
            }
            Kind::File | Kind::Symlink => {
                let name = location::base_name(sp).with_context(|| format!("{}: not a file name", self.src))?;
                let at = Self::stat(self.d, dp, true).await?;
                let into = dp.is_empty() || dp.ends_with('/') || at.as_ref().is_some_and(|a| a.kind == Kind::Dir);
                let (dir, dst_name) = if into {
                    (dp.to_string(), name.to_string())
                } else {
                    let n = location::base_name(dp).with_context(|| format!("{}: not a file name", self.dst))?;
                    (location::parent_of(dp), n.to_string())
                };
                let existing = Self::stat(self.d, &location::join(&dir, &dst_name), false).await?;
                Ok(Roots {
                    src: location::parent_of(sp),
                    dst: dir,
                    single: Some((RelPath::new(name)?, RelPath::new(&dst_name)?)),
                    src_stat: st,
                    dst_stat: existing,
                })
            }
            Kind::Other => bail!("{}: not a regular file, directory or symlink", self.src),
        }
    }

    async fn run(&self, (tunnel, piece_length): (&mut bool, &mut Option<u64>)) -> anyhow::Result<Outcome> {
        let (sh, dh): (HelloReply, HelloReply) =
            tokio::try_join!(self.s.get(Request::Hello), self.d.get(Request::Hello))?;
        self.phase(Phase::Scanning);
        let roots = self.roots().await?;

        let mut errors = Vec::new();
        let mut src_listing_failed = false;
        let (mut src_entries, mut dst_entries) = match &roots.single {
            Some((_, name)) => (
                vec![entry(name, &roots.src_stat)],
                roots.dst_stat.iter().map(|d| entry(name, d)).collect(),
            ),
            None => {
                let filter = FilterSpec {
                    exclude: self.opts.exclude.clone(),
                };
                let src_req = Request::Manifest {
                    root: roots.src.clone(),
                    filter: filter.clone(),
                };
                let dst_req = Request::Manifest {
                    root: roots.dst.clone(),
                    filter,
                };
                let (sm, dm) = tokio::try_join!(self.s.get::<ManifestReply>(src_req), async {
                    match roots.dst_stat {
                        Some(_) => self.d.get::<ManifestReply>(dst_req).await,
                        None => Ok(ManifestReply::default()),
                    }
                })?;
                src_listing_failed = !sm.errors.is_empty();
                let src_at = self.src.with_path(roots.src.clone());
                let dst_at = self.dst.with_path(roots.dst.clone());
                errors.extend(sm.errors.iter().map(|e| format!("{src_at}: {e}")));
                errors.extend(dm.errors.iter().map(|e| format!("{dst_at}: {e}")));
                let root = RelPath::root();
                let mut se = vec![entry(&root, &roots.src_stat)];
                se.extend(sm.entries);
                let mut de: Vec<Entry> = roots.dst_stat.iter().map(|d| entry(&root, d)).collect();
                de.extend(dm.entries);
                (se, de)
            }
        };

        if let Some(pick) = &self.opts.pick {
            (src_entries, dst_entries) = self.narrow(pick, &roots, src_entries, dst_entries).await?;
        }

        let mut plan = plan::plan(
            &src_entries,
            &dst_entries,
            PlanOptions {
                delete: self.opts.delete,
                checksum: self.opts.checksum,
            },
        );
        if src_listing_failed && plan.deleted > 0 {
            plan.after.retain(|op| !matches!(op, Op::Remove { .. }));
            plan.deleted = 0;
            (self.report)(Report::Warning {
                message: "not deleting anything: part of the source could not be listed".into(),
            });
        }
        (self.report)(Report::Planned {
            files: plan.send.len() as u64,
            bytes: plan.bytes,
            unchanged: plan.unchanged,
            deleted: plan.deleted,
        });
        let mut outcome = Outcome {
            unchanged: plan.unchanged,
            failed: shown_all(std::mem::take(&mut plan.skipped)).collect(),
            errors,
            dry_run: self.opts.dry_run,
            ..Outcome::default()
        };

        if self.opts.dry_run {
            for e in &plan.send {
                (self.report)(Report::Change {
                    change: Change::Send,
                    path: shown(&e.path),
                    size: e.size,
                });
            }
            for op in plan.before.iter().chain(&plan.after) {
                let (change, path) = match op {
                    Op::Mkdir { path } => (Change::Mkdir, path),
                    Op::Remove { path } => (Change::Delete, path),
                    Op::Symlink { path, .. } => (Change::Symlink, path),
                    Op::Empty { path } => (Change::Empty, path),
                    Op::SetMeta { .. } => continue,
                };
                (self.report)(Report::Change {
                    change,
                    path: shown(path),
                    size: 0,
                });
            }
            outcome.files = plan.send.len() as u64;
            outcome.bytes = plan.bytes;
            outcome.deleted = plan.deleted;
            return Ok(outcome);
        }

        if !plan.before.is_empty() {
            let r: ApplyReply = self
                .d
                .get(Request::Apply {
                    root: roots.dst.clone(),
                    ops: std::mem::take(&mut plan.before),
                })
                .await?;
            outcome.failed.extend(shown_all(r.failed));
        }
        if !plan.send.is_empty() {
            let piece_length =
                *piece_length.get_or_insert_with(|| leech_torrent::create::auto_piece_length(plan.bytes));
            let summary = self
                .transfer(&roots, &plan.send, &sh, &dh, tunnel, piece_length)
                .await?;
            outcome.files = summary.files;
            outcome.bytes = summary.bytes;
            outcome.downloaded = summary.downloaded;
            outcome.failed.extend(shown_all(summary.failed));
        }
        self.phase(Phase::Finishing);
        if !plan.after.is_empty() {
            let r: ApplyReply = self
                .d
                .get(Request::Apply {
                    root: roots.dst.clone(),
                    ops: plan.after,
                })
                .await?;
            outcome.deleted = plan.deleted.saturating_sub(r.failed.len() as u64);
            outcome.failed.extend(shown_all(r.failed));
        }
        Ok(outcome)
    }

    /// Narrows both sides to the files picked. One file is offered by its
    /// source name, and taken whole or not at all.
    async fn narrow(
        &self,
        pick: &Pick,
        roots: &Roots,
        src: Vec<Entry>,
        dst: Vec<Entry>,
    ) -> anyhow::Result<(Vec<Entry>, Vec<Entry>)> {
        let chooser = self.opts.chooser.as_ref();
        if let Some((name, _)) = &roots.single {
            let items = if pick.matches(name) {
                vec![pick::Item {
                    path: name.as_str().to_string(),
                    size: roots.src_stat.size,
                }]
            } else {
                Vec::new()
            };
            pick.choose(items, chooser).await?;
            return Ok((src, dst));
        }
        let chosen = pick.choose(pick::candidates(pick, &src), chooser).await?;
        Ok(pick::narrow(src, dst, &chosen, |p| {
            pick.matches(p) && !pick.unticked(p.as_str())
        }))
    }

    fn remote_ssh(&self) -> Option<Ssh> {
        [self.src, self.dst]
            .into_iter()
            .find_map(|l| l.host())
            .map(|host| Ssh::new(&self.opts.rsh, host, self.opts.remote_leech.clone()))
    }

    /// The address and route to reach the host's listener on `port` by.
    async fn route(&self, ssh: &Ssh, port: u16, tunnel: &mut bool) -> anyhow::Result<(String, RouteSpec)> {
        let through_ssh = || {
            (
                format!("localhost:{port}"),
                RouteSpec::Command {
                    argv: ssh.tunnel_argv(),
                },
            )
        };
        if *tunnel {
            return Ok(through_ssh());
        }
        let host = match &self.opts.connect {
            Some(h) => h.clone(),
            None => ssh.hostname().await,
        };
        let addr = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let spec = match &self.opts.proxy {
            Some(url) => RouteSpec::Proxy { url: url.clone() },
            None => RouteSpec::Direct,
        };
        // A direct route that does not answer within a few seconds is taken
        // to be blocked. SSH cannot be raced against it fairly: `ssh -W`
        // counts as connected as soon as it starts, long before the far end
        // answers. A host that needed SSH is remembered instead, so only the
        // first transfer to it waits.
        let connector = Connector {
            route: crate::net::route(&spec)?,
            tls: None,
            timeout: DIRECT_TIMEOUT,
        };
        let peer: PeerAddr = addr.parse()?;
        let chosen = self.opts.connect.is_some() || self.opts.proxy.is_some();
        if ssh.is_ssh() && !chosen && routes::tunnelled_lately(&ssh.host) {
            *tunnel = true;
            return Ok(through_ssh());
        }
        let result = connector.connect(&peer).await;
        match result {
            Ok(_) => {
                if chosen || !ssh.is_ssh() {
                    return Ok((addr, spec));
                }
                routes::forget(&ssh.host);
                // Each connection tries the direct path first and SSH when
                // that does not get through, so a host that moves behind a
                // NAT, or loses its open port, is still reached.
                Ok((
                    addr,
                    RouteSpec::Fallback {
                        first: Box::new(spec),
                        patience_ms: FALLBACK_PATIENCE.as_millis() as u64,
                        then: Box::new(RouteSpec::Command {
                            argv: ssh.tunnel_argv_to(&format!("127.0.0.1:{port}")),
                        }),
                    },
                ))
            }
            Err(e) if ssh.is_ssh() => {
                (self.report)(Report::Note {
                    message: format!("cannot reach {addr} directly ({e}); carrying the transfer over SSH"),
                });
                if !chosen {
                    routes::remember_tunnel(&ssh.host);
                }
                *tunnel = true;
                Ok(through_ssh())
            }
            Err(e) => bail!("cannot reach {addr}: {e}"),
        }
    }

    /// Sends `send` in batches, building each batch while the one before
    /// it is sent.
    async fn transfer(
        &self,
        roots: &Roots,
        send: &[Entry],
        sh: &HelloReply,
        dh: &HelloReply,
        tunnel: &mut bool,
        piece_length: u64,
    ) -> anyhow::Result<Summary> {
        let (first, max) = batch_sizes();
        let batches = batches(send, first, max);
        let n = batches.len();
        if n > 1 {
            *self.whole.lock().unwrap() = Some(Whole {
                bytes: send.iter().map(|e| e.size).sum(),
                files: send.len() as u64,
                ..Whole::default()
            });
        }
        let build = |i: usize| {
            self.s.get::<BuildReply>(Request::Build {
                root: roots.src.clone(),
                files: send[batches[i].clone()]
                    .iter()
                    .map(|e| roots.src_name(&e.path))
                    .collect(),
                batch: i as u32,
                piece_length: Some(piece_length),
            })
        };
        self.phase(Phase::Hashing);
        let mut ahead = Some(Box::pin(build(0)));
        let mut ready = None;
        let mut total = Summary {
            complete: true,
            ..Summary::default()
        };
        for (i, range) in batches.iter().enumerate() {
            let built = match ready.take() {
                Some(r) => r,
                None => {
                    let Some(b) = ahead.take() else {
                        bail!("batch {i} was never built");
                    };
                    if i > 0 {
                        // The sender has not caught up: show it hashing.
                        self.phase(Phase::Hashing);
                    }
                    b.await
                }
            }?;
            ahead = (i + 1 < n).then(|| Box::pin(build(i + 1)));
            let entries = &send[range.clone()];
            if n > 1 {
                (self.report)(Report::Batch {
                    batch: i as u32,
                    batches: n as u32,
                    files: entries.len() as u64,
                    bytes: entries.iter().map(|e| e.size).sum(),
                });
            }
            let sending = self.send_batch(roots, entries, built, i as u32, sh, dh, &mut *tunnel);
            tokio::pin!(sending);
            let summary = loop {
                tokio::select! {
                    r = &mut sending => break r?,
                    r = async {
                        match ahead.as_mut() {
                            Some(b) => b.await,
                            None => std::future::pending().await,
                        }
                    }, if ahead.is_some() => {
                        ready = Some(r);
                        ahead = None;
                    }
                }
            };
            total.files += summary.files;
            total.bytes += summary.bytes;
            total.downloaded += summary.downloaded;
            total.wasted += summary.wasted;
            total.complete &= summary.complete;
            total.failed.extend(summary.failed);
        }
        Ok(total)
    }

    /// Sends one batch, its torrent built.
    #[allow(clippy::too_many_arguments)]
    async fn send_batch(
        &self,
        roots: &Roots,
        entries: &[Entry],
        built: BuildReply,
        batch: u32,
        sh: &HelloReply,
        dh: &HelloReply,
        tunnel: &mut bool,
    ) -> anyhow::Result<Summary> {
        let skipped: Vec<(RelPath, String)> = built
            .skipped
            .into_iter()
            .map(|(p, e)| (roots.dst_name(&p), e))
            .collect();
        if let Some(w) = self.whole.lock().unwrap().as_mut() {
            for (p, _) in &skipped {
                if let Some(e) = entries.iter().find(|e| e.path == *p) {
                    w.bytes -= e.size;
                    w.files -= 1;
                }
            }
        }
        if built.files.is_empty() {
            return Ok(Summary {
                failed: skipped,
                complete: true,
                ..Summary::default()
            });
        }
        let files: Vec<RecvFile> = built
            .files
            .iter()
            .map(|e| RecvFile {
                path: roots.dst_name(&e.path),
                mtime: Some(e.mtime),
                mode: e.mode,
            })
            .collect();
        let tls = |peer: &HelloReply| self.opts.tls.then(|| peer.fingerprint.clone());
        let connections = self.opts.connections.max(1);
        let receive = |net: Net, tls: Option<String>| Request::Receive {
            batch,
            root: roots.dst.clone(),
            info: built.info.clone(),
            files: files.clone(),
            net,
            tls,
            limit: self.opts.limit,
        };
        let listen = |tunnel: bool| Net::Listen {
            bind: if tunnel {
                format!("127.0.0.1:{}", self.opts.port)
            } else {
                format!("[::]:{}", self.opts.port)
            },
        };
        let port_of = |s: Started| s.port.context("the listening side did not say on which port");

        self.phase(Phase::Checking);
        match (self.remote_ssh(), self.src.is_remote()) {
            (None, _) => {
                let net = Net::Listen {
                    bind: "127.0.0.1:0".into(),
                };
                let port = port_of(self.d.get(receive(net, None)).await?)?;
                self.s
                    .call(Request::Seed {
                        batch,
                        net: Net::Dial {
                            addr: format!("127.0.0.1:{port}"),
                            route: RouteSpec::Direct,
                            connections,
                        },
                        tls: None,
                        limit: self.opts.limit,
                        peers: false,
                    })
                    .await?;
            }
            (Some(ssh), true) => {
                let port = port_of(
                    self.s
                        .get(Request::Seed {
                            batch,
                            net: listen(*tunnel),
                            tls: tls(dh),
                            limit: self.opts.limit,
                            peers: false,
                        })
                        .await?,
                )?;
                let (addr, route) = self.route(&ssh, port, tunnel).await?;
                let net = Net::Dial {
                    addr,
                    route,
                    connections,
                };
                self.d.call(receive(net, tls(sh))).await?;
            }
            (Some(ssh), false) => {
                let port = port_of(self.d.get(receive(listen(*tunnel), tls(sh))).await?)?;
                let (addr, route) = self.route(&ssh, port, tunnel).await?;
                self.s
                    .call(Request::Seed {
                        batch,
                        net: Net::Dial {
                            addr,
                            route,
                            connections,
                        },
                        tls: tls(dh),
                        limit: self.opts.limit,
                        // A push: show this end's connections rather than
                        // the receiver's view of them.
                        peers: true,
                    })
                    .await?;
            }
        }

        self.phase(Phase::Transferring);
        self.live.reset();
        // As in BitTorrent, a transfer that stops moving is waited out, not
        // abandoned: connections are reopened as the two ends can reach each
        // other again, through SSH if the direct path stops working, and a
        // host session carries on through a dropped SSH connection.
        let wait = self.d.get::<Summary>(Request::Wait);
        tokio::pin!(wait);
        // In a pull, nothing waits on the host while the data moves.
        let lost = self.s.lost();
        tokio::pin!(lost);
        let mut summary: Summary = loop {
            tokio::select! {
                r = &mut wait => break r?,
                e = &mut lost => return Err(e),
                (stalled, _) = self.live.stalled(self.opts.stall) => {
                    (self.report)(Report::Warning {
                        message: format!("{stalled}; waiting for the other end to be reachable again"),
                    });
                    self.live.rearm();
                }
            }
        };
        summary.failed.extend(skipped);
        Ok(summary)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::FileProgress;

    #[test]
    #[allow(clippy::single_range_in_vec_init)]
    fn batches_start_small_and_double_to_a_ceiling() {
        let files = |sizes: &[u64]| -> Vec<Entry> {
            sizes
                .iter()
                .enumerate()
                .map(|(i, &size)| Entry {
                    path: RelPath::new(&format!("f{i}")).unwrap(),
                    kind: Kind::File,
                    size,
                    mtime: leech_backend::Timestamp { secs: 0, nanos: 0 },
                    mode: 0o644,
                    target: None,
                })
                .collect()
        };
        // One file, or less than one and a half first batches: one batch.
        assert_eq!(batches(&files(&[1 << 40]), 10, 40), [0..1]);
        assert_eq!(batches(&files(&[4, 4, 4, 2]), 10, 40), [0..4]);
        assert!(batches(&[], 10, 40).is_empty());
        // 10, then 20, then 40 at most; a short tail joins the last.
        let sizes = [10, 5, 15, 20, 20, 40, 40, 10];
        assert_eq!(batches(&files(&sizes), 10, 40), [0..1, 1..3, 3..5, 5..6, 6..8]);
        // A tail of half a batch or more goes on its own.
        assert_eq!(batches(&files(&[10, 20, 20]), 10, 40), [0..1, 1..2, 2..3]);
    }

    #[test]
    fn a_whole_copy_sums_its_batches_however_late_their_events() {
        let mut w = Whole {
            bytes: 300,
            files: 3,
            ..Whole::default()
        };
        let snap = |batch, verified| Snapshot {
            batch,
            verified,
            total: 100,
            downloaded: verified,
            files_done: verified / 100,
            files_total: 1,
            ..Snapshot::default()
        };
        let mut s = snap(0, 100);
        w.progress(&mut s);
        let mut s = snap(1, 50);
        w.progress(&mut s);
        assert_eq!((s.verified, s.total, s.files_done, s.files_total), (150, 300, 1, 3));
        // Batch 0's last word, arriving after batch 1 began, changes nothing.
        let mut s = snap(0, 100);
        w.progress(&mut s);
        assert_eq!((s.verified, s.downloaded), (150, 150));

        assert_eq!(w.hashing(0, 100, 40), (100, 300, 40));
        assert_eq!(w.hashing(1, 30, 0), (130, 300, 40));
    }

    #[test]
    fn a_push_shows_the_senders_connections_and_the_receivers_files() {
        let peer = |addr: &str| PeerProgress {
            addr: addr.into(),
            route: "direct".into(),
            tls: true,
            rate_down: 0,
            rate_up: 1,
            downloaded: 0,
            uploaded: 1,
            choked: true,
            interested: false,
            choking: false,
            peer_interested: true,
            outstanding: 0,
            client: None,
        };
        let receiver = Snapshot {
            verified: 1,
            total: 2,
            connections: 1,
            files_total: 3,
            files_active: 1,
            active: vec![FileProgress {
                path: leech_backend::RelPath::new("a").unwrap(),
                done: 1,
                size: 2,
                rate: 1,
            }],
            peers: vec![peer("127.0.0.1:2")],
            ..Snapshot::default()
        };
        let mut s = receiver.clone();
        with_sender_peers(&mut s, None);
        assert_eq!(s, receiver);

        let sender = (2, vec![peer("127.0.0.1:3"), peer("127.0.0.1:4")]);
        with_sender_peers(&mut s, Some(&sender));
        assert_eq!((s.connections, s.peers.len()), (2, 2));
        assert_eq!(s.peers[0].addr, "127.0.0.1:3");
        assert_eq!((s.files_active, &s.active), (1, &receiver.active));
    }
}
