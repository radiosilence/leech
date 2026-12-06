//! Public torrents. `leech share` hashes a file or directory into an
//! ordinary torrent, prints its magnet link and seeds it; `leech get` fetches
//! a magnet link, an info hash or a .torrent file. Peers come from the DHT,
//! the magnet link and the command line.

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use futures_util::StreamExt;
use leech_backend::{Kind, Local, RelPath, Timestamp, walk_filtered};
use leech_engine::{
    Bitfield, Connector, Dht, Event as TorrentEvent, FileStorage, PeerAddr, Route, Session, SessionConfig, Torrent,
    TorrentSpec, metadata,
};
use leech_torrent::create::{Options, Progress};
use leech_torrent::{Info, InfoHash, Magnet, bencode, is_safe_component};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::filter::Filter;
use crate::pick::{Chooser, Item, Pick};
use crate::proto::{Event, FilterSpec, RecvFile, Snapshot};
use crate::recv::{self, Swarm};
use crate::send;
use crate::sync::{Outcome, Phase, Report, Reporter, Side};

/// Peers asked for the info dictionary at once.
const METADATA_PARALLEL: usize = 16;
/// How often the DHT is asked again while no peer has sent the metadata.
const LOOKUP_AGAIN: Duration = Duration::from_secs(30);

/// Stopped before the torrent was complete.
#[derive(Debug, thiserror::Error)]
#[error("interrupted")]
pub struct Interrupted;

pub struct Swarming {
    /// Accept peers on this port (0: any).
    pub port: u16,
    pub dht: bool,
    /// Bytes a second to hold the data, sent and received, to.
    pub limit: Option<u64>,
}

pub struct ShareOptions {
    pub path: String,
    pub exclude: Vec<String>,
    /// Addresses others reach this machine at, for the magnet link.
    pub addrs: Vec<String>,
    pub torrent_file: Option<PathBuf>,
    pub swarm: Swarming,
}

pub struct GetOptions {
    pub source: String,
    pub dest: String,
    pub peers: Vec<String>,
    pub proxy: Option<String>,
    pub seed: bool,
    /// Fetch only the matching files the user chooses.
    pub pick: Option<Arc<Pick>>,
    pub swarm: Swarming,
}

fn client() -> String {
    format!("leech {}", env!("CARGO_PKG_VERSION"))
}

/// Joins the DHT on UDP `port` if it is free, any port otherwise. A DHT
/// that cannot start is a warning: peers can still be given by address.
fn start_dht(port: u16, report: &Reporter) -> Option<Dht> {
    match Dht::start(Some(port), None).or_else(|_| Dht::start(None, None)) {
        Ok(d) => Some(d),
        Err(e) => {
            report(Report::Warning {
                message: format!("the DHT could not start: {e}"),
            });
            None
        }
    }
}

/// A listening session on `port`, all addresses.
async fn listen(port: u16, dht: bool, connector: Connector) -> anyhow::Result<Session> {
    crate::net::listen(SessionConfig {
        listen: Some(SocketAddr::from(([0u16; 8], port))),
        connector,
        dht,
        client: client(),
        ..SessionConfig::default()
    })
    .await
}

/// `addr` (a host or address, with or without a port) as a magnet link's
/// peer, `port` filling in a missing port.
fn peer_address(addr: &str, port: u16) -> anyhow::Result<String> {
    let bare = addr.strip_prefix('[').and_then(|a| a.strip_suffix(']')).unwrap_or(addr);
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port).to_string());
    }
    if addr.contains(':') {
        return Ok(addr.parse::<PeerAddr>()?.to_string());
    }
    anyhow::ensure!(!addr.is_empty(), "an empty address");
    Ok(PeerAddr::Host(addr.to_string(), port).to_string())
}

/// A .torrent file holding `info`.
fn torrent_file(info: &Info) -> Vec<u8> {
    let by = client();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let mut out = format!("d10:created by{}:{by}13:creation datei{now}e4:info", by.len()).into_bytes();
    out.extend_from_slice(info.raw());
    out.push(b'e');
    out
}

fn snapshot(torrent: &Torrent, files: u64) -> Snapshot {
    let s = torrent.stats();
    let total = torrent.info().payload_length();
    Snapshot {
        verified: s.verified_bytes,
        total,
        downloaded: s.downloaded,
        uploaded: s.uploaded,
        rate: s.peers.iter().map(|p| p.rate_down).sum(),
        upload_rate: s.peers.iter().map(|p| p.rate_up).sum(),
        connections: s.peers.len() as u32,
        files_done: files,
        files_total: files,
        wasted: s.wasted,
        hash_failures: s.hash_failures,
        reconnects: 0,
        peers: crate::proto::PeerProgress::list(&s.peers),
        ..Snapshot::default()
    }
}

/// Serves the pieces `have` of a torrent until `stop`, returning the bytes
/// sent.
#[allow(clippy::too_many_arguments)]
async fn seed(
    session: &Session,
    limit: Option<u64>,
    info: Arc<Info>,
    have: Bitfield,
    storage: Arc<FileStorage>,
    dht: Option<&Dht>,
    files: u64,
    report: &Reporter,
    stop: &CancellationToken,
) -> u64 {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let missing: Vec<u32> = (0..info.num_pieces()).filter(|&p| !have.get(p)).collect();
    let mut spec = TorrentSpec::new(info, storage, have);
    // Pieces it lacks (those of a pick shared with files left out) are not
    // fetched while seeding.
    spec.unwanted = missing;
    spec.events = Some(tx);
    spec.limit = limit.map(|r| Arc::new(leech_engine::RateLimit::new(r)));
    let torrent = session.add(spec);
    let port = session.local_addr().map(|a| a.port());
    if let Some(d) = dht {
        d.feed(torrent.clone(), port);
    }
    report(Report::Phase { phase: Phase::Seeding });
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut warned = false;
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            _ = tick.tick() => report(Report::Event { side: Side::Src, event: Event::Progress(snapshot(&torrent, files)) }),
            Some(e) = rx.recv() => {
                if let TorrentEvent::StorageError { error, .. } = e
                    && !std::mem::replace(&mut warned, true)
                {
                    report(Report::Warning {
                        message: format!("a shared file changed or went away, so some pieces cannot be served: {error}"),
                    });
                }
            }
        }
    }
    let uploaded = torrent.stats().uploaded;
    torrent.stop();
    uploaded
}

/// Hashes `opts.path` into a public torrent and seeds it until `stop`.
pub async fn share(opts: &ShareOptions, report: &Reporter, stop: CancellationToken) -> anyhow::Result<Outcome> {
    let start = Instant::now();
    report(Report::Phase { phase: Phase::Scanning });
    let path = crate::worker::expand(&opts.path);
    let meta = Local::stat_path(&path, true)?.with_context(|| format!("{}: no such file or directory", opts.path))?;
    let full = path.canonicalize().with_context(|| opts.path.clone())?;
    let name = full
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| is_safe_component(n))
        .with_context(|| format!("{}: has no name a torrent can carry", opts.path))?
        .to_string();
    let (root, files, single) = match meta.kind {
        Kind::File => {
            let parent = full.parent().map_or_else(|| PathBuf::from("/"), Path::to_path_buf);
            (parent, vec![RelPath::new(&name)?], true)
        }
        Kind::Dir => (full.clone(), list(&full, &opts.exclude, report)?, false),
        _ => bail!("{}: not a file or directory", opts.path),
    };
    anyhow::ensure!(!files.is_empty(), "{}: nothing to share", opts.path);

    report(Report::Phase { phase: Phase::Hashing });
    let mut topts = Options::new(name.clone());
    topts.single_file = single;
    let backend = Arc::new(Local::new(root));
    let events = report.clone();
    let (prepared, built) = send::build_reporting(backend, files, topts, Arc::new(Progress::default()), move |e| {
        events(Report::Event {
            side: Side::Src,
            event: e,
        })
    })
    .await?;
    for (path, why) in &built.skipped {
        report(Report::Warning {
            message: format!("left out {path}: {why}"),
        });
    }
    let prepared = prepared.context("none of the files could be read")?;
    let info = prepared.info.clone();

    let session = listen(opts.swarm.port, opts.swarm.dht, Connector::default()).await?;
    let port = session.local_addr().map_or(opts.swarm.port, |a| a.port());
    let dht = opts.swarm.dht.then(|| start_dht(port, report)).flatten();
    let mut magnet = Magnet::new(info.info_hash());
    magnet.name = Some(info.name.clone());
    magnet.length = Some(info.payload_length());
    for a in &opts.addrs {
        magnet
            .peers
            .push(peer_address(a, port).with_context(|| format!("bad address {a:?}"))?);
    }
    if dht.is_none() && magnet.peers.is_empty() {
        report(Report::Warning {
            message: "without the DHT or --addr, the magnet link finds no peers by itself".into(),
        });
    }
    if let Some(f) = &opts.torrent_file {
        std::fs::write(f, torrent_file(&info)).with_context(|| format!("writing {}", f.display()))?;
    }
    let count = built.files.len() as u64;
    report(Report::Shared {
        magnet: magnet.to_string(),
        info_hash: info.info_hash().hex(),
        name: info.name.clone(),
        bytes: info.payload_length(),
        files: count,
    });
    report(Report::Note {
        message: format!("sharing on port {port}; stop with ctrl-c"),
    });
    let uploaded = seed(
        &session,
        opts.swarm.limit,
        info.clone(),
        Bitfield::full(info.num_pieces()),
        prepared.storage,
        dht.as_ref(),
        count,
        report,
        &stop,
    )
    .await;
    session.shutdown();
    Ok(Outcome {
        files: count,
        bytes: info.payload_length(),
        uploaded,
        attempts: 1,
        seconds: start.elapsed().as_secs_f64(),
        ..Outcome::default()
    })
}

/// The regular files below `dir`, leaving out `exclude`d paths, part files
/// and symlinks.
fn list(dir: &Path, exclude: &[String], report: &Reporter) -> anyhow::Result<Vec<RelPath>> {
    let filter = Filter::new(&FilterSpec {
        exclude: exclude.to_vec(),
    })?;
    let backend = Local::new(dir);
    let threads = std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(4, 16);
    let walk = walk_filtered(&backend, &RelPath::root(), threads, &|p, m| !filter.excludes(p, m.kind));
    for (p, e) in &walk.errors {
        report(Report::Warning {
            message: format!("left out {}: {e}", if p.is_root() { "." } else { p.as_str() }),
        });
    }
    let links = walk.entries.iter().filter(|(_, m)| m.kind == Kind::Symlink).count();
    if links > 0 {
        report(Report::Note {
            message: format!("left out {links} symlinks: a torrent cannot hold them"),
        });
    }
    Ok(walk
        .entries
        .into_iter()
        .filter(|(_, m)| m.kind == Kind::File)
        .map(|(p, _)| p)
        .collect())
}

/// What `leech get` was given to fetch.
struct Wanted {
    hash: InfoHash,
    info: Option<Arc<Info>>,
    peers: Vec<PeerAddr>,
}

fn wanted(source: &str, report: &Reporter) -> anyhow::Result<Wanted> {
    if source.starts_with("magnet:") {
        let m: Magnet = source.parse()?;
        let mut peers = Vec::new();
        for p in &m.peers {
            match p.parse() {
                Ok(a) => peers.push(a),
                Err(e) => report(Report::Warning {
                    message: format!("ignoring the magnet link's peer {p}: {e}"),
                }),
            }
        }
        return Ok(Wanted {
            hash: m.info_hash,
            info: None,
            peers,
        });
    }
    let path = crate::worker::expand(source);
    if path.is_file() {
        let bytes = std::fs::read(&path).with_context(|| source.to_string())?;
        let span = bencode::dict_value_span(&bytes, b"info")
            .ok()
            .flatten()
            .with_context(|| format!("{source}: not a .torrent file"))?;
        let info = Info::from_bytes(&bytes[span]).with_context(|| source.to_string())?;
        return Ok(Wanted {
            hash: info.info_hash(),
            info: Some(Arc::new(info)),
            peers: Vec::new(),
        });
    }
    let hash =
        InfoHash::parse(source).ok_or_else(|| anyhow!("not a magnet link, info hash or .torrent file: {source}"))?;
    Ok(Wanted {
        hash,
        info: None,
        peers: Vec::new(),
    })
}

/// The permission bits a new file gets: read and write (and execute, for an
/// executable) less the umask.
fn new_file_mode(executable: bool, umask: u32) -> u32 {
    (if executable { 0o777 } else { 0o666 }) & !umask
}

#[cfg(unix)]
fn umask() -> u32 {
    // SAFETY: umask cannot fail; the old mask is put straight back.
    unsafe {
        let old = libc::umask(0o022);
        libc::umask(old);
        old as u32
    }
}

#[cfg(not(unix))]
fn umask() -> u32 {
    0o022
}

/// Where each received file of `info` goes below the destination directory.
fn destinations(info: &Info) -> anyhow::Result<Vec<RecvFile>> {
    info.validate_paths()?;
    // Such a name is where a picked fetch of another torrent keeps its record.
    anyhow::ensure!(
        !crate::edges::is_kept_name(&info.name),
        "the torrent's name {:?} is reserved",
        info.name
    );
    let mask = umask();
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for f in recv::received_files(info) {
        let path = RelPath::from_components(&info.file_dest(f))?;
        // Two entries with one path, or one named like another's part file,
        // would write over each other.
        anyhow::ensure!(
            seen.insert(path.clone()) && seen.insert(recv::part_path(&path)),
            "the torrent names {path} twice"
        );
        let entry = &info.files[f];
        out.push(RecvFile {
            path,
            mtime: entry.mtime.map(|secs| Timestamp { secs, nanos: 0 }),
            mode: new_file_mode(entry.attr.executable, mask),
        });
    }
    Ok(out)
}

/// `files` (one for each of the torrent's received files) narrowed to those
/// picked, matched by their paths below the torrent's top directory.
async fn picked(
    info: &Info,
    files: Vec<RecvFile>,
    pick: &Pick,
    chooser: Option<&Chooser>,
) -> anyhow::Result<Vec<Option<RecvFile>>> {
    let inner = |f: &RecvFile| -> RelPath {
        match f.path.as_str().split_once('/') {
            Some((_, below)) if info.multi_file => RelPath::new(below).unwrap_or_else(|_| f.path.clone()),
            _ => f.path.clone(),
        }
    };
    let items: Vec<Item> = recv::received_files(info)
        .zip(&files)
        .filter(|(_, rf)| pick.matches(&inner(rf)))
        .map(|(f, rf)| Item {
            path: inner(rf).as_str().to_string(),
            size: info.files[f].length,
        })
        .collect();
    let chosen = pick.choose(items, chooser).await?;
    Ok(files
        .into_iter()
        .map(|rf| chosen.contains(inner(&rf).as_str()).then_some(rf))
        .collect())
}

/// Keeps `tx` supplied with peers of `hash` from the DHT, asking again every
/// so often, and remembers them in `found`.
fn look_up(
    dht: Dht,
    hash: InfoHash,
    tx: mpsc::UnboundedSender<PeerAddr>,
    found: Arc<Mutex<Vec<PeerAddr>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let mut batches = dht.peers(hash);
            while let Some(batch) = batches.next().await {
                for a in batch {
                    let a = PeerAddr::Ip(SocketAddr::V4(a));
                    let mut f = found.lock().unwrap();
                    if !f.contains(&a) {
                        f.push(a.clone());
                        if tx.send(a).is_err() {
                            return;
                        }
                    }
                }
            }
            tokio::time::sleep(LOOKUP_AGAIN).await;
        }
    })
}

/// Fetches a public torrent into `opts.dest`, then seeds it until `stop` if
/// `opts.seed`.
pub async fn get(
    opts: &GetOptions,
    report: &Reporter,
    chooser: Option<Chooser>,
    stop: CancellationToken,
) -> anyhow::Result<Outcome> {
    let start = Instant::now();
    let wanted = wanted(&opts.source, report)?;
    let mut peers = wanted.peers.clone();
    for p in &opts.peers {
        peers.push(p.parse().with_context(|| format!("bad peer {p:?}"))?);
    }
    let private = wanted.info.as_ref().is_some_and(|i| i.private);
    let use_dht = opts.swarm.dht && !private;
    if !use_dht && peers.is_empty() {
        if private {
            bail!("this torrent is private: name its peers with --peer");
        }
        bail!("no peers to ask: name one with --peer, or leave the DHT on");
    }
    let route = match &opts.proxy {
        Some(url) => Route::Proxy(leech_engine::Proxy::parse(url)?),
        None => Route::Direct,
    };
    let connector = Connector {
        route,
        ..Connector::default()
    };
    // Peers cannot reach in through a proxy, so nothing listens behind one.
    let listening = opts.proxy.is_none();
    let session = if listening {
        listen(opts.swarm.port, use_dht, connector.clone()).await?
    } else {
        Session::new(SessionConfig {
            connector: connector.clone(),
            dht: use_dht,
            client: client(),
            ..SessionConfig::default()
        })
        .await?
    };
    let port = session.local_addr().map(|a| a.port());
    let dht = use_dht.then(|| start_dht(port.unwrap_or(0), report)).flatten();
    if dht.is_some() && opts.proxy.is_some() {
        report(Report::Warning {
            message: "the DHT does not go through the proxy; --no-dht keeps everything on it".into(),
        });
    }

    let found = Arc::new(Mutex::new(Vec::new()));
    let info = match wanted.info {
        Some(i) => i,
        None => {
            report(Report::Phase { phase: Phase::Metadata });
            let (tx, rx) = mpsc::unbounded_channel();
            for p in &peers {
                let _ = tx.send(p.clone());
            }
            let lookup = dht.clone().map(|d| look_up(d, wanted.hash, tx.clone(), found.clone()));
            drop(tx);
            let fetched = tokio::select! {
                r = metadata::fetch(connector.clone(), wanted.hash, session.peer_id(), client(), rx, METADATA_PARALLEL) => r,
                _ = stop.cancelled() => {
                    session.shutdown();
                    return Err(Interrupted.into());
                }
            };
            if let Some(l) = lookup {
                l.abort();
            }
            Arc::new(fetched.context("no peer sent the torrent's metadata")?)
        }
    };
    let files = destinations(&info)?;
    let files = match &opts.pick {
        Some(pick) => tokio::select! {
            r = picked(&info, files, pick, chooser.as_ref()) => r.inspect_err(|_| session.shutdown())?,
            _ = stop.cancelled() => {
                session.shutdown();
                return Err(Interrupted.into());
            }
        },
        None => files.into_iter().map(Some).collect(),
    };
    let count = files.iter().flatten().count() as u64;
    let links = info.files.iter().filter(|f| f.attr.symlink && !f.attr.pad).count();
    if links > 0 {
        report(Report::Note {
            message: format!("leaving out the torrent's {links} symlinks"),
        });
    }
    let bytes: u64 = recv::received_files(&info)
        .zip(&files)
        .filter(|(_, f)| f.is_some())
        .map(|(f, _)| info.files[f].length)
        .sum();
    report(Report::Note {
        message: format!(
            "{}: {} {}, {}",
            info.name,
            count,
            if count == 1 { "file" } else { "files" },
            crate::units::bytes(bytes)
        ),
    });

    report(Report::Phase { phase: Phase::Checking });
    let (events, mut events_rx) = mpsc::unbounded_channel();
    let pump = {
        let report = report.clone();
        tokio::spawn(async move {
            while let Some(event) = events_rx.recv().await {
                report(Report::Event { side: Side::Dst, event });
            }
        })
    };
    let dests: Vec<Option<RelPath>> = files.iter().map(|f| f.as_ref().map(|f| f.path.clone())).collect();
    let swarm = Swarm {
        session: session.clone(),
        peers,
        connections_per_peer: 1,
        accept_incoming: listening,
        public: true,
        limit: opts.swarm.limit,
    };
    let (receiving, _) = recv::receive_from(&opts.dest, info.clone(), files, swarm, events).await?;
    let torrent = receiving.torrent().clone();
    torrent.add_discovered(found.lock().unwrap().clone());
    if let Some(d) = &dht {
        d.feed(torrent.clone(), port);
    }
    report(Report::Phase {
        phase: Phase::Downloading,
    });
    let summary = tokio::select! {
        r = receiving.wait() => r,
        _ = stop.cancelled() => {
            receiving.stop();
            return Err(Interrupted.into());
        }
    };
    let mut uploaded = torrent.stats().uploaded;
    let summary = summary.map_err(|e| anyhow!(e))?;
    // The last events, FileDone among them, before the outcome is printed.
    receiving.torrent().stop();
    let _ = tokio::time::timeout(Duration::from_millis(200), pump).await;

    if opts.seed && summary.complete {
        let backend = Arc::new(Local::new(crate::worker::expand(&opts.dest)));
        let mut paths = vec![None; info.files.len()];
        for (f, dest) in recv::received_files(&info).zip(dests) {
            paths[f] = dest;
        }
        // Only pieces wholly in files fetched can be served.
        let mut have = Bitfield::new(info.num_pieces());
        for p in 0..info.num_pieces() {
            if recv::files_of(&info, p).all(|f| paths[f].is_some()) {
                have.set(p);
            }
        }
        let storage = Arc::new(FileStorage::new(info.clone(), backend, paths, false));
        uploaded += seed(
            &session,
            opts.swarm.limit,
            info.clone(),
            have,
            storage,
            dht.as_ref(),
            count,
            report,
            &stop,
        )
        .await;
    } else if opts.seed {
        report(Report::Warning {
            message: "not seeding: the torrent is incomplete".into(),
        });
    }
    session.shutdown();
    Ok(Outcome {
        files: summary.files,
        bytes: summary.bytes,
        downloaded: summary.downloaded,
        failed: summary
            .failed
            .into_iter()
            .map(|(p, why)| (p.to_string(), why))
            .collect(),
        attempts: 1,
        seconds: start.elapsed().as_secs_f64(),
        uploaded,
        ..Outcome::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_addresses_get_the_port_they_lack() {
        assert_eq!(peer_address("192.0.2.1", 6881).unwrap(), "192.0.2.1:6881");
        assert_eq!(peer_address("2001:db8::1", 6881).unwrap(), "[2001:db8::1]:6881");
        assert_eq!(peer_address("[2001:db8::1]", 6881).unwrap(), "[2001:db8::1]:6881");
        assert_eq!(peer_address("[2001:db8::1]:7000", 6881).unwrap(), "[2001:db8::1]:7000");
        assert_eq!(peer_address("box.example", 6881).unwrap(), "box.example:6881");
        assert_eq!(peer_address("box.example:7000", 6881).unwrap(), "box.example:7000");
        assert!(peer_address("box:port", 6881).is_err());
    }

    #[test]
    fn modes_follow_the_umask() {
        assert_eq!(new_file_mode(false, 0o022), 0o644);
        assert_eq!(new_file_mode(true, 0o022), 0o755);
        assert_eq!(new_file_mode(true, 0o077), 0o700);
    }

    #[test]
    fn torrent_files_hold_the_info_dictionary() {
        let info = leech_torrent::create::build(
            &[leech_torrent::create::SourceFile {
                path: vec!["a".into()],
                length: 3,
                executable: false,
                mtime: None,
                identity: None,
            }],
            &Options::new("a"),
            &Bytes(b"abc"),
            None,
            &Progress::default(),
        )
        .unwrap()
        .info;
        let file = torrent_file(&info);
        let span = bencode::dict_value_span(&file, b"info").unwrap().unwrap();
        assert_eq!(&file[span], info.raw());
        assert!(bencode::decode(&file).is_ok());
    }

    struct Bytes(&'static [u8]);

    impl leech_torrent::create::Source for Bytes {
        fn read_at(&self, _: usize, offset: u64, buf: &mut [u8]) -> std::io::Result<()> {
            buf.copy_from_slice(&self.0[offset as usize..offset as usize + buf.len()]);
            Ok(())
        }
    }
}
