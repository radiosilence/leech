//! Whole transfers between sessions on the loopback interface.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use leech_engine::tls::{Identity, Pinned};
use leech_engine::{
    Bitfield, Connector, Dht, Event, MemStorage, Order, PeerAddr, PeerStats, Session, SessionConfig, Torrent,
    TorrentSpec, Via, metadata, new_peer_id,
};
use leech_torrent::Info;
use leech_torrent::create::{self, Options, Progress, SourceFile};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

struct Mem(Vec<u8>);

impl create::Source for Mem {
    fn read_at(&self, _file: usize, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let s = offset as usize;
        buf.copy_from_slice(&self.0[s..s + buf.len()]);
        Ok(())
    }
}

/// A single-file torrent of `len` bytes of patterned data, and the data.
fn torrent(len: usize, piece_length: u64, private: bool) -> (Arc<Info>, Vec<u8>) {
    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8 ^ (i / 4093) as u8).collect();
    let files = [SourceFile {
        path: vec!["blob".into()],
        length: len as u64,
        executable: false,
        mtime: None,
        identity: None,
    }];
    let mut opts = Options::new("blob");
    opts.piece_length = Some(piece_length);
    opts.private = private;
    opts.single_file = true;
    let built = create::build(&files, &opts, &Mem(data.clone()), None, &Progress::default()).unwrap();
    (Arc::new(built.info), data)
}

async fn listening(config: SessionConfig) -> Session {
    Session::new(SessionConfig {
        listen: Some("127.0.0.1:0".parse().unwrap()),
        ..config
    })
    .await
    .unwrap()
}

fn seed(session: &Session, info: &Arc<Info>, data: &[u8]) -> Torrent {
    let n = info.num_pieces();
    session.add(TorrentSpec::new(
        info.clone(),
        Arc::new(MemStorage::new(data.to_vec())),
        Bitfield::full(n),
    ))
}

/// Memory storage that takes a while to read, so a transfer lasts long
/// enough for every connection to it to open.
struct Slow(MemStorage);

impl leech_engine::Storage for Slow {
    fn read(&self, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        std::thread::sleep(Duration::from_millis(10));
        self.0.read(offset, buf)
    }

    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.0.write(offset, data)
    }
}

struct Leech {
    torrent: Torrent,
    storage: Arc<MemStorage>,
    events: mpsc::UnboundedReceiver<Event>,
}

fn leech(session: &Session, info: &Arc<Info>, configure: impl FnOnce(&mut TorrentSpec)) -> Leech {
    let storage = Arc::new(MemStorage::new(vec![0; info.total_length() as usize]));
    let (tx, events) = mpsc::unbounded_channel();
    let mut spec = TorrentSpec::new(info.clone(), storage.clone(), Bitfield::new(info.num_pieces()));
    spec.events = Some(tx);
    configure(&mut spec);
    Leech {
        torrent: session.add(spec),
        storage,
        events,
    }
}

fn private_receiver(spec: &mut TorrentSpec) {
    spec.order = Order::Sequential;
    spec.connections_per_peer = 4;
    spec.upload = false;
    spec.accept_incoming = false;
}

async fn complete(t: &Torrent, within: Duration) {
    if tokio::time::timeout(within, t.wait_complete()).await.is_err() {
        panic!("not complete after {within:?}: {:#?}", t.stats());
    }
}

fn drain(events: &mut mpsc::UnboundedReceiver<Event>) -> Vec<Event> {
    std::iter::from_fn(|| events.try_recv().ok()).collect()
}

/// The torrent's connections, once it has any.
async fn peers_of(t: &Torrent) -> Vec<PeerStats> {
    for _ in 0..200 {
        let peers = t.stats().peers;
        if !peers.is_empty() {
            return peers;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no connections");
}

fn addr_of(s: &Session) -> PeerAddr {
    PeerAddr::Ip(s.local_addr().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn private_transfer_uses_several_connections() {
    let (info, data) = torrent(5 * 1024 * 1024 + 123, 64 * 1024, true);
    let seeder = listening(SessionConfig::default()).await;
    let seeding = seeder.add(TorrentSpec::new(
        info.clone(),
        Arc::new(Slow(MemStorage::new(data.clone()))),
        Bitfield::full(info.num_pieces()),
    ));

    let receiver = Session::new(SessionConfig::default()).await.unwrap();
    let mut l = leech(&receiver, &info, private_receiver);
    l.torrent.add_peers([addr_of(&seeder)]);
    let p = &peers_of(&l.torrent).await[0];
    assert_eq!((p.via, p.tls, p.outgoing), (Via::Direct, false, true));
    let p = &peers_of(&seeding).await[0];
    assert_eq!((p.via, p.outgoing), (Via::Incoming, false));
    complete(&l.torrent, Duration::from_secs(30)).await;

    assert!(*l.storage.0.read().unwrap() == data);
    let events = drain(&mut l.events);
    let connected = events
        .iter()
        .filter(|e| matches!(e, Event::PeerConnected { .. }))
        .count();
    assert!(connected >= 2, "only {connected} connections: {events:?}");
    assert!(events.iter().any(|e| matches!(e, Event::Complete)));
    assert_eq!(l.torrent.stats().hash_failures, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn pinned_tls_transfer_and_wrong_pin() {
    let (info, data) = torrent(1024 * 1024, 32 * 1024, true);
    let (seed_id, leech_id) = (Identity::generate().unwrap(), Identity::generate().unwrap());
    let seed_tls = Pinned::new(&seed_id, leech_id.fingerprint()).unwrap();
    let leech_tls = Pinned::new(&leech_id, seed_id.fingerprint()).unwrap();

    let seeder = listening(SessionConfig {
        tls_server: Some(seed_tls.server),
        ..SessionConfig::default()
    })
    .await;
    let seeding = seed(&seeder, &info, &data);

    let receiver = Session::new(SessionConfig {
        connector: Connector {
            tls: Some(leech_tls.client),
            ..Connector::default()
        },
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let l = leech(&receiver, &info, private_receiver);
    l.torrent.add_peers([addr_of(&seeder)]);
    let p = &peers_of(&l.torrent).await[0];
    assert_eq!((p.via, p.tls), (Via::Direct, true));
    let p = &peers_of(&seeding).await[0];
    assert_eq!((p.via, p.tls), (Via::Incoming, true));
    complete(&l.torrent, Duration::from_secs(30)).await;
    assert!(*l.storage.0.read().unwrap() == data);

    // A client pinned to some other certificate never gets in.
    let stranger = Identity::generate().unwrap();
    let wrong = Pinned::new(&stranger, Identity::generate().unwrap().fingerprint()).unwrap();
    let other = Session::new(SessionConfig {
        connector: Connector {
            tls: Some(wrong.client),
            ..Connector::default()
        },
        ..SessionConfig::default()
    })
    .await
    .unwrap();
    let mut bad = leech(&other, &info, private_receiver);
    bad.torrent.add_peers([addr_of(&seeder)]);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let events = drain(&mut bad.events);
    assert!(
        events.iter().any(|e| matches!(e, Event::ConnectFailed { .. })),
        "{events:?}"
    );
    assert!(!events.iter().any(|e| matches!(e, Event::PeerConnected { .. })));
    assert_eq!(bad.torrent.stats().have_pieces, 0);
}

/// Relays connections to `target`, cutting each one once it has carried
/// `cut_after` bytes towards the client: a link that keeps dropping.
async fn flaky_relay(target: SocketAddr, cut_after: usize) -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = l.accept().await else { return };
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(target).await else {
                    return;
                };
                let (mut cr, mut cw) = client.into_split();
                let (mut sr, mut sw) = server.into_split();
                let up = tokio::io::copy(&mut cr, &mut sw);
                let down = async {
                    let mut buf = vec![0u8; 8192];
                    let mut moved = 0;
                    while moved < cut_after {
                        let n = sr.read(&mut buf).await?;
                        if n == 0 {
                            break;
                        }
                        cw.write_all(&buf[..n]).await?;
                        moved += n;
                    }
                    io::Result::Ok(())
                };
                tokio::select! {
                    _ = up => {}
                    _ = down => {}
                }
            });
        }
    });
    addr
}

#[tokio::test(flavor = "multi_thread")]
async fn survives_connections_cut_mid_transfer() {
    let (info, data) = torrent(4 * 1024 * 1024, 64 * 1024, true);
    let seeder = listening(SessionConfig::default()).await;
    seed(&seeder, &info, &data);
    let relay = flaky_relay(seeder.local_addr().unwrap(), 300 * 1024).await;

    let receiver = Session::new(SessionConfig::default()).await.unwrap();
    let mut l = leech(&receiver, &info, private_receiver);
    l.torrent.add_peers([PeerAddr::Ip(relay)]);
    complete(&l.torrent, Duration::from_secs(60)).await;

    assert!(*l.storage.0.read().unwrap() == data);
    let dropped = drain(&mut l.events)
        .iter()
        .filter(|e| matches!(e, Event::PeerDisconnected { .. }))
        .count();
    assert!(dropped >= 4, "the relay should have cut connections, saw {dropped}");
    assert_eq!(l.torrent.stats().hash_failures, 0);
}

/// Two partial seeds, one with the even pieces and one with the odd. The
/// first leecher reaches both; the second reaches only the even seed and the
/// first leecher, so its odd pieces can only come from that leecher.
#[tokio::test(flavor = "multi_thread")]
async fn swarm_passes_pieces_on() {
    let (info, data) = torrent(3 * 1024 * 1024, 32 * 1024, false);
    let n = info.num_pieces();
    let half = |odd: bool| {
        let mut b = Bitfield::new(n);
        for p in (0..n).filter(|p| (p % 2 == 1) == odd) {
            b.set(p);
        }
        b
    };
    let mut seeds = Vec::new();
    for odd in [false, true] {
        let s = listening(SessionConfig::default()).await;
        s.add(TorrentSpec::new(
            info.clone(),
            Arc::new(MemStorage::new(data.clone())),
            half(odd),
        ));
        seeds.push(s);
    }

    let first = listening(SessionConfig::default()).await;
    let a = leech(&first, &info, |_| {});
    a.torrent.add_discovered([addr_of(&seeds[0]), addr_of(&seeds[1])]);
    let second = listening(SessionConfig::default()).await;
    let b = leech(&second, &info, |_| {});
    b.torrent.add_discovered([addr_of(&seeds[0]), addr_of(&first)]);

    for l in [&a, &b] {
        complete(&l.torrent, Duration::from_secs(60)).await;
        assert!(*l.storage.0.read().unwrap() == data);
    }
    assert!(a.torrent.stats().uploaded >= (n / 2) as u64 * 32 * 1024 - 32 * 1024);
}

#[tokio::test(flavor = "multi_thread")]
async fn magnet_metadata_comes_from_a_peer() {
    let (info, data) = torrent(2 * 1024 * 1024, 16 * 1024, false);
    let seeder = listening(SessionConfig::default()).await;
    seed(&seeder, &info, &data);

    let got = metadata::fetch_from(
        &Connector::default(),
        &addr_of(&seeder),
        info.info_hash(),
        new_peer_id(),
        "test",
    )
    .await
    .unwrap();
    assert_eq!(got.raw(), info.raw());

    // Through the many-peer front end, with dead addresses mixed in.
    let (tx, rx) = mpsc::unbounded_channel();
    tx.send("127.0.0.1:1".parse().unwrap()).unwrap();
    tx.send(addr_of(&seeder)).unwrap();
    drop(tx);
    let got = metadata::fetch(
        Connector::default(),
        info.info_hash(),
        new_peer_id(),
        "test".into(),
        rx,
        4,
    )
    .await
    .unwrap();
    assert_eq!(got.info_hash(), info.info_hash());

    // A peer without the torrent gives nothing.
    let (other, _) = torrent(1024, 16 * 1024, false);
    assert!(
        metadata::fetch_from(
            &Connector::default(),
            &addr_of(&seeder),
            other.info_hash(),
            new_peer_id(),
            "test"
        )
        .await
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dht_brings_a_downloader_to_the_seeder() {
    let testnet = tokio::task::spawn_blocking(|| mainline::Testnet::builder(10).build().unwrap())
        .await
        .unwrap();
    let (info, data) = torrent(1024 * 1024, 32 * 1024, false);

    let seeder = listening(SessionConfig {
        dht: true,
        ..SessionConfig::default()
    })
    .await;
    let seeding = seed(&seeder, &info, &data);
    let seed_dht = Dht::start(None, Some(&testnet.bootstrap)).unwrap();
    seed_dht
        .announce(info.info_hash(), seeder.local_addr().unwrap().port())
        .await
        .unwrap();
    let _feeding = seed_dht.feed(seeding, None);

    let receiver = listening(SessionConfig {
        dht: true,
        ..SessionConfig::default()
    })
    .await;
    let l = leech(&receiver, &info, |_| {});
    let leech_dht = Dht::start(None, Some(&testnet.bootstrap)).unwrap();
    let _finding = leech_dht.feed(l.torrent.clone(), Some(receiver.local_addr().unwrap().port()));
    complete(&l.torrent, Duration::from_secs(60)).await;
    assert!(*l.storage.0.read().unwrap() == data);
    drop(testnet);
}

/// A link for [`delay_relay`] to stand in for: a delay each way, which can
/// be changed while connections are open, and, if given, at most `rate`
/// bytes a second each way.
#[derive(Clone)]
struct Link {
    delay_us: Arc<AtomicU64>,
    rate: Option<f64>,
}

impl Link {
    fn new(delay: Duration, rate: Option<f64>) -> Link {
        Link {
            delay_us: Arc::new(AtomicU64::new(delay.as_micros() as u64)),
            rate,
        }
    }

    fn delay(&self) -> Duration {
        Duration::from_micros(self.delay_us.load(Ordering::Relaxed))
    }

    fn set_delay(&self, delay: Duration) {
        self.delay_us.store(delay.as_micros() as u64, Ordering::Relaxed);
    }
}

/// Relays connections to `target` over a [`Link`]. Each chunk read is
/// timestamped and written on once its delay has passed, so the delay adds
/// latency without capping the rate. With a rate, writes are paced to it and
/// the relay holds at most a tenth of a second at that rate plus 1 MiB, so a
/// sender that outruns the link is held back by its socket, as on a real one.
async fn delay_relay(target: SocketAddr, link: Link) -> SocketAddr {
    async fn pipe(mut from: tokio::net::tcp::OwnedReadHalf, mut to: tokio::net::tcp::OwnedWriteHalf, link: Link) {
        let budget = link
            .rate
            .map_or(tokio::sync::Semaphore::MAX_PERMITS, |r| (r / 10.0) as usize + (1 << 20));
        let room = Arc::new(tokio::sync::Semaphore::new(budget));
        let (tx, mut rx) = mpsc::unbounded_channel::<(tokio::time::Instant, Vec<u8>)>();
        let read = {
            let room = room.clone();
            let link = link.clone();
            async move {
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    let n = match from.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    // Closed once the writer has stopped.
                    let Ok(permit) = room.acquire_many(n as u32).await else {
                        return;
                    };
                    permit.forget();
                    if tx
                        .send((tokio::time::Instant::now() + link.delay(), buf[..n].to_vec()))
                        .is_err()
                    {
                        return;
                    }
                }
            }
        };
        let write = async move {
            let mut free = tokio::time::Instant::now();
            while let Some((at, chunk)) = rx.recv().await {
                tokio::time::sleep_until(at).await;
                if let Some(rate) = link.rate {
                    // Timers fire late; a few milliseconds of credit lets the
                    // link catch up rather than lose the time.
                    free = free.max(tokio::time::Instant::now() - Duration::from_millis(5));
                    tokio::time::sleep_until(free).await;
                    free += Duration::from_secs_f64(chunk.len() as f64 / rate);
                }
                if to.write_all(&chunk).await.is_err() {
                    break;
                }
                room.add_permits(chunk.len());
            }
            room.close();
            let _ = to.shutdown().await;
        };
        tokio::join!(read, write);
    }
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((client, _)) = l.accept().await else { return };
            let link = link.clone();
            tokio::spawn(async move {
                let Ok(server) = TcpStream::connect(target).await else {
                    return;
                };
                let _ = (client.set_nodelay(true), server.set_nodelay(true));
                let (cr, cw) = client.into_split();
                let (sr, sw) = server.into_split();
                tokio::join!(pipe(cr, sw, link.clone()), pipe(sr, cw, link));
            });
        }
    });
    addr
}

/// Bytes per second of one plain TCP stream of `len` bytes through a delay
/// relay, sent in answer to a one-byte request: the most a fetch over the
/// relay can do.
async fn relay_ceiling(link: &Link, len: usize) -> f64 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = l.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        s.read_exact(&mut [0u8]).await.unwrap();
        let block = vec![7u8; 256 * 1024];
        let mut sent = 0;
        while sent < len {
            let n = block.len().min(len - sent);
            s.write_all(&block[..n]).await.unwrap();
            sent += n;
        }
    });
    let relay = delay_relay(target, link.clone()).await;
    let mut c = TcpStream::connect(relay).await.unwrap();
    let start = std::time::Instant::now();
    c.write_all(&[1]).await.unwrap();
    let mut buf = vec![0u8; 256 * 1024];
    let mut got = 0;
    while got < len {
        let n = c.read(&mut buf).await.unwrap();
        assert!(n > 0);
        got += n;
    }
    len as f64 / start.elapsed().as_secs_f64()
}

/// A private transfer of `len` bytes over one connection through a delay
/// relay, started: the seeding session, the receiving one and its torrent.
async fn start_relayed(link: &Link, len: usize) -> (Session, Session, Leech, Vec<u8>) {
    let (info, data) = torrent(len, 1024 * 1024, true);
    let seeder = listening(SessionConfig::default()).await;
    seed(&seeder, &info, &data);
    let relay = delay_relay(seeder.local_addr().unwrap(), link.clone()).await;
    let receiver = Session::new(SessionConfig::default()).await.unwrap();
    let l = leech(&receiver, &info, |s| {
        private_receiver(s);
        s.connections_per_peer = 1;
    });
    l.torrent.add_peers([PeerAddr::Ip(relay)]);
    (seeder, receiver, l, data)
}

/// Bytes per second of a private transfer of `len` bytes over one connection
/// through a delay relay.
async fn relayed_transfer(link: &Link, len: usize) -> f64 {
    let start = std::time::Instant::now();
    let (_seeder, _receiver, l, data) = start_relayed(link, len).await;
    if std::env::var_os("LEECH_RAMP").is_some() {
        // Megabytes received by each tenth of a second of the first second.
        let t = l.torrent.clone();
        let mut ramp = Vec::new();
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            ramp.push(format!("{:.0}", t.stats().downloaded as f64 / 1e6));
        }
        println!("ramp (MB at 0.1 s steps): {}", ramp.join(" "));
    }
    complete(&l.torrent, Duration::from_secs(120)).await;
    let rate = len as f64 / start.elapsed().as_secs_f64();
    assert!(*l.storage.0.read().unwrap() == data);
    rate
}

/// A connection grows its request queue within a few round trips of
/// starting, rather than holding a fixed number until it has timed a rate
/// over seconds. Over a link of 80 ms round trip and 40 MB/s, which holds
/// 200 blocks, the queue passes 128 requests within the first 800 ms; the
/// fixed start it replaced held 64 for a whole second.
#[tokio::test(flavor = "multi_thread")]
async fn request_queue_grows_within_round_trips() {
    let link = Link::new(Duration::from_millis(40), Some(40e6));
    let (_seeder, _receiver, l, _) = start_relayed(&link, 32 << 20).await;
    let start = std::time::Instant::now();
    let mut most = 0;
    while start.elapsed() < Duration::from_millis(800) {
        most = l
            .torrent
            .stats()
            .peers
            .iter()
            .map(|p| p.outstanding)
            .max()
            .unwrap_or(0)
            .max(most);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    eprintln!("{most} requests outstanding at most in the first 800 ms");
    assert!(most > 128, "at most {most} requests outstanding in the first 800 ms");
}

/// A path that becomes slower mid-transfer (a direct route falling back to a
/// relay, say) is measured again: the connection's window follows the longer
/// round trip back up to the link's rate rather than staying sized for the
/// shorter one.
#[tokio::test(flavor = "multi_thread")]
async fn follows_a_path_that_becomes_slower() {
    let rate = 10e6;
    let link = Link::new(Duration::from_millis(1), Some(rate));
    let (_seeder, _receiver, l, _) = start_relayed(&link, 128 << 20).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    link.set_delay(Duration::from_millis(60));
    // The old round trip is given up after some seconds without being seen.
    tokio::time::sleep(Duration::from_millis(6500)).await;
    let before = (std::time::Instant::now(), l.torrent.stats().downloaded);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let got = (l.torrent.stats().downloaded - before.1) as f64 / before.0.elapsed().as_secs_f64();
    eprintln!("{:.1} MB/s after the round trip grew", got / 1e6);
    assert!(
        !l.torrent.is_complete(),
        "finished before it could be measured; give it more data"
    );
    assert!(
        got >= 0.75 * rate,
        "{:.1} MB/s over a {:.1} MB/s link after the round trip grew",
        got / 1e6,
        rate / 1e6
    );
}

/// One connection carries most of what a plain stream does over a short
/// link and one with eight times the round trip. A measure of throughput,
/// so it is run by hand in release rather than on shared CI runners:
/// `cargo test --release -p leech-engine --test transfer fills -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn one_connection_fills_a_long_link() {
    let len = 64 << 20;
    for ms in [5, 40] {
        let link = Link::new(Duration::from_millis(ms), Some(40e6));
        let ceiling = relay_ceiling(&link, len).await;
        let got = relayed_transfer(&link, len).await;
        eprintln!(
            "{ms} ms each way: relay {:.1} MB/s, leech {:.1} MB/s",
            ceiling / 1e6,
            got / 1e6
        );
        assert!(
            got >= 0.75 * ceiling,
            "{ms} ms each way: {:.1} MB/s against a ceiling of {:.1} MB/s",
            got / 1e6,
            ceiling / 1e6
        );
    }
}

/// Measures one connection against the relay's ceiling at the one-way delays
/// in `LEECH_DELAYS_MS` (default 8), over a link of `LEECH_LINK_MBPS`
/// megabytes a second (default unlimited), moving `LEECH_BYTES`. Run in
/// release with
/// `cargo test --release -p leech-engine --test transfer measure -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn measure_one_connection_through_delay() {
    let env = |k: &str| std::env::var(k).ok();
    let len: usize = env("LEECH_BYTES").and_then(|v| v.parse().ok()).unwrap_or(256 << 20);
    let rate = env("LEECH_LINK_MBPS")
        .and_then(|v| v.parse::<f64>().ok())
        .map(|r| r * 1e6);
    let delays = env("LEECH_DELAYS_MS").unwrap_or_else(|| "8".into());
    for ms in delays.split(',').map(|d| d.trim().parse::<u64>().unwrap()) {
        let link = Link::new(Duration::from_millis(ms), rate);
        let ceiling = relay_ceiling(&link, len).await;
        let leech = relayed_transfer(&link, len).await;
        println!(
            "delay {ms} ms each way: relay {:.0} MB/s, leech {:.0} MB/s ({:.0}%)",
            ceiling / 1e6,
            leech / 1e6,
            100.0 * leech / ceiling
        );
    }
}
