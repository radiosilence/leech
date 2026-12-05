//! Whole transfers between sessions on the loopback interface.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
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
    complete(&l.torrent, Duration::from_secs(30)).await;
    assert!(*l.storage.0.read().unwrap() == data);
    let p = &peers_of(&l.torrent).await[0];
    assert_eq!((p.via, p.tls), (Via::Direct, true));
    let p = &peers_of(&seeding).await[0];
    assert_eq!((p.via, p.tls), (Via::Incoming, true));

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
