//! A session: one listener, one peer id and the torrents sharing them.

use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use muzamana_torrent::InfoHash;
use rand::RngCore;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::torrent::{Torrent, TorrentShared, TorrentSpec};
use crate::transport::{Connector, Link, PeerAddr, PeerStream, Via};
use crate::wire::Handshake;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct SessionConfig {
    /// Address to accept peers on; `None` to only connect out.
    pub listen: Option<SocketAddr>,
    pub connector: Connector,
    /// Wrap accepted connections in this TLS configuration.
    pub tls_server: Option<Arc<rustls::ServerConfig>>,
    /// Advertise DHT support in handshakes.
    pub dht: bool,
    pub client: String,
}

impl Default for SessionConfig {
    fn default() -> Self {
        SessionConfig {
            listen: None,
            connector: Connector::default(),
            tls_server: None,
            dht: false,
            client: format!("mza {}", env!("CARGO_PKG_VERSION")),
        }
    }
}

pub(crate) struct SessionInner {
    pub peer_id: [u8; 20],
    pub connector: Connector,
    pub tls_server: Option<Arc<rustls::ServerConfig>>,
    pub dht: bool,
    pub client: String,
    pub local_addr: Option<SocketAddr>,
    pub torrents: Mutex<HashMap<InfoHash, Arc<TorrentShared>>>,
    pub cancel: CancellationToken,
}

#[derive(Clone)]
pub struct Session(Arc<SessionInner>);

/// A peer id in Azureus style: client code `LE`, version, random tail.
pub fn new_peer_id() -> [u8; 20] {
    let mut id = [0u8; 20];
    let v: Vec<u16> = env!("CARGO_PKG_VERSION")
        .split('.')
        .map(|p| p.parse().unwrap_or(0))
        .collect();
    let prefix = format!(
        "-LE{}{}{}{}-",
        v.first().copied().unwrap_or(0) % 10,
        v.get(1).copied().unwrap_or(0) % 10,
        v.get(2).copied().unwrap_or(0) % 10,
        0
    );
    id[..8].copy_from_slice(prefix.as_bytes());
    rand::rng().fill_bytes(&mut id[8..]);
    id
}

impl Session {
    pub async fn new(config: SessionConfig) -> io::Result<Session> {
        let listener = match config.listen {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let inner = Arc::new(SessionInner {
            peer_id: new_peer_id(),
            connector: config.connector,
            tls_server: config.tls_server,
            dht: config.dht,
            client: config.client,
            local_addr: listener.as_ref().map(|l| l.local_addr()).transpose()?,
            torrents: Mutex::new(HashMap::new()),
            cancel: CancellationToken::new(),
        });
        if let Some(l) = listener {
            tokio::spawn(accept_loop(inner.clone(), l));
        }
        Ok(Session(inner))
    }

    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.0.local_addr
    }

    pub fn peer_id(&self) -> [u8; 20] {
        self.0.peer_id
    }

    pub fn add(&self, spec: TorrentSpec) -> Torrent {
        let t = Torrent::start(self.0.clone(), spec);
        self.0.torrents.lock().unwrap().insert(t.info_hash(), t.0.clone());
        t
    }

    pub fn get(&self, hash: &InfoHash) -> Option<Torrent> {
        self.0.torrents.lock().unwrap().get(hash).cloned().map(Torrent)
    }

    /// Stops accepting, stops every torrent and closes every connection.
    pub fn shutdown(&self) {
        self.0.cancel.cancel();
        self.0.torrents.lock().unwrap().clear();
    }
}

impl Drop for SessionInner {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

async fn accept_loop(s: Arc<SessionInner>, listener: TcpListener) {
    loop {
        let accepted = tokio::select! {
            _ = s.cancel.cancelled() => return,
            a = listener.accept() => a,
        };
        let (tcp, remote) = match accepted {
            Ok(a) => a,
            Err(e) => {
                tracing::debug!("accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = tcp.set_nodelay(true);
        let s = s.clone();
        tokio::spawn(async move {
            if let Err(e) = incoming(&s, tcp, remote).await {
                tracing::debug!(%remote, "incoming connection dropped: {e}");
            }
        });
    }
}

async fn incoming(s: &Arc<SessionInner>, tcp: tokio::net::TcpStream, remote: SocketAddr) -> io::Result<()> {
    let (mut stream, theirs) = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        let mut stream: PeerStream = match &s.tls_server {
            Some(cfg) => Box::new(tokio_rustls::TlsAcceptor::from(cfg.clone()).accept(tcp).await?),
            None => Box::new(tcp),
        };
        let theirs = Handshake::read(&mut stream).await?;
        io::Result::Ok((stream, theirs))
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "handshake timed out"))??;

    if theirs.peer_id == s.peer_id {
        return Err(io::Error::other("connected to ourselves"));
    }
    let torrent = s.torrents.lock().unwrap().get(&theirs.info_hash).cloned();
    let Some(t) = torrent.filter(|t| t.accept_incoming) else {
        return Err(io::Error::other(format!("no torrent {}", theirs.info_hash)));
    };
    Handshake::new(t.hash, s.peer_id, s.dht).write(&mut stream).await?;
    let link = Link {
        via: Via::Incoming,
        tls: s.tls_server.is_some(),
    };
    crate::peer::run(t, stream, theirs, PeerAddr::Ip(remote), link).await.0
}

/// Connects to `addr` and exchanges handshakes for `t`.
pub(crate) async fn dial(t: &Arc<TorrentShared>, addr: &PeerAddr) -> io::Result<(PeerStream, Handshake, Link)> {
    let s = &t.session;
    let (mut stream, link) = s.connector.connect_link(addr).await?;
    let theirs = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
        Handshake::new(t.hash, s.peer_id, s.dht).write(&mut stream).await?;
        Handshake::read(&mut stream).await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "handshake timed out"))??;
    if theirs.info_hash != t.hash {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "peer answered for another torrent",
        ));
    }
    if theirs.peer_id == s.peer_id {
        return Err(io::Error::other("connected to ourselves"));
    }
    Ok((stream, theirs, link))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_ids_carry_the_client_prefix() {
        let id = new_peer_id();
        assert_eq!(&id[..3], b"-LE");
        assert_eq!(id[7], b'-');
        assert_ne!(new_peer_id(), id);
    }
}
