//! The mainline DHT (BEP 5), for finding the peers of public torrents.
//!
//! Private transfers never touch it: their one peer is given over SSH.

use std::io;
use std::net::{SocketAddr, SocketAddrV4};
use std::time::Duration;

use futures_util::{Stream, StreamExt};
use mainline::Id;
use mainline::async_dht::AsyncDht;
use muzamana_torrent::InfoHash;
use tokio::task::JoinHandle;

use crate::torrent::Torrent;
use crate::transport::PeerAddr;

/// A handle on a DHT node. Cloning it shares the node.
#[derive(Clone)]
pub struct Dht(AsyncDht);

/// How often a running torrent asks the DHT for more peers and announces
/// itself again. Announcements expire after about half an hour.
const REFRESH: Duration = Duration::from_secs(10 * 60);
/// Sooner, while the torrent has few peers to talk to.
const REFRESH_HUNGRY: Duration = Duration::from_secs(60);
const HUNGRY_BELOW: usize = 5;

impl Dht {
    /// Joins the DHT on UDP `port` (an ephemeral one when `None`),
    /// bootstrapping from `bootstrap`, or from the usual public routers when
    /// that is `None`.
    pub fn start(port: Option<u16>, bootstrap: Option<&[String]>) -> io::Result<Dht> {
        let mut b = mainline::Dht::builder();
        if let Some(p) = port {
            b.port(p);
        }
        if let Some(nodes) = bootstrap {
            b.bootstrap(nodes);
        }
        Ok(Dht(b.build()?.as_async()))
    }

    /// The UDP address the node is bound to.
    pub async fn local_addr(&self) -> SocketAddrV4 {
        self.0.info().await.local_addr()
    }

    /// Whether the node has found other nodes to talk to.
    pub async fn bootstrapped(&self) -> bool {
        self.0.bootstrapped().await
    }

    /// Peers announced for `hash`, a batch per node that answers. The stream
    /// ends when the lookup has asked every node it is going to.
    pub fn peers(&self, hash: InfoHash) -> impl Stream<Item = Vec<SocketAddrV4>> + Send + Unpin + 'static {
        self.0.get_peers(Id::from(hash.0))
    }

    /// Tells the nodes closest to `hash` that this host serves it on TCP
    /// `port`.
    pub async fn announce(&self, hash: InfoHash, port: u16) -> io::Result<()> {
        self.0
            .announce_peer(Id::from(hash.0), Some(port))
            .await
            .map(|_| ())
            .map_err(|e| io::Error::other(format!("DHT announce failed: {e}")))
    }

    /// Keeps `torrent` supplied with peers from the DHT, and announces it on
    /// TCP `announce_port` when given, until the torrent stops.
    pub fn feed(&self, torrent: Torrent, announce_port: Option<u16>) -> JoinHandle<()> {
        let dht = self.clone();
        tokio::spawn(async move {
            let hash = torrent.info_hash();
            let cancel = torrent.0.cancel.clone();
            loop {
                let lookup = async {
                    let mut found = dht.peers(hash);
                    while let Some(batch) = found.next().await {
                        torrent.add_discovered(batch.into_iter().map(|a| PeerAddr::Ip(SocketAddr::V4(a))));
                    }
                    if let Some(port) = announce_port
                        && let Err(e) = dht.announce(hash, port).await
                    {
                        tracing::debug!(%hash, "{e}");
                    }
                };
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = lookup => {}
                }
                let wait = if torrent.stats().peers.len() < HUNGRY_BELOW && !torrent.is_complete() {
                    REFRESH_HUNGRY
                } else {
                    REFRESH
                };
                tokio::select! {
                    _ = cancel.cancelled() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        })
    }
}
