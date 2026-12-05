//! The BitTorrent engine behind leech.
//!
//! A [`Session`] owns a listener and a peer id; [`Torrent`]s added to it
//! connect to peers, exchange pieces and verify them against the info
//! dictionary. Transfers between two leech instances use private torrents
//! with several connections to the one peer; public sharing uses the same
//! machinery with rarest-first picking and the DHT.

mod bitfield;
pub mod dht;
pub mod ext;
mod limit;
pub mod metadata;
mod peer;
pub mod picker;
mod session;
pub mod storage;
pub mod tls;
mod torrent;
pub mod transport;
mod window;
pub mod wire;

pub use bitfield::Bitfield;
pub use dht::Dht;
pub use limit::RateLimit;
pub use picker::{ConnId, Order};
pub use session::{Session, SessionConfig, new_peer_id};
pub use storage::{FileStorage, MemStorage, Storage, hash_piece};
pub use torrent::{Event, PeerStats, Stats, Torrent, TorrentSpec};
pub use transport::{Connector, Link, PeerAddr, Proxy, Route, Via};
