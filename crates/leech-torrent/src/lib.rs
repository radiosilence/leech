//! BitTorrent metainfo for leech: bencode, info dictionaries, parallel piece
//! hashing and magnet links.

pub mod bencode;
pub mod create;
pub mod info;
pub mod magnet;

pub use info::{Attr, FileEntry, Info, InfoHash, Span, hex, is_safe_component};
pub use magnet::Magnet;
