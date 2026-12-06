//! Fetching a torrent's info dictionary from its peers (BEP 9), which is how
//! a magnet link becomes a torrent.

use std::collections::HashSet;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use muzamana_torrent::{Info, InfoHash};
use sha1::{Digest, Sha1};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::codec::Framed;

use crate::ext::{ExtHandshake, MAX_METADATA, METADATA_PIECE, MetadataMsg, UT_METADATA};
use crate::transport::{Connector, PeerAddr};
use crate::wire::{Codec, Handshake, Message};

/// How long one peer gets to hand over the whole dictionary.
const PER_PEER: Duration = Duration::from_secs(30);

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn unsupported(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, msg)
}

/// Fetches the info dictionary for `hash` from the peer at `addr` and checks
/// it against the hash.
pub async fn fetch_from(
    connector: &Connector,
    addr: &PeerAddr,
    hash: InfoHash,
    peer_id: [u8; 20],
    client: &str,
) -> io::Result<Info> {
    tokio::time::timeout(PER_PEER, fetch_inner(connector, addr, hash, peer_id, client))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("{addr} did not send the metadata in time"),
            )
        })?
}

async fn fetch_inner(
    connector: &Connector,
    addr: &PeerAddr,
    hash: InfoHash,
    peer_id: [u8; 20],
    client: &str,
) -> io::Result<Info> {
    let mut stream = connector.connect(addr).await?;
    Handshake::new(hash, peer_id, false).write(&mut stream).await?;
    let theirs = Handshake::read(&mut stream).await?;
    if theirs.info_hash != hash {
        return Err(invalid("peer answered for another torrent"));
    }
    if !theirs.supports_extensions() {
        return Err(unsupported("peer does not speak the extension protocol"));
    }
    let mut framed = Framed::new(stream, Codec);
    let ours = ExtHandshake {
        ut_metadata: Some(UT_METADATA),
        client: Some(client.to_string()),
        ..ExtHandshake::default()
    };
    framed
        .send(Message::Extended {
            id: 0,
            payload: ours.encode(),
        })
        .await?;

    let mut pieces: Vec<Option<Bytes>> = Vec::new();
    let mut size = 0usize;
    let mut missing = usize::MAX;
    while missing > 0 {
        let Some(msg) = framed.next().await else {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "peer closed the connection before sending the metadata",
            ));
        };
        match msg? {
            Message::Extended { id: 0, payload } if pieces.is_empty() => {
                let hs = ExtHandshake::parse(&payload).ok_or_else(|| invalid("bad extension handshake"))?;
                let (Some(their_id), Some(len)) = (hs.ut_metadata, hs.metadata_size) else {
                    return Err(unsupported("peer does not serve metadata"));
                };
                if len == 0 || len > MAX_METADATA {
                    return Err(invalid(format!("peer offered {len} bytes of metadata")));
                }
                size = len as usize;
                let n = size.div_ceil(METADATA_PIECE);
                pieces = vec![None; n];
                missing = n;
                for p in 0..n as u32 {
                    framed
                        .feed(Message::Extended {
                            id: their_id,
                            payload: MetadataMsg::Request(p).encode(),
                        })
                        .await?;
                }
                framed.flush().await?;
            }
            Message::Extended {
                id: UT_METADATA,
                payload,
            } => match MetadataMsg::parse(&payload) {
                Some(MetadataMsg::Data { piece, total, data }) => {
                    let p = piece as usize;
                    let expect = METADATA_PIECE.min(size.saturating_sub(p * METADATA_PIECE));
                    if total as usize != size || p >= pieces.len() || data.len() != expect {
                        return Err(invalid("metadata piece does not fit the size offered"));
                    }
                    if pieces[p].replace(data).is_none() {
                        missing -= 1;
                    }
                }
                Some(MetadataMsg::Reject(_)) => return Err(unsupported("peer refused to send the metadata")),
                _ => {}
            },
            _ => {}
        }
    }
    let mut raw = Vec::with_capacity(size);
    for p in pieces.into_iter().flatten() {
        raw.extend_from_slice(&p);
    }
    if InfoHash(Sha1::digest(&raw).into()) != hash {
        return Err(invalid("metadata does not match the info hash"));
    }
    Info::from_bytes(&raw).map_err(|e| invalid(e.to_string()))
}

/// Fetches the info dictionary for `hash` from the peers `addrs` yields,
/// asking up to `parallel` at once, until one delivers it. Fails once
/// `addrs` is closed and every peer it gave has failed.
pub async fn fetch(
    connector: Connector,
    hash: InfoHash,
    peer_id: [u8; 20],
    client: String,
    mut addrs: mpsc::UnboundedReceiver<PeerAddr>,
    parallel: usize,
) -> io::Result<Info> {
    let parallel = parallel.max(1);
    let mut tried = HashSet::new();
    let mut running = JoinSet::new();
    let mut open = true;
    let mut last_error = None;
    loop {
        if running.is_empty() && !open {
            return Err(last_error
                .unwrap_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no peers found for this torrent")));
        }
        tokio::select! {
            a = addrs.recv(), if open && running.len() < parallel => match a {
                Some(a) => {
                    if tried.insert(a.clone()) {
                        let (connector, client) = (connector.clone(), client.clone());
                        running.spawn(async move { fetch_from(&connector, &a, hash, peer_id, &client).await });
                    }
                }
                None => open = false,
            },
            Some(r) = running.join_next(), if !running.is_empty() => match r {
                Ok(Ok(info)) => return Ok(info),
                Ok(Err(e)) => {
                    tracing::debug!(%hash, "metadata fetch failed: {e}");
                    last_error = Some(e);
                }
                Err(e) => last_error = Some(io::Error::other(e)),
            },
        }
    }
}
