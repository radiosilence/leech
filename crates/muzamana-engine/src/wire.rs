//! The peer wire protocol: BEP 3 messages, the BEP 6 fast extension and the
//! BEP 10 extension envelope.

use std::io;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use muzamana_torrent::InfoHash;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::codec::{Decoder, Encoder};

pub const PROTOCOL: &[u8; 19] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;

/// Standard block size. Peers may refuse requests for more.
pub const BLOCK: u32 = 16 * 1024;

/// Largest frame accepted. A piece message carries one block, and a bitfield
/// for a million pieces is 128 KiB, so this leaves room for both.
const MAX_FRAME: usize = 2 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: InfoHash,
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: InfoHash, peer_id: [u8; 20], dht: bool) -> Handshake {
        let mut reserved = [0u8; 8];
        reserved[5] |= 0x10; // BEP 10 extension protocol
        reserved[7] |= 0x04; // BEP 6 fast extension
        if dht {
            reserved[7] |= 0x01;
        }
        Handshake {
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub fn supports_extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    pub fn supports_fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut b = [0u8; HANDSHAKE_LEN];
        b[0] = 19;
        b[1..20].copy_from_slice(PROTOCOL);
        b[20..28].copy_from_slice(&self.reserved);
        b[28..48].copy_from_slice(&self.info_hash.0);
        b[48..68].copy_from_slice(&self.peer_id);
        b
    }

    pub fn decode(b: &[u8; HANDSHAKE_LEN]) -> io::Result<Handshake> {
        if b[0] != 19 || &b[1..20] != PROTOCOL {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "not a BitTorrent handshake"));
        }
        Ok(Handshake {
            reserved: b[20..28].try_into().unwrap(),
            info_hash: InfoHash(b[28..48].try_into().unwrap()),
            peer_id: b[48..68].try_into().unwrap(),
        })
    }

    pub async fn read<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<Handshake> {
        let mut b = [0u8; HANDSHAKE_LEN];
        r.read_exact(&mut b).await?;
        Handshake::decode(&b)
    }

    pub async fn write<W: AsyncWrite + Unpin>(&self, w: &mut W) -> io::Result<()> {
        w.write_all(&self.encode()).await?;
        w.flush().await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlockRef {
    pub piece: u32,
    pub offset: u32,
    pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Bytes),
    Request(BlockRef),
    Piece { piece: u32, offset: u32, data: Bytes },
    Cancel(BlockRef),
    Port(u16),
    Suggest(u32),
    HaveAll,
    HaveNone,
    Reject(BlockRef),
    AllowedFast(u32),
    Extended { id: u8, payload: Bytes },
    Unknown { id: u8, payload: Bytes },
}

pub struct Codec;

fn block(buf: &mut BytesMut) -> BlockRef {
    BlockRef {
        piece: buf.get_u32(),
        offset: buf.get_u32(),
        len: buf.get_u32(),
    }
}

impl Decoder for Codec {
    type Item = Message;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> io::Result<Option<Message>> {
        if src.len() < 4 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(src[..4].try_into().unwrap()) as usize;
        if len > MAX_FRAME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("peer sent a {len} byte message"),
            ));
        }
        if src.len() < 4 + len {
            src.reserve(4 + len - src.len());
            return Ok(None);
        }
        src.advance(4);
        if len == 0 {
            return Ok(Some(Message::KeepAlive));
        }
        let mut body = src.split_to(len);
        let id = body.get_u8();
        let need = |n: usize, body: &BytesMut| {
            if body.len() == n {
                Ok(())
            } else {
                Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("message {id} has {} bytes, expected {n}", body.len()),
                ))
            }
        };
        let msg = match id {
            0 => need(0, &body).map(|_| Message::Choke)?,
            1 => need(0, &body).map(|_| Message::Unchoke)?,
            2 => need(0, &body).map(|_| Message::Interested)?,
            3 => need(0, &body).map(|_| Message::NotInterested)?,
            4 => {
                need(4, &body)?;
                Message::Have(body.get_u32())
            }
            5 => Message::Bitfield(body.freeze()),
            6 => {
                need(12, &body)?;
                Message::Request(block(&mut body))
            }
            7 => {
                if body.len() < 8 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "short piece message"));
                }
                let piece = body.get_u32();
                let offset = body.get_u32();
                Message::Piece {
                    piece,
                    offset,
                    data: body.freeze(),
                }
            }
            8 => {
                need(12, &body)?;
                Message::Cancel(block(&mut body))
            }
            9 => {
                need(2, &body)?;
                Message::Port(body.get_u16())
            }
            0x0d => {
                need(4, &body)?;
                Message::Suggest(body.get_u32())
            }
            0x0e => need(0, &body).map(|_| Message::HaveAll)?,
            0x0f => need(0, &body).map(|_| Message::HaveNone)?,
            0x10 => {
                need(12, &body)?;
                Message::Reject(block(&mut body))
            }
            0x11 => {
                need(4, &body)?;
                Message::AllowedFast(body.get_u32())
            }
            20 => {
                if body.is_empty() {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "empty extended message"));
                }
                let ext = body.get_u8();
                Message::Extended {
                    id: ext,
                    payload: body.freeze(),
                }
            }
            _ => Message::Unknown {
                id,
                payload: body.freeze(),
            },
        };
        Ok(Some(msg))
    }
}

impl Encoder<Message> for Codec {
    type Error = io::Error;

    fn encode(&mut self, msg: Message, dst: &mut BytesMut) -> io::Result<()> {
        let simple = |dst: &mut BytesMut, id: u8| {
            dst.put_u32(1);
            dst.put_u8(id);
        };
        let with_u32 = |dst: &mut BytesMut, id: u8, v: u32| {
            dst.put_u32(5);
            dst.put_u8(id);
            dst.put_u32(v);
        };
        let with_block = |dst: &mut BytesMut, id: u8, b: BlockRef| {
            dst.put_u32(13);
            dst.put_u8(id);
            dst.put_u32(b.piece);
            dst.put_u32(b.offset);
            dst.put_u32(b.len);
        };
        match msg {
            Message::KeepAlive => dst.put_u32(0),
            Message::Choke => simple(dst, 0),
            Message::Unchoke => simple(dst, 1),
            Message::Interested => simple(dst, 2),
            Message::NotInterested => simple(dst, 3),
            Message::Have(p) => with_u32(dst, 4, p),
            Message::Bitfield(b) => {
                dst.put_u32(1 + b.len() as u32);
                dst.put_u8(5);
                dst.extend_from_slice(&b);
            }
            Message::Request(b) => with_block(dst, 6, b),
            Message::Piece { piece, offset, data } => {
                dst.reserve(13 + data.len());
                dst.put_u32(9 + data.len() as u32);
                dst.put_u8(7);
                dst.put_u32(piece);
                dst.put_u32(offset);
                dst.extend_from_slice(&data);
            }
            Message::Cancel(b) => with_block(dst, 8, b),
            Message::Port(p) => {
                dst.put_u32(3);
                dst.put_u8(9);
                dst.put_u16(p);
            }
            Message::Suggest(p) => with_u32(dst, 0x0d, p),
            Message::HaveAll => simple(dst, 0x0e),
            Message::HaveNone => simple(dst, 0x0f),
            Message::Reject(b) => with_block(dst, 0x10, b),
            Message::AllowedFast(p) => with_u32(dst, 0x11, p),
            Message::Extended { id, payload } => {
                dst.put_u32(2 + payload.len() as u32);
                dst.put_u8(20);
                dst.put_u8(id);
                dst.extend_from_slice(&payload);
            }
            Message::Unknown { id, payload } => {
                dst.put_u32(1 + payload.len() as u32);
                dst.put_u8(id);
                dst.extend_from_slice(&payload);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_round_trip() {
        let b = BlockRef {
            piece: 7,
            offset: BLOCK,
            len: BLOCK,
        };
        let msgs = vec![
            Message::KeepAlive,
            Message::Choke,
            Message::Unchoke,
            Message::Interested,
            Message::NotInterested,
            Message::Have(42),
            Message::Bitfield(Bytes::from_static(&[0xf0])),
            Message::Request(b),
            Message::Piece {
                piece: 1,
                offset: 2,
                data: Bytes::from_static(b"data"),
            },
            Message::Cancel(b),
            Message::Port(6881),
            Message::HaveAll,
            Message::HaveNone,
            Message::Reject(b),
            Message::AllowedFast(3),
            Message::Extended {
                id: 0,
                payload: Bytes::from_static(b"de"),
            },
        ];
        let mut buf = BytesMut::new();
        for m in &msgs {
            Codec.encode(m.clone(), &mut buf).unwrap();
        }
        // Feed one byte at a time to exercise partial frames.
        let mut src = BytesMut::new();
        let mut out = Vec::new();
        for byte in buf {
            src.put_u8(byte);
            while let Some(m) = Codec.decode(&mut src).unwrap() {
                out.push(m);
            }
        }
        assert_eq!(out, msgs);
    }

    #[test]
    fn rejects_oversized_and_malformed_frames() {
        let mut src = BytesMut::from(&(MAX_FRAME as u32 + 1).to_be_bytes()[..]);
        assert!(Codec.decode(&mut src).is_err());
        let mut src = BytesMut::from(&[0, 0, 0, 2, 4, 0][..]);
        assert!(Codec.decode(&mut src).is_err());
    }

    #[test]
    fn handshake_round_trips() {
        let h = Handshake::new(InfoHash([9; 20]), [7; 20], true);
        let d = Handshake::decode(&h.encode()).unwrap();
        assert_eq!(d, h);
        assert!(d.supports_extensions() && d.supports_fast());
    }
}
