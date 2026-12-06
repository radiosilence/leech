//! BEP 10 extension handshakes and BEP 9 metadata exchange.

use bytes::Bytes;
use muzamana_torrent::bencode::{self, Value};

/// The id we ask peers to use when sending us `ut_metadata` messages.
pub const UT_METADATA: u8 = 1;
/// Metadata travels in pieces of this size.
pub const METADATA_PIECE: usize = 16 * 1024;
/// Largest info dictionary accepted from a peer.
pub const MAX_METADATA: u64 = 32 << 20;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtHandshake {
    /// The peer's id for `ut_metadata`, if it speaks it.
    pub ut_metadata: Option<u8>,
    pub metadata_size: Option<u64>,
    pub client: Option<String>,
    /// How many requests the peer will queue.
    pub reqq: Option<u32>,
    pub listen_port: Option<u16>,
}

impl ExtHandshake {
    pub fn parse(payload: &[u8]) -> Option<ExtHandshake> {
        let v = bencode::decode(payload).ok()?;
        let m = v.get("m");
        Some(ExtHandshake {
            ut_metadata: m
                .and_then(|m| m.get("ut_metadata"))
                .and_then(Value::as_int)
                .and_then(|i| u8::try_from(i).ok())
                .filter(|&i| i != 0),
            metadata_size: v
                .get("metadata_size")
                .and_then(Value::as_int)
                .and_then(|i| u64::try_from(i).ok()),
            client: v.get("v").and_then(Value::as_str).map(str::to_string),
            reqq: v
                .get("reqq")
                .and_then(Value::as_int)
                .and_then(|i| u32::try_from(i).ok()),
            listen_port: v.get("p").and_then(Value::as_int).and_then(|i| u16::try_from(i).ok()),
        })
    }

    pub fn encode(&self) -> Bytes {
        let mut m = Vec::new();
        if let Some(id) = self.ut_metadata {
            m.push(("ut_metadata", Value::Int(id as i64)));
        }
        let mut pairs = vec![("m", Value::dict(m))];
        if let Some(s) = self.metadata_size {
            pairs.push(("metadata_size", Value::Int(s as i64)));
        }
        if let Some(c) = &self.client {
            pairs.push(("v", Value::bytes(c.as_bytes())));
        }
        if let Some(r) = self.reqq {
            pairs.push(("reqq", Value::Int(r as i64)));
        }
        if let Some(p) = self.listen_port {
            pairs.push(("p", Value::Int(p as i64)));
        }
        Value::dict(pairs).encode().into()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataMsg {
    Request(u32),
    Data { piece: u32, total: u64, data: Bytes },
    Reject(u32),
}

impl MetadataMsg {
    pub fn parse(payload: &Bytes) -> Option<MetadataMsg> {
        let (v, used) = bencode::decode_prefix(payload).ok()?;
        let piece = v
            .get("piece")
            .and_then(Value::as_int)
            .and_then(|i| u32::try_from(i).ok())?;
        match v.get("msg_type").and_then(Value::as_int)? {
            0 => Some(MetadataMsg::Request(piece)),
            1 => Some(MetadataMsg::Data {
                piece,
                total: v
                    .get("total_size")
                    .and_then(Value::as_int)
                    .and_then(|i| u64::try_from(i).ok())?,
                data: payload.slice(used..),
            }),
            2 => Some(MetadataMsg::Reject(piece)),
            _ => None,
        }
    }

    pub fn encode(&self) -> Bytes {
        match self {
            MetadataMsg::Request(p) => Value::dict([("msg_type", Value::Int(0)), ("piece", Value::Int(*p as i64))])
                .encode()
                .into(),
            MetadataMsg::Reject(p) => Value::dict([("msg_type", Value::Int(2)), ("piece", Value::Int(*p as i64))])
                .encode()
                .into(),
            MetadataMsg::Data { piece, total, data } => {
                let mut out = Value::dict([
                    ("msg_type", Value::Int(1)),
                    ("piece", Value::Int(*piece as i64)),
                    ("total_size", Value::Int(*total as i64)),
                ])
                .encode();
                out.extend_from_slice(data);
                out.into()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_round_trips() {
        let h = ExtHandshake {
            ut_metadata: Some(3),
            metadata_size: Some(1234),
            client: Some("mza".into()),
            reqq: Some(500),
            listen_port: Some(6881),
        };
        assert_eq!(ExtHandshake::parse(&h.encode()).unwrap(), h);
        assert_eq!(ExtHandshake::parse(b"de").unwrap(), ExtHandshake::default());
    }

    #[test]
    fn metadata_messages_round_trip() {
        for m in [
            MetadataMsg::Request(2),
            MetadataMsg::Reject(5),
            MetadataMsg::Data {
                piece: 1,
                total: 40000,
                data: Bytes::from_static(b"raw info bytes"),
            },
        ] {
            assert_eq!(MetadataMsg::parse(&m.encode()).unwrap(), m);
        }
    }
}
