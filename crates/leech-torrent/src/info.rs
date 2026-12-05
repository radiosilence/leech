//! The info dictionary: what a torrent contains and how its bytes map onto
//! pieces and files.

use std::fmt;
use std::ops::Range;
use std::str::FromStr;
use std::sync::Arc;

use sha1::{Digest, Sha1};

use crate::bencode::{self, Value};

/// Largest piece accepted from a torrent we did not make. Pieces are read
/// whole for hashing, so this bounds memory per piece in flight.
pub const MAX_PIECE_LENGTH: u64 = 64 << 20;

/// Upper bound on files in one torrent, to keep a hostile info dictionary
/// from allocating without limit.
const MAX_FILES: usize = 10_000_000;

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InfoHash(pub [u8; 20]);

impl InfoHash {
    pub fn of(info_bytes: &[u8]) -> InfoHash {
        InfoHash(Sha1::digest(info_bytes).into())
    }

    pub fn hex(&self) -> String {
        hex(&self.0)
    }

    /// Parses 40 hex digits or 32 base32 characters, the two forms magnet
    /// links use.
    pub fn parse(s: &str) -> Option<InfoHash> {
        let mut out = [0u8; 20];
        match s.len() {
            40 => {
                for (i, chunk) in s.as_bytes().chunks(2).enumerate() {
                    out[i] = (hex_val(chunk[0])? << 4) | hex_val(chunk[1])?;
                }
                Some(InfoHash(out))
            }
            32 => {
                let mut acc: u64 = 0;
                let mut bits = 0;
                let mut i = 0;
                for c in s.bytes() {
                    let v = match c.to_ascii_uppercase() {
                        c @ b'A'..=b'Z' => c - b'A',
                        c @ b'2'..=b'7' => c - b'2' + 26,
                        _ => return None,
                    };
                    acc = (acc << 5) | v as u64;
                    bits += 5;
                    if bits >= 8 {
                        bits -= 8;
                        out[i] = (acc >> bits) as u8;
                        i += 1;
                    }
                }
                Some(InfoHash(out))
            }
            _ => None,
        }
    }
}

impl fmt::Display for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex())
    }
}

impl fmt::Debug for InfoHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InfoHash({})", self.hex())
    }
}

impl FromStr for InfoHash {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self, Error> {
        InfoHash::parse(s).ok_or_else(|| Error::Invalid(format!("not an info hash: {s}")))
    }
}

pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 15) as usize] as char);
    }
    s
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Bencode(#[from] bencode::Error),
    #[error("invalid torrent: {0}")]
    Invalid(String),
}

fn invalid(msg: impl Into<String>) -> Error {
    Error::Invalid(msg.into())
}

/// BEP 47 file attributes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Attr {
    pub pad: bool,
    pub executable: bool,
    pub hidden: bool,
    pub symlink: bool,
}

impl Attr {
    fn parse(s: &[u8]) -> Attr {
        Attr {
            pad: s.contains(&b'p'),
            executable: s.contains(&b'x'),
            hidden: s.contains(&b'h'),
            symlink: s.contains(&b'l'),
        }
    }

    fn encode(&self) -> Option<Vec<u8>> {
        let mut s = Vec::new();
        if self.executable {
            s.push(b'x');
        }
        if self.hidden {
            s.push(b'h');
        }
        if self.pad {
            s.push(b'p');
        }
        if self.symlink {
            s.push(b'l');
        }
        (!s.is_empty()).then_some(s)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Path components below the torrent's root directory. Empty for a
    /// single-file torrent, whose one file is the root.
    pub path: Vec<String>,
    pub length: u64,
    /// Where this file's bytes start in the torrent's concatenated data.
    pub offset: u64,
    pub attr: Attr,
    pub symlink_target: Option<Vec<String>>,
    /// Modification time in seconds, as libtorrent writes it.
    pub mtime: Option<i64>,
}

impl FileEntry {
    pub fn range(&self) -> Range<u64> {
        self.offset..self.offset + self.length
    }

    /// `path` joined with `/`.
    pub fn path_str(&self) -> String {
        self.path.join("/")
    }
}

/// A slice of one file covered by a range of torrent bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub file: usize,
    pub file_offset: u64,
    pub len: u64,
    /// Offset of this span within the range that was asked for.
    pub buf_offset: u64,
}

#[derive(Debug, Clone)]
pub struct Info {
    pub name: String,
    pub piece_length: u64,
    pub pieces: Arc<[[u8; 20]]>,
    pub files: Arc<[FileEntry]>,
    pub multi_file: bool,
    pub private: bool,
    total_length: u64,
    raw: Arc<[u8]>,
    hash: InfoHash,
}

impl PartialEq for Info {
    fn eq(&self, other: &Info) -> bool {
        self.hash == other.hash
    }
}

impl Info {
    /// Parses and validates a bencoded info dictionary.
    pub fn from_bytes(raw: &[u8]) -> Result<Info, Error> {
        let v = bencode::decode(raw)?;
        let d = v.as_dict().ok_or_else(|| invalid("info is not a dictionary"))?;
        let get = |k: &str| d.get(k.as_bytes());

        let name = get("name.utf-8")
            .or_else(|| get("name"))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("missing name"))?
            .to_string();

        let piece_length = get("piece length")
            .and_then(Value::as_int)
            .filter(|&n| n > 0 && n as u64 <= MAX_PIECE_LENGTH)
            .ok_or_else(|| invalid("missing or unusable piece length"))? as u64;

        let piece_bytes = get("pieces")
            .and_then(Value::as_bytes)
            .ok_or_else(|| invalid("missing pieces"))?;
        if piece_bytes.len() % 20 != 0 {
            return Err(invalid("pieces is not a multiple of 20 bytes"));
        }
        let pieces: Arc<[[u8; 20]]> = piece_bytes
            .chunks_exact(20)
            .map(|c| c.try_into().expect("chunks_exact(20)"))
            .collect();

        let private = get("private").and_then(Value::as_int) == Some(1);

        let mut files = Vec::new();
        let multi_file;
        if let Some(list) = get("files") {
            multi_file = true;
            let list = list.as_list().ok_or_else(|| invalid("files is not a list"))?;
            if list.len() > MAX_FILES {
                return Err(invalid("too many files"));
            }
            let mut offset = 0u64;
            for f in list {
                let entry = parse_file(f, offset)?;
                offset = offset
                    .checked_add(entry.length)
                    .ok_or_else(|| invalid("total length overflows"))?;
                files.push(entry);
            }
        } else {
            multi_file = false;
            let length = get("length")
                .and_then(Value::as_int)
                .filter(|&n| n >= 0)
                .ok_or_else(|| invalid("missing length"))? as u64;
            let attr = get("attr")
                .and_then(Value::as_bytes)
                .map(Attr::parse)
                .unwrap_or_default();
            files.push(FileEntry {
                path: Vec::new(),
                length,
                offset: 0,
                attr: Attr { pad: false, ..attr },
                symlink_target: None,
                mtime: get("mtime").and_then(Value::as_int),
            });
        }

        let total_length = files.last().map_or(0, |f| f.offset + f.length);
        let expected = total_length.div_ceil(piece_length);
        if pieces.len() as u64 != expected {
            return Err(invalid(format!(
                "{} pieces for {total_length} bytes at {piece_length} bytes a piece, expected {expected}",
                pieces.len()
            )));
        }

        Ok(Info {
            name,
            piece_length,
            pieces,
            files: files.into(),
            multi_file,
            private,
            total_length,
            hash: InfoHash::of(raw),
            raw: raw.into(),
        })
    }

    pub fn info_hash(&self) -> InfoHash {
        self.hash
    }

    /// The exact bencoded dictionary this was parsed from.
    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    pub fn total_length(&self) -> u64 {
        self.total_length
    }

    /// Bytes that are real file data, not BEP 47 padding.
    pub fn payload_length(&self) -> u64 {
        self.files.iter().filter(|f| !f.attr.pad).map(|f| f.length).sum()
    }

    pub fn num_pieces(&self) -> u32 {
        self.pieces.len() as u32
    }

    pub fn piece_range(&self, piece: u32) -> Range<u64> {
        let start = piece as u64 * self.piece_length;
        start..(start + self.piece_length).min(self.total_length)
    }

    pub fn piece_size(&self, piece: u32) -> u64 {
        let r = self.piece_range(piece);
        r.end - r.start
    }

    /// Index of the first file whose bytes reach past `offset`.
    fn first_file_at(&self, offset: u64) -> usize {
        self.files.partition_point(|f| f.offset + f.length <= offset)
    }

    /// The pieces holding any of `file`'s bytes; empty for an empty file.
    pub fn file_pieces(&self, file: usize) -> Range<u32> {
        let f = &self.files[file];
        if f.length == 0 {
            return 0..0;
        }
        let first = f.offset / self.piece_length;
        let last = (f.offset + f.length - 1) / self.piece_length;
        first as u32..last as u32 + 1
    }

    /// The file slices covering `len` torrent bytes from `offset`, in order,
    /// skipping empty files.
    pub fn spans(&self, offset: u64, len: u64) -> impl Iterator<Item = Span> + '_ {
        let end = (offset + len).min(self.total_length);
        let mut idx = self.first_file_at(offset);
        let mut pos = offset;
        std::iter::from_fn(move || {
            while pos < end {
                let f = self.files.get(idx)?;
                idx += 1;
                if f.length == 0 || f.offset + f.length <= pos {
                    continue;
                }
                let file_offset = pos - f.offset;
                let n = (f.length - file_offset).min(end - pos);
                let span = Span {
                    file: idx - 1,
                    file_offset,
                    len: n,
                    buf_offset: pos - offset,
                };
                pos += n;
                return Some(span);
            }
            None
        })
    }

    /// Where a file lands under the download directory: `name` for a
    /// single-file torrent, `name/<path>` otherwise.
    pub fn file_dest(&self, file: usize) -> Vec<String> {
        let mut p = vec![self.name.clone()];
        if self.multi_file {
            p.extend(self.files[file].path.iter().cloned());
        }
        p
    }

    /// Checks that every name in the torrent is safe to create under a
    /// directory we choose: no traversal, separators or empty components.
    /// Padding files are exempt, since they are never written.
    pub fn validate_paths(&self) -> Result<(), Error> {
        if !is_safe_component(&self.name) {
            return Err(invalid(format!("unsafe torrent name {:?}", self.name)));
        }
        for f in self.files.iter().filter(|f| !f.attr.pad) {
            if self.multi_file && f.path.is_empty() {
                return Err(invalid("file with an empty path"));
            }
            if let Some(bad) = f.path.iter().find(|c| !is_safe_component(c)) {
                return Err(invalid(format!("unsafe path component {bad:?}")));
            }
        }
        Ok(())
    }
}

/// Whether `c` can be used as one path component without escaping its
/// directory or naming something other than a plain entry in it.
pub fn is_safe_component(c: &str) -> bool {
    !(c.is_empty()
        || c == "."
        || c == ".."
        || c.len() > 255
        || c.contains('/')
        || c.contains('\0')
        || (cfg!(windows) && (c.contains('\\') || c.contains(':'))))
}

fn parse_file(v: &Value, offset: u64) -> Result<FileEntry, Error> {
    let length = v
        .get("length")
        .and_then(Value::as_int)
        .filter(|&n| n >= 0)
        .ok_or_else(|| invalid("file without a length"))? as u64;
    let path = v
        .get("path.utf-8")
        .or_else(|| v.get("path"))
        .map(string_list)
        .transpose()?
        .ok_or_else(|| invalid("file without a path"))?;
    let attr = v
        .get("attr")
        .and_then(Value::as_bytes)
        .map(Attr::parse)
        .unwrap_or_default();
    let symlink_target = match v.get("symlink path") {
        Some(t) if attr.symlink => Some(string_list(t)?),
        _ => None,
    };
    Ok(FileEntry {
        path,
        length,
        offset,
        attr,
        symlink_target,
        mtime: v.get("mtime").and_then(Value::as_int),
    })
}

fn string_list(v: &Value) -> Result<Vec<String>, Error> {
    v.as_list()
        .ok_or_else(|| invalid("path is not a list"))?
        .iter()
        .map(|c| {
            c.as_str()
                .map(str::to_string)
                .ok_or_else(|| invalid("path is not UTF-8"))
        })
        .collect()
}

/// Encodes a file list entry the way [`Info::from_bytes`] reads it back.
pub(crate) fn encode_file(f: &FileEntry) -> Value {
    let mut pairs = vec![
        ("length", Value::Int(f.length as i64)),
        (
            "path",
            Value::List(f.path.iter().map(|c| Value::bytes(c.as_bytes())).collect()),
        ),
    ];
    if let Some(a) = f.attr.encode() {
        pairs.push(("attr", Value::Bytes(a)));
    }
    if let Some(m) = f.mtime {
        pairs.push(("mtime", Value::Int(m)));
    }
    if let Some(t) = &f.symlink_target {
        pairs.push((
            "symlink path",
            Value::List(t.iter().map(|c| Value::bytes(c.as_bytes())).collect()),
        ));
    }
    Value::dict(pairs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn multi(files: &[(&str, u64)], piece_length: u64) -> Info {
        let mut offset = 0;
        let entries: Vec<FileEntry> = files
            .iter()
            .map(|&(p, len)| {
                let f = FileEntry {
                    path: p.split('/').map(str::to_string).collect(),
                    length: len,
                    offset,
                    attr: Attr::default(),
                    symlink_target: None,
                    mtime: None,
                };
                offset += len;
                f
            })
            .collect();
        let n = offset.div_ceil(piece_length) as usize;
        let info = Value::dict([
            ("name", Value::bytes("root")),
            ("piece length", Value::Int(piece_length as i64)),
            ("pieces", Value::Bytes(vec![0; n * 20])),
            ("files", Value::List(entries.iter().map(encode_file).collect())),
        ]);
        Info::from_bytes(&info.encode()).unwrap()
    }

    #[test]
    fn maps_bytes_to_file_spans() {
        let info = multi(&[("a", 5), ("empty", 0), ("b", 10), ("c/d", 1)], 4);
        assert_eq!(info.num_pieces(), 4);
        let spans: Vec<_> = info.spans(3, 4).collect();
        assert_eq!(
            spans,
            vec![
                Span {
                    file: 0,
                    file_offset: 3,
                    len: 2,
                    buf_offset: 0
                },
                Span {
                    file: 2,
                    file_offset: 0,
                    len: 2,
                    buf_offset: 2
                },
            ]
        );
        assert_eq!(info.piece_size(3), 4);
        assert_eq!(info.spans(12, 100).map(|s| s.len).sum::<u64>(), 4);
        assert_eq!(info.file_pieces(2), 1..4);
        assert_eq!(info.file_pieces(1), 0..0);
        assert_eq!(info.file_dest(3), ["root", "c", "d"]);
    }

    #[test]
    fn rejects_piece_count_mismatch() {
        let info = Value::dict([
            ("name", Value::bytes("x")),
            ("piece length", Value::Int(4)),
            ("pieces", Value::Bytes(vec![0; 20])),
            ("length", Value::Int(9)),
        ]);
        assert!(Info::from_bytes(&info.encode()).is_err());
    }

    #[test]
    fn flags_unsafe_paths() {
        assert!(multi(&[("ok/fine", 1)], 4).validate_paths().is_ok());
        for bad in ["../escape", "a/./b", "a//b"] {
            assert!(multi(&[(bad, 1)], 4).validate_paths().is_err(), "{bad}");
        }
        assert!(!is_safe_component("a\0b"));
    }

    #[test]
    fn parses_hex_and_base32_hashes() {
        let h = InfoHash::parse("c12fe1c06bba254a9dc9f519b335aa7c1367a88a").unwrap();
        let b32 = InfoHash::parse("YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK").unwrap();
        assert_eq!(h, b32);
        assert_eq!(h.hex(), "c12fe1c06bba254a9dc9f519b335aa7c1367a88a");
        assert!(InfoHash::parse("zz").is_none());
    }
}
