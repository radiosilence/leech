//! Bencode, as BEP 3 defines it.
//!
//! Decoding is strict about the grammar (no leading zeros, no `-0`, byte
//! strings no longer than the input) and lenient about dictionary key order,
//! which real torrents get wrong. Info hashes are computed over the raw bytes
//! of the `info` value (see [`dict_value_span`]), so a torrent with unsorted
//! keys still hashes to what its creator published.

use std::collections::BTreeMap;
use std::ops::Range;

/// Deepest nesting accepted. Metainfo needs four levels; the limit keeps a
/// hostile peer from exhausting the stack.
const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dict(BTreeMap<Vec<u8>, Value>),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("bencode ends early")]
    Eof,
    #[error("invalid bencode at byte {0}")]
    Invalid(usize),
    #[error("bencode nests deeper than {MAX_DEPTH} levels")]
    TooDeep,
    #[error("trailing bytes after bencode value at byte {0}")]
    Trailing(usize),
}

impl Value {
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }

    pub fn as_dict(&self) -> Option<&BTreeMap<Vec<u8>, Value>> {
        match self {
            Value::Dict(d) => Some(d),
            _ => None,
        }
    }

    /// Looks `key` up if this is a dictionary.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_dict().and_then(|d| d.get(key.as_bytes()))
    }

    pub fn bytes(b: impl Into<Vec<u8>>) -> Value {
        Value::Bytes(b.into())
    }

    /// A dictionary from `(key, value)` pairs.
    pub fn dict<'a>(pairs: impl IntoIterator<Item = (&'a str, Value)>) -> Value {
        Value::Dict(pairs.into_iter().map(|(k, v)| (k.as_bytes().to_vec(), v)).collect())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        encode_into(self, &mut out);
        out
    }
}

pub fn encode_into(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Int(i) => {
            out.push(b'i');
            out.extend_from_slice(i.to_string().as_bytes());
            out.push(b'e');
        }
        Value::Bytes(b) => {
            out.extend_from_slice(b.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(b);
        }
        Value::List(l) => {
            out.push(b'l');
            for item in l {
                encode_into(item, out);
            }
            out.push(b'e');
        }
        Value::Dict(d) => {
            out.push(b'd');
            for (k, v) in d {
                out.extend_from_slice(k.len().to_string().as_bytes());
                out.push(b':');
                out.extend_from_slice(k);
                encode_into(v, out);
            }
            out.push(b'e');
        }
    }
}

/// Decodes exactly one value occupying all of `buf`.
pub fn decode(buf: &[u8]) -> Result<Value, Error> {
    let (v, used) = decode_prefix(buf)?;
    if used != buf.len() {
        return Err(Error::Trailing(used));
    }
    Ok(v)
}

/// Decodes one value from the start of `buf` and returns it with the number
/// of bytes it took. `ut_metadata` messages put raw data after a dictionary,
/// which is why this exists.
pub fn decode_prefix(buf: &[u8]) -> Result<(Value, usize), Error> {
    let mut p = Parser { buf, pos: 0 };
    let v = p.value(0)?;
    Ok((v, p.pos))
}

/// The byte range of the value stored under `key` in the dictionary that
/// `buf` encodes, without decoding the rest.
pub fn dict_value_span(buf: &[u8], key: &[u8]) -> Result<Option<Range<usize>>, Error> {
    let mut p = Parser { buf, pos: 0 };
    p.expect(b'd')?;
    loop {
        match p.peek()? {
            b'e' => return Ok(None),
            _ => {
                let k = p.bytes()?;
                let start = p.pos;
                p.skip(1)?;
                if k == key {
                    return Ok(Some(start..p.pos));
                }
            }
        }
    }
}

struct Parser<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Result<u8, Error> {
        self.buf.get(self.pos).copied().ok_or(Error::Eof)
    }

    fn expect(&mut self, b: u8) -> Result<(), Error> {
        if self.peek()? != b {
            return Err(Error::Invalid(self.pos));
        }
        self.pos += 1;
        Ok(())
    }

    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > MAX_DEPTH {
            return Err(Error::TooDeep);
        }
        match self.peek()? {
            b'i' => self.int().map(Value::Int),
            b'0'..=b'9' => self.bytes().map(|b| Value::Bytes(b.to_vec())),
            b'l' => {
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.value(depth + 1)?);
                }
                self.pos += 1;
                Ok(Value::List(items))
            }
            b'd' => {
                self.pos += 1;
                let mut map = BTreeMap::new();
                while self.peek()? != b'e' {
                    let k = self.bytes()?.to_vec();
                    let v = self.value(depth + 1)?;
                    map.insert(k, v);
                }
                self.pos += 1;
                Ok(Value::Dict(map))
            }
            _ => Err(Error::Invalid(self.pos)),
        }
    }

    /// Steps over one value without building it.
    fn skip(&mut self, depth: usize) -> Result<(), Error> {
        if depth > MAX_DEPTH {
            return Err(Error::TooDeep);
        }
        match self.peek()? {
            b'i' => self.int().map(drop),
            b'0'..=b'9' => self.bytes().map(drop),
            b'l' => {
                self.pos += 1;
                while self.peek()? != b'e' {
                    self.skip(depth + 1)?;
                }
                self.pos += 1;
                Ok(())
            }
            b'd' => {
                self.pos += 1;
                while self.peek()? != b'e' {
                    self.bytes()?;
                    self.skip(depth + 1)?;
                }
                self.pos += 1;
                Ok(())
            }
            _ => Err(Error::Invalid(self.pos)),
        }
    }

    fn int(&mut self) -> Result<i64, Error> {
        let start = self.pos;
        self.expect(b'i')?;
        let end = self.buf[self.pos..].iter().position(|&b| b == b'e').ok_or(Error::Eof)? + self.pos;
        let digits = &self.buf[self.pos..end];
        let valid = match digits {
            [] | [b'-'] => false,
            [b'-', b'0', ..] => false,
            [b'0', _, ..] => false,
            [b'-', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
            _ => digits.iter().all(u8::is_ascii_digit),
        };
        if !valid {
            return Err(Error::Invalid(start));
        }
        let n = std::str::from_utf8(digits)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error::Invalid(start))?;
        self.pos = end + 1;
        Ok(n)
    }

    fn bytes(&mut self) -> Result<&'a [u8], Error> {
        let start = self.pos;
        let colon = self.buf[self.pos..].iter().position(|&b| b == b':').ok_or(Error::Eof)? + self.pos;
        let digits = &self.buf[self.pos..colon];
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) || (digits.len() > 1 && digits[0] == b'0') {
            return Err(Error::Invalid(start));
        }
        let len: usize = std::str::from_utf8(digits)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or(Error::Invalid(start))?;
        let data_start = colon + 1;
        let data_end = data_start.checked_add(len).ok_or(Error::Invalid(start))?;
        if data_end > self.buf.len() {
            return Err(Error::Eof);
        }
        self.pos = data_end;
        Ok(&self.buf[data_start..data_end])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let v = Value::dict([
            ("a", Value::Int(-42)),
            ("b", Value::bytes("spam")),
            ("c", Value::List(vec![Value::Int(0), Value::bytes(vec![0u8, 255])])),
        ]);
        let enc = v.encode();
        assert_eq!(enc, b"d1:ai-42e1:b4:spam1:cli0e2:\x00\xffee");
        assert_eq!(decode(&enc).unwrap(), v);
    }

    #[test]
    fn rejects_malformed_integers() {
        for bad in [
            &b"i-0e"[..],
            b"i03e",
            b"ie",
            b"i-e",
            b"i1x2e",
            b"i99999999999999999999e",
        ] {
            assert!(decode(bad).is_err(), "{:?}", String::from_utf8_lossy(bad));
        }
        assert_eq!(decode(b"i0e").unwrap(), Value::Int(0));
    }

    #[test]
    fn rejects_truncated_and_trailing_input() {
        assert_eq!(decode(b"5:abc"), Err(Error::Eof));
        assert_eq!(decode(b"l"), Err(Error::Eof));
        assert_eq!(decode(b"i1ei2e"), Err(Error::Trailing(3)));
        assert!(decode(b"01:a").is_err());
        assert!(decode(b"99999999999999999999999:a").is_err());
    }

    #[test]
    fn limits_depth() {
        let deep = "l".repeat(MAX_DEPTH + 2) + &"e".repeat(MAX_DEPTH + 2);
        assert_eq!(decode(deep.as_bytes()), Err(Error::TooDeep));
    }

    #[test]
    fn finds_raw_value_spans_with_unsorted_keys() {
        let buf = b"d4:infod1:xi1ee1:ai2ee";
        let span = dict_value_span(buf, b"info").unwrap().unwrap();
        assert_eq!(&buf[span], b"d1:xi1ee");
        assert_eq!(dict_value_span(buf, b"nope").unwrap(), None);
    }

    #[test]
    fn decode_prefix_reports_length() {
        let (v, used) = decode_prefix(b"d1:ai1eeTRAILING").unwrap();
        assert_eq!(used, 8);
        assert_eq!(v.get("a").and_then(Value::as_int), Some(1));
    }
}
