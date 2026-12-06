//! Magnet links (BEP 9): `magnet:?xt=urn:btih:<hash>&dn=<name>&tr=<tracker>&x.pe=<peer>`.

use std::fmt;
use std::str::FromStr;

use crate::info::{Error, InfoHash};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Magnet {
    pub info_hash: InfoHash,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    /// `x.pe` peer addresses, `host:port`.
    pub peers: Vec<String>,
    /// `xl`, the exact total length, when the creator gave it.
    pub length: Option<u64>,
}

impl Magnet {
    pub fn new(info_hash: InfoHash) -> Magnet {
        Magnet {
            info_hash,
            name: None,
            trackers: Vec::new(),
            peers: Vec::new(),
            length: None,
        }
    }
}

impl FromStr for Magnet {
    type Err = Error;

    fn from_str(s: &str) -> Result<Magnet, Error> {
        let query = s
            .strip_prefix("magnet:?")
            .ok_or_else(|| Error::Invalid("not a magnet link".into()))?;
        let mut hash = None;
        let mut m = Magnet::new(InfoHash([0; 20]));
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = percent_decode(v);
            match k {
                "xt" => {
                    if let Some(h) = v.strip_prefix("urn:btih:") {
                        hash = Some(InfoHash::parse(h).ok_or_else(|| Error::Invalid(format!("bad info hash {h}")))?);
                    }
                }
                "dn" => m.name = Some(v),
                "tr" => m.trackers.push(v),
                "x.pe" => m.peers.push(v),
                "xl" => m.length = v.parse().ok(),
                _ => {}
            }
        }
        m.info_hash = hash.ok_or_else(|| Error::Invalid("magnet link has no urn:btih hash".into()))?;
        Ok(m)
    }
}

impl fmt::Display for Magnet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "magnet:?xt=urn:btih:{}", self.info_hash.hex())?;
        if let Some(n) = &self.name {
            write!(f, "&dn={}", percent_encode(n))?;
        }
        if let Some(l) = self.length {
            write!(f, "&xl={l}")?;
        }
        for t in &self.trackers {
            write!(f, "&tr={}", percent_encode(t))?;
        }
        for p in &self.peers {
            write!(f, "&x.pe={}", percent_encode(p))?;
        }
        Ok(())
    }
}

fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~:/[]".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
                match hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                    Some(b) => {
                        out.push(b);
                        i += 3;
                    }
                    None => {
                        out.push(b'%');
                        i += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let mut m = Magnet::new(InfoHash([0xab; 20]));
        m.name = Some("holiday photos & more".into());
        m.trackers.push("udp://tracker.example:1337/announce".into());
        m.peers.push("[2001:db8::1]:6881".into());
        m.length = Some(1234);
        let s = m.to_string();
        assert!(s.starts_with("magnet:?xt=urn:btih:abababab"));
        assert!(s.contains("dn=holiday%20photos%20%26%20more"));
        assert_eq!(s.parse::<Magnet>().unwrap(), m);
    }

    #[test]
    fn accepts_base32_and_plus_spaces() {
        let m: Magnet = "magnet:?dn=a+b&xt=urn:btih:YEX6DQDLXISUVHOJ6UM3GNNKPQJWPKEK"
            .parse()
            .unwrap();
        assert_eq!(m.name.as_deref(), Some("a b"));
        assert_eq!(m.info_hash.hex(), "c12fe1c06bba254a9dc9f519b335aa7c1367a88a");
    }

    #[test]
    fn rejects_links_without_a_hash() {
        assert!("magnet:?dn=x".parse::<Magnet>().is_err());
        assert!("http://example.com".parse::<Magnet>().is_err());
        assert!("magnet:?xt=urn:btih:nothex".parse::<Magnet>().is_err());
    }

    #[test]
    fn decodes_truncated_escapes_literally() {
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%4"), "%4");
        assert_eq!(percent_decode("%41"), "A");
    }
}
