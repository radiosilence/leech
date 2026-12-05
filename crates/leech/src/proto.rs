//! The control protocol between the local process and `leech serve` on the
//! far side of SSH: one JSON object per line in each direction.
//!
//! The client sends requests carrying an `id`; the server answers each with
//! `{"id":…,"ok":…}` or `{"id":…,"err":"…"}`, and in between sends
//! `{"event":…}` lines about work in progress. Requests are handled
//! concurrently, so `wait` can be outstanding while `stop` is sent.

use leech_backend::{Kind, RelPath, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Bumped whenever a message changes shape. Both ends must agree.
pub const PROTOCOL: &str = "leech/4";

/// How long either end waits on a silent control channel before taking the
/// connection to be dead. `LEECH_SILENCE` (seconds) overrides it, for tests.
pub fn silence() -> std::time::Duration {
    std::env::var("LEECH_SILENCE")
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(std::time::Duration::from_secs(90), std::time::Duration::from_secs)
}

/// How often each end sends a heartbeat, so that the other never sees
/// [`silence`] on a live connection: a blank line from the client, `{}`
/// from the host.
pub fn heartbeat() -> std::time::Duration {
    silence() / 6
}
/// The line `leech serve --stdio` prints first: `LEECH-HELLO <protocol> <version> <os> <arch>`.
pub const HELLO: &str = "LEECH-HELLO";

/// One thing found below a manifest's root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub path: RelPath,
    pub kind: Kind,
    #[serde(default)]
    pub size: u64,
    pub mtime: Timestamp,
    pub mode: u32,
    /// A symlink's target, as stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// Which entries a manifest leaves out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilterSpec {
    #[serde(default)]
    pub exclude: Vec<String>,
}

/// How a transfer's peer connections are made.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Net {
    /// Accept connections on `bind` (`host:port`; port 0 for any).
    Listen { bind: String },
    /// Open `connections` connections to `addr`.
    Dial {
        addr: String,
        #[serde(default)]
        route: RouteSpec,
        connections: usize,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RouteSpec {
    #[default]
    Direct,
    /// `socks5://…` or `http://…`.
    Proxy { url: String },
    /// A command whose stdio carries each connection (`ssh -W {host}:{port} …`).
    Command { argv: Vec<String> },
    /// `first`, given `patience_ms` to connect, else `then`, tried afresh
    /// for each connection.
    Fallback {
        first: Box<RouteSpec>,
        patience_ms: u64,
        then: Box<RouteSpec>,
    },
}

/// Where a received file goes and what it should look like.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecvFile {
    pub path: RelPath,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime: Option<Timestamp>,
    pub mode: u32,
}

/// Changes to a destination tree other than file contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Mkdir {
        path: RelPath,
    },
    /// Removes a file, symlink, or a directory and everything in it.
    Remove {
        path: RelPath,
    },
    Symlink {
        path: RelPath,
        target: String,
    },
    /// Creates (or truncates) an empty file.
    Empty {
        path: RelPath,
    },
    SetMeta {
        path: RelPath,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mtime: Option<Timestamp>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    /// The endpoint's version and TLS fingerprint.
    Hello,
    /// What is at `path`, following a final symlink only when `follow`.
    Stat {
        path: String,
        follow: bool,
    },
    /// Everything below directory `root`.
    Manifest {
        root: String,
        filter: FilterSpec,
    },
    /// Hashes `files` below `root` into a torrent, ready to `seed`.
    Build {
        root: String,
        files: Vec<RelPath>,
    },
    /// Serves the built torrent.
    Seed {
        net: Net,
        tls: Option<String>,
        /// Bytes a second to hold the transfer to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u64>,
    },
    /// Fetches the torrent `info` (base64) into `root`, the i-th file of the
    /// torrent (padding aside) going to `files[i]`.
    Receive {
        root: String,
        info: String,
        files: Vec<RecvFile>,
        net: Net,
        tls: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u64>,
    },
    /// Resolves when the transfer `receive` started is over.
    Wait,
    /// Tells the receiver to stop fetching `pieces` and fail the files in
    /// them: the sender cannot read them.
    GiveUp {
        pieces: Vec<u32>,
        reason: String,
    },
    /// Stops whatever is being sent or received.
    Stop,
    /// Ends a session for good: a host session stops, rather than waiting
    /// for the other end to come back.
    Bye,
    /// Ends any other host session holding `key`, an opaque digest of the
    /// machine, user and locations of a run, so that a run started again
    /// replaces the one it interrupted. Nothing outside a host session.
    Claim {
        key: String,
    },
    Apply {
        root: String,
        ops: Vec<Op>,
    },
    /// The entries of directory `path`, for listings and completion.
    List {
        path: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientMsg {
    pub id: u64,
    #[serde(flatten)]
    pub req: Request,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerMsg {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ok: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub err: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<Event>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HelloReply {
    pub protocol: String,
    pub version: String,
    pub fingerprint: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatReply {
    pub kind: Kind,
    pub size: u64,
    pub mtime: Timestamp,
    pub mode: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ManifestReply {
    /// Sorted by path.
    pub entries: Vec<Entry>,
    /// Entries that could not be listed. The manifest is incomplete.
    pub errors: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ApplyReply {
    /// Operations that failed, by path, with why.
    pub failed: Vec<(RelPath, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuildReply {
    pub info: String,
    /// The files in the torrent, in torrent order, as hashed.
    pub files: Vec<Entry>,
    /// Files asked for that could not be read, with why.
    pub skipped: Vec<(RelPath, String)>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Started {
    /// The port listened on, for `Net::Listen`.
    pub port: Option<u16>,
    /// Payload bytes already present before any transfer (receiving only).
    pub have: u64,
    pub total: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Summary {
    pub files: u64,
    pub bytes: u64,
    /// Bytes that came over the network, padding and duplicates included.
    pub downloaded: u64,
    pub wasted: u64,
    pub failed: Vec<(RelPath, String)>,
    pub complete: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListEntry {
    pub name: String,
    pub kind: Kind,
    pub size: u64,
    pub mtime: Timestamp,
}

/// A transfer's state, sent a few times a second while it runs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Payload bytes verified, including those present before starting.
    pub verified: u64,
    pub total: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    /// Bytes a second received, smoothed.
    pub rate: u64,
    /// Bytes a second sent, smoothed.
    #[serde(default)]
    pub upload_rate: u64,
    pub connections: u32,
    pub files_done: u64,
    pub files_total: u64,
    pub wasted: u64,
    pub hash_failures: u64,
    pub reconnects: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// Sender hashing files into a torrent.
    Hashing {
        done: u64,
        total: u64,
        cached: u64,
    },
    /// Receiver checking what it already has.
    Checking {
        done: u64,
        total: u64,
    },
    Progress(Snapshot),
    FileDone {
        path: RelPath,
        size: u64,
    },
    FileFailed {
        path: RelPath,
        error: String,
    },
    /// Sender unable to read a piece it serves.
    Unreadable {
        piece: u32,
        error: String,
    },
    /// A connection to the peer could not be made; it will be tried again.
    ConnectFailed {
        addr: String,
        error: String,
    },
    Warning {
        message: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_have_a_stable_shape() {
        let m = ClientMsg {
            id: 3,
            req: Request::Stat {
                path: "a".into(),
                follow: false,
            },
        };
        let s = serde_json::to_string(&m).unwrap();
        assert_eq!(s, r#"{"id":3,"op":"stat","path":"a","follow":false}"#);
        let back: ClientMsg = serde_json::from_str(&s).unwrap();
        assert!(matches!(back.req, Request::Stat { .. }));

        let ev = ServerMsg {
            event: Some(Event::Hashing {
                done: 1,
                total: 2,
                cached: 0,
            }),
            ..ServerMsg::default()
        };
        assert_eq!(
            serde_json::to_string(&ev).unwrap(),
            r#"{"event":{"type":"hashing","done":1,"total":2,"cached":0}}"#
        );
        let net: Net = serde_json::from_str(r#"{"mode":"dial","addr":"h:1","connections":4}"#).unwrap();
        assert_eq!(
            net,
            Net::Dial {
                addr: "h:1".into(),
                route: RouteSpec::Direct,
                connections: 4
            }
        );
    }
}
