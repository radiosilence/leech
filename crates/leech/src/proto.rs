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
pub const PROTOCOL: &str = "leech/6";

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
/// The error a `changed` request gets when nothing is watched: a host
/// session started afresh since the watch began.
pub const NOT_WATCHING: &str = "nothing is being watched";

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
    /// Hashes `files` below `root` into a torrent, ready to `seed`. A copy
    /// sent in batches builds the next batch while the last is sent; its
    /// events carry `batch`.
    Build {
        root: String,
        files: Vec<RelPath>,
        #[serde(default)]
        batch: u32,
        /// Chosen once for the whole copy, so a batch built again after an
        /// interruption finds its piece hashes cached.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        piece_length: Option<u64>,
    },
    /// Serves the torrent built for `batch`.
    Seed {
        #[serde(default)]
        batch: u32,
        net: Net,
        tls: Option<String>,
        /// Bytes a second to hold the transfer to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u64>,
        /// Send [`Event::Peers`] while serving, for showing this end's
        /// connections when the receiver's progress comes from elsewhere.
        #[serde(default)]
        peers: bool,
    },
    /// Fetches the torrent `info` (base64) into `root`, the i-th file of the
    /// torrent (padding aside) going to `files[i]`.
    Receive {
        #[serde(default)]
        batch: u32,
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
    /// them: the sender cannot read them. Ignored unless `batch` is the
    /// one being received.
    GiveUp {
        #[serde(default)]
        batch: u32,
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
    /// Starts watching `path` (a directory and everything below it, or one
    /// file) for changes a copy would carry, leaving out what `filter`
    /// does. Answered with [`Changes`] once watching.
    Watch {
        path: String,
        filter: FilterSpec,
    },
    /// Answered with [`Changes`] once the watched source has settled after
    /// more changes than `after` counts, or at once with `now`. Asking
    /// does not consume a change, so a request abandoned by this end costs
    /// nothing.
    Changed {
        after: u64,
        #[serde(default)]
        now: bool,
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

/// Where a watch is.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Changes {
    /// Settled changes since watching started.
    pub count: u64,
    /// Why the source is rescanned rather than watched, the first time an
    /// answer could say so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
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
    /// The batch of a copy sent in batches this is about. A copy's progress
    /// report counts the whole copy instead.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub batch: u32,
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
    /// Files partly received, busiest first, at most [`ACTIVE_FILES`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active: Vec<FileProgress>,
    /// Files partly received, counting those left out of `active`.
    #[serde(default)]
    pub files_active: u64,
    /// The data connections as this end sees them, busiest first, at most
    /// [`PEERS_SHOWN`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peers: Vec<PeerProgress>,
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Most files in progress a [`Snapshot`] lists.
pub const ACTIVE_FILES: usize = 32;
/// Most connections a [`Snapshot`] lists.
pub const PEERS_SHOWN: usize = 64;

/// A file partly received.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileProgress {
    pub path: RelPath,
    /// Bytes of the file in verified pieces.
    pub done: u64,
    pub size: u64,
    /// Bytes a second verified, smoothed.
    pub rate: u64,
}

/// One data connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerProgress {
    pub addr: String,
    /// `direct`, `socks5`, `http`, `command` (such as `ssh -W`) or
    /// `incoming`.
    pub route: String,
    pub tls: bool,
    /// Bytes a second received and sent, smoothed.
    pub rate_down: u64,
    pub rate_up: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    /// The peer is not sending to us.
    pub choked: bool,
    /// We want something the peer has.
    pub interested: bool,
    /// We are not sending to the peer.
    #[serde(default)]
    pub choking: bool,
    /// The peer wants something we have.
    #[serde(default)]
    pub peer_interested: bool,
    /// Requests waiting on the peer.
    pub outstanding: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
}

impl PeerProgress {
    /// The busiest `PEERS_SHOWN` of `peers`, busiest first.
    pub fn list(peers: &[leech_engine::PeerStats]) -> Vec<PeerProgress> {
        let mut order: Vec<&leech_engine::PeerStats> = peers.iter().collect();
        // Ties keep the order of their connections, so equal rows do not
        // swap places from one report to the next.
        order.sort_by_key(|p| (std::cmp::Reverse(p.rate_down + p.rate_up), p.conn));
        order
            .into_iter()
            .take(PEERS_SHOWN)
            .map(|p| PeerProgress {
                addr: p.addr.to_string(),
                route: p.via.as_str().to_string(),
                tls: p.tls,
                rate_down: p.rate_down,
                rate_up: p.rate_up,
                downloaded: p.downloaded,
                uploaded: p.uploaded,
                choked: p.peer_choking,
                interested: p.am_interested,
                choking: p.am_choking,
                peer_interested: p.peer_interested,
                outstanding: p.outstanding,
                client: p.client.clone(),
            })
            .collect()
    }

    /// What the connection is doing, in a word or two.
    pub fn state(&self) -> &'static str {
        if self.rate_down > 0 {
            "receiving"
        } else if self.rate_up > 0 {
            "sending"
        } else if self.interested && self.choked {
            "choked"
        } else if self.interested {
            "waiting"
        } else if self.peer_interested && self.choking {
            "queued"
        } else {
            "idle"
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// Sender hashing files into a torrent.
    Hashing {
        done: u64,
        total: u64,
        cached: u64,
        /// As [`Snapshot::batch`].
        #[serde(default, skip_serializing_if = "is_zero")]
        batch: u32,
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
        #[serde(default, skip_serializing_if = "is_zero")]
        batch: u32,
    },
    /// A connection to the peer could not be made; it will be tried again.
    ConnectFailed {
        addr: String,
        error: String,
    },
    Warning {
        message: String,
    },
    /// The sender's connections, when `seed` asked for them.
    Peers {
        connections: u32,
        peers: Vec<PeerProgress>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_without_detail_still_reads() {
        let s: Snapshot = serde_json::from_str(
            r#"{"verified":1,"total":2,"downloaded":1,"uploaded":0,"rate":0,"connections":1,
                "files_done":0,"files_total":1,"wasted":0,"hash_failures":0,"reconnects":0}"#,
        )
        .unwrap();
        assert!(s.active.is_empty() && s.peers.is_empty());
        // Nor does one without detail carry empty lists.
        assert!(!serde_json::to_string(&s).unwrap().contains("peers"));
    }

    #[test]
    fn a_connection_says_what_it_is_doing() {
        let mut p = PeerProgress {
            addr: "127.0.0.1:1".into(),
            route: "direct".into(),
            tls: false,
            rate_down: 0,
            rate_up: 0,
            downloaded: 0,
            uploaded: 0,
            choked: true,
            interested: true,
            choking: true,
            peer_interested: false,
            outstanding: 0,
            client: None,
        };
        assert_eq!(p.state(), "choked");
        p.choked = false;
        // Requests out but nothing arriving yet.
        p.outstanding = 3;
        assert_eq!(p.state(), "waiting");
        p.interested = false;
        assert_eq!(p.state(), "idle");
        p.peer_interested = true;
        assert_eq!(p.state(), "queued");
        p.rate_up = 1;
        assert_eq!(p.state(), "sending");
        p.rate_down = 1;
        assert_eq!(p.state(), "receiving");
    }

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
                batch: 0,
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
