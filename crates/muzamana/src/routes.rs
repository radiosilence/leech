//! Hosts whose data port could not be reached directly, remembered for a
//! while so the next transfer goes through SSH without trying first.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

/// How long a host is remembered; after that, direct is tried again.
const REMEMBER_SECS: u64 = 24 * 60 * 60;

fn file() -> Option<PathBuf> {
    crate::hashcache::cache_dir().map(|d| d.join("tunnelled"))
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

/// Hosts and when each was last reached through SSH, still fresh.
fn read() -> Vec<(String, u64)> {
    let Some(text) = file().and_then(|f| std::fs::read_to_string(f).ok()) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|l| {
            let (host, at) = l.rsplit_once(' ')?;
            Some((host.to_string(), at.parse().ok()?))
        })
        .filter(|(_, at)| now().saturating_sub(*at) < REMEMBER_SECS)
        .collect()
}

fn write(hosts: &[(String, u64)]) {
    let Some(f) = file() else { return };
    let text: String = hosts.iter().map(|(h, at)| format!("{h} {at}\n")).collect();
    if let Some(dir) = f.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    // Written beside it and renamed over it, so another run never reads a
    // half-written list.
    let tmp = f.with_extension(format!("{}.tmp", std::process::id()));
    if std::fs::write(&tmp, text).is_ok() && std::fs::rename(&tmp, &f).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

pub fn tunnelled_lately(host: &str) -> bool {
    read().iter().any(|(h, _)| h == host)
}

pub fn remember_tunnel(host: &str) {
    let mut hosts = read();
    hosts.retain(|(h, _)| h != host);
    hosts.push((host.to_string(), now()));
    write(&hosts);
}

pub fn forget(host: &str) {
    let hosts = read();
    if hosts.iter().any(|(h, _)| h == host) {
        write(&hosts.into_iter().filter(|(h, _)| h != host).collect::<Vec<_>>());
    }
}
