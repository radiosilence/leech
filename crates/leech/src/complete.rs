//! Completing locations for shells that ask leech itself
//! (`source <(leech completions bash)`): local paths, SSH hosts from
//! `~/.ssh/config`, and paths on a host, listed over SSH without leech
//! having to be installed there.

use std::ffi::OsStr;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use clap_complete::engine::CompletionCandidate;

use crate::location::Location;

pub fn location(current: &OsStr) -> Vec<CompletionCandidate> {
    let Some(cur) = current.to_str() else {
        return Vec::new();
    };
    let cur = unquote(cur);
    let mut out = match Location::parse(&cur) {
        Location::Remote { host, path } => remote(&host, &path),
        Location::Local(path) => {
            let mut out = local(&path);
            if !path.contains('/') {
                out.extend(hosts(&path).into_iter().map(|h| format!("{h}:")));
            }
            out
        }
    };
    out.sort();
    out.dedup();
    out.into_iter().map(CompletionCandidate::new).collect()
}

/// Paths on this machine alone.
pub fn local_path(current: &OsStr) -> Vec<CompletionCandidate> {
    let Some(cur) = current.to_str() else {
        return Vec::new();
    };
    let mut out = local(&unquote(cur));
    out.sort();
    out.into_iter().map(CompletionCandidate::new).collect()
}

/// The word as the shell will pass it to leech. zsh and bash hand a
/// completer the word as typed, so `Person\ of` is `Person of`, and a word
/// still being typed may have a quote left open.
fn unquote(word: &str) -> String {
    // A closing quote after a trailing backslash would be escaped, not close.
    let closes: &[&str] = if word.ends_with('\\') { &[""] } else { &["", "'", "\""] };
    for close in closes {
        if let Ok(mut words) = shell_words::split(&format!("{word}{close}"))
            && words.len() == 1
        {
            return words.remove(0);
        }
    }
    word.to_string()
}

/// `path` as the directory it names a part of (with its slash) and the
/// start of a name in it.
fn split(path: &str) -> (&str, &str) {
    match path.rfind('/') {
        Some(i) => (&path[..=i], &path[i + 1..]),
        None => ("", path),
    }
}

fn wanted(name: &str, prefix: &str) -> bool {
    name.starts_with(prefix) && (prefix.starts_with('.') || !name.starts_with('.'))
}

fn local(path: &str) -> Vec<String> {
    let (dir, prefix) = split(path);
    let at = if dir.is_empty() {
        PathBuf::from(".")
    } else {
        crate::worker::expand(dir)
    };
    let Ok(entries) = std::fs::read_dir(at) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            if !wanted(&name, prefix) {
                return None;
            }
            let slash = if std::fs::metadata(e.path()).is_ok_and(|m| m.is_dir()) {
                "/"
            } else {
                ""
            };
            Some(format!("{dir}{name}{slash}"))
        })
        .collect()
}

/// Host aliases from `~/.ssh/config`, leaving out patterns.
fn hosts(prefix: &str) -> Vec<String> {
    let Some(home) = std::env::var_os("HOME") else {
        return Vec::new();
    };
    let Ok(config) = std::fs::read_to_string(PathBuf::from(home).join(".ssh/config")) else {
        return Vec::new();
    };
    config
        .lines()
        .filter_map(|l| {
            let l = l.trim();
            let (key, rest) = l.split_once(|c: char| c.is_whitespace() || c == '=')?;
            key.eq_ignore_ascii_case("host").then_some(rest)
        })
        .flat_map(str::split_whitespace)
        .filter(|h| !h.contains(['*', '?', '!']) && h.starts_with(prefix))
        .map(str::to_string)
        .collect()
}

fn remote(host: &str, path: &str) -> Vec<String> {
    let (dir, prefix) = split(path);
    let target = if dir.is_empty() {
        String::new()
    } else if let Some(rest) = dir.strip_prefix("~/") {
        format!("\"$HOME\"/{}", shell_words::quote(rest))
    } else {
        shell_words::quote(dir).into_owned()
    };
    let rsh = std::env::var("LEECH_RSH")
        .ok()
        .and_then(|s| shell_words::split(&s).ok())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["ssh".into()]);
    let Ok(mut child) = Command::new(&rsh[0])
        .args(&rsh[1..])
        .args(["-o", "BatchMode=yes", "-o", "ConnectTimeout=5", host])
        .arg(format!("ls -1Ap -- {target} 2>/dev/null"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
    else {
        return Vec::new();
    };
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if start.elapsed() < Duration::from_secs(8) => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                let _ = child.kill();
                return Vec::new();
            }
        }
    }
    let Ok(out) = child.wait_with_output() else {
        return Vec::new();
    };
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    };
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|name| wanted(name, prefix))
        .map(|name| format!("{host}:{dir}{name}"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completes_local_paths() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("photos")).unwrap();
        std::fs::write(dir.path().join("phone.txt"), b"").unwrap();
        std::fs::write(dir.path().join(".hidden"), b"").unwrap();
        let base = format!("{}/", dir.path().display());
        let got = local(&format!("{base}ph"));
        let mut got: Vec<&str> = got.iter().map(|s| s.strip_prefix(&base).unwrap()).collect();
        got.sort();
        assert_eq!(got, ["phone.txt", "photos/"]);
        assert_eq!(local(&format!("{base}.h")).len(), 1);
    }

    #[test]
    fn unquotes_the_word_being_completed() {
        assert_eq!(unquote(r"host:/tv/Person\ of\ Int"), "host:/tv/Person of Int");
        assert_eq!(unquote("'host:/tv/Person of"), "host:/tv/Person of");
        assert_eq!(unquote("\"/tv/a b\"/c"), "/tv/a b/c");
        assert_eq!(unquote("plain/path"), "plain/path");
        // A trailing backslash escapes nothing yet: left as typed.
        assert_eq!(unquote(r"a\"), r"a\");
    }

    #[test]
    fn splits_at_the_last_slash() {
        assert_eq!(split("a/b/c"), ("a/b/", "c"));
        assert_eq!(split("a/"), ("a/", ""));
        assert_eq!(split("abc"), ("", "abc"));
    }
}
