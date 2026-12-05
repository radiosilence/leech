//! The leech binary a host without one is sent: this executable when the
//! host can run it, otherwise the release binary built for the host,
//! downloaded here and kept in the cache, so the host needs no internet
//! access and builds nothing.

use std::io::{self, Write};
use std::path::PathBuf;
use std::process::Stdio;

use anyhow::{Context, bail};

const RELEASES: &str = "https://github.com/radiosilence/leech/releases/download";
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// The release asset name for a host, `linux-x86_64` say.
fn asset(os: &str, arch: &str) -> Option<String> {
    let os = match os {
        "linux" => "linux",
        "macos" => "darwin",
        _ => return None,
    };
    matches!(arch, "x86_64" | "aarch64").then(|| format!("{os}-{arch}"))
}

/// Whether this executable runs on any host of its own OS and architecture:
/// a glibc build may need a newer glibc than the host has.
fn portable() -> bool {
    !(cfg!(target_os = "linux") && cfg!(target_env = "gnu"))
}

/// The binary for a host running `os` on `arch` (as Rust names them), and
/// where it came from.
pub async fn binary_for(os: &str, arch: &str, note: &(dyn Fn(String) + Sync)) -> anyhow::Result<(Vec<u8>, String)> {
    let same = os == std::env::consts::OS && arch == std::env::consts::ARCH;
    if same && portable() {
        return Ok((this().await?, "this binary".into()));
    }
    let Some(name) = asset(os, arch) else {
        bail!("no release of leech is built for {os} {arch}: install it there, or give its path with --remote-leech");
    };
    match release(&name, note).await {
        Ok(bytes) => Ok((bytes, format!("release {VERSION} for {name}"))),
        // A glibc build is still worth trying on a host like this one.
        Err(e) if same => {
            note(format!("{e:#}; sending this binary instead"));
            Ok((this().await?, "this binary".into()))
        }
        Err(e) => Err(e.context("give the path of a leech on the host with --remote-leech")),
    }
}

async fn this() -> anyhow::Result<Vec<u8>> {
    let exe = std::env::current_exe().context("finding this executable")?;
    tokio::fs::read(&exe)
        .await
        .with_context(|| format!("reading {}", exe.display()))
}

fn cache_dir() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache")))?;
    Some(base.join("leech/bin"))
}

/// The release binary `name`, from the cache or downloaded into it. Other
/// versions in the cache are removed.
async fn release(name: &str, note: &(dyn Fn(String) + Sync)) -> anyhow::Result<Vec<u8>> {
    let dir = cache_dir().map(|d| d.join(VERSION));
    let cached = dir.as_ref().map(|d| d.join(format!("leech-{name}")));
    if let Some(c) = &cached
        && let Ok(bytes) = tokio::fs::read(c).await
    {
        return Ok(bytes);
    }
    let base = std::env::var("LEECH_RELEASES").unwrap_or_else(|_| RELEASES.into());
    let url = format!("{base}/v{VERSION}/leech-{name}.tar.gz");
    note(format!("downloading {url}"));
    let script = "curl -fsSL \"$1\" | tar -xzOf - leech";
    let out = tokio::process::Command::new("sh")
        .args(["-c", script, "sh", &url])
        .stdin(Stdio::null())
        .output()
        .await
        .context("running curl and tar")?;
    if !out.status.success() || out.stdout.len() < 1024 {
        let why = String::from_utf8_lossy(&out.stderr);
        bail!("downloading {url} failed: {}", why.trim());
    }
    if let (Some(dir), Some(c)) = (&dir, &cached) {
        if let Some(parent) = dir.parent()
            && let Ok(mut entries) = tokio::fs::read_dir(parent).await
        {
            while let Ok(Some(e)) = entries.next_entry().await {
                if e.file_name() != VERSION && e.path().is_dir() {
                    let _ = tokio::fs::remove_dir_all(e.path()).await;
                }
            }
        }
        let _ = tokio::fs::create_dir_all(dir).await;
        let _ = tokio::fs::write(c, &out.stdout).await;
    }
    Ok(out.stdout)
}

pub fn gzip(bytes: &[u8]) -> io::Result<Vec<u8>> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(6));
    enc.write_all(bytes)?;
    enc.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hosts_map_to_release_assets() {
        assert_eq!(asset("linux", "x86_64").as_deref(), Some("linux-x86_64"));
        assert_eq!(asset("macos", "aarch64").as_deref(), Some("darwin-aarch64"));
        assert_eq!(asset("linux", "arm"), None);
        assert_eq!(asset("freebsd", "x86_64"), None);
    }

    #[test]
    fn gzips() {
        let data = vec![7u8; 100_000];
        let z = gzip(&data).unwrap();
        assert!(z.len() < 1000);
        let mut out = Vec::new();
        io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&z[..]), &mut out).unwrap();
        assert_eq!(out, data);
    }
}
