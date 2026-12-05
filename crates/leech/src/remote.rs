//! The far end of a transfer over SSH: starting `leech serve` there,
//! installing leech first if it is missing, and the client side of the
//! control protocol.
//!
//! SSH runs `sh` on the host and is sent a one-line script on its stdin. The
//! script runs a leech it finds that speaks this protocol, or says it found
//! none and reads a copy of this binary, which it keeps under
//! `~/.cache/leech/bin` for next time. Nothing more is written until the
//! host answers, since a shell reading its script from a pipe may read ahead.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, bail};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::proto::{ClientMsg, Event, HELLO, PROTOCOL, Request, ServerMsg};
use crate::worker::Worker;

/// How to reach a host: the command (`ssh` and its options) and the
/// destination as given.
#[derive(Debug, Clone)]
pub struct Ssh {
    pub rsh: Vec<String>,
    pub host: String,
    /// The path of leech on the host, instead of looking for it.
    pub remote_leech: Option<String>,
    /// Keep a leech installed on the host in its cache for next time, rather
    /// than removing it when the session ends.
    pub keep: bool,
}

/// The connection to the host was lost, or never made: worth trying again.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Lost(pub String);

impl Ssh {
    pub fn new(rsh: &[String], host: &str, remote_leech: Option<String>) -> Ssh {
        Ssh {
            rsh: if rsh.is_empty() {
                vec!["ssh".into()]
            } else {
                rsh.to_vec()
            },
            host: host.to_string(),
            remote_leech,
            keep: true,
        }
    }

    /// Whether the command is OpenSSH's client, whose options can be added.
    pub fn is_ssh(&self) -> bool {
        Path::new(&self.rsh[0]).file_name().is_some_and(|n| n == "ssh")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut c = Command::new(&self.rsh[0]);
        c.args(&self.rsh[1..]).args(args);
        c
    }

    /// The address SSH connects to for this host, after its configuration.
    pub async fn hostname(&self) -> String {
        let plain = self.host.rsplit('@').next().unwrap_or(&self.host).to_string();
        if !self.is_ssh() {
            return plain;
        }
        let out = self
            .command(&["-G", &self.host])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()
            .await;
        out.ok()
            .and_then(|o| {
                String::from_utf8_lossy(&o.stdout)
                    .lines()
                    .find_map(|l| l.strip_prefix("hostname ").map(str::to_string))
            })
            .unwrap_or(plain)
    }

    /// A command whose stdio is a connection to `{host}:{port}` as seen
    /// from the host: each peer connection then runs inside SSH.
    pub fn tunnel_argv(&self) -> Vec<String> {
        let mut argv = self.rsh.clone();
        argv.extend(
            ["-o", "ExitOnForwardFailure=yes", "-W", "{host}:{port}", &self.host]
                .iter()
                .map(|s| s.to_string()),
        );
        argv
    }

    fn script(&self) -> String {
        let version = env!("CARGO_PKG_VERSION");
        let candidates = match &self.remote_leech {
            Some(path) => shell_words::quote(path).into_owned(),
            None => format!(
                "leech \"$d/leech-{version}\" \"$HOME/.cargo/bin/leech\" \"$HOME/.local/bin/leech\" \
                 /opt/homebrew/bin/leech /usr/local/bin/leech"
            ),
        };
        // On a miss the host says what it is and whether it has gzip, reads
        // the binary's length and then the binary (gzipped if it can), and
        // either keeps it as the only leech in its cache or runs it from a
        // temporary file that goes when the session ends.
        let install = if self.keep {
            format!(
                "t=\"$d/.leech-{version}.$$\"; mkdir -p \"$d\" && head -c \"$n\" | $z > \"$t\" && chmod 755 \"$t\" \
                 && mv -f \"$t\" \"$d/leech-{version}\" && {{ for o in \"$d\"/leech-*; do \
                 [ \"$o\" = \"$d/leech-{version}\" ] || rm -f \"$o\"; done; \
                 exec \"$d/leech-{version}\" serve --stdio; }}; rm -f \"$t\"; echo LEECH-FAILED"
            )
        } else {
            "t=$(mktemp \"${TMPDIR:-/tmp}/leech.XXXXXX\") && head -c \"$n\" | $z > \"$t\" && chmod 755 \"$t\" \
             && \"$t\" serve --protocol >/dev/null 2>&1 && {{ \"$t\" serve --stdio --unlink; rm -f \"$t\"; exit; }}; \
             rm -f \"$t\"; echo LEECH-FAILED"
                .replace("{{", "{")
                .replace("}}", "}")
        };
        format!(
            "d=\"${{XDG_CACHE_HOME:-$HOME/.cache}}/leech/bin\"; \
             for c in {candidates}; do \
             if command -v \"$c\" >/dev/null 2>&1 && [ \"$(\"$c\" serve --protocol 2>/dev/null)\" = {PROTOCOL} ]; \
             then exec \"$c\" serve --stdio; fi; done; \
             if command -v gzip >/dev/null 2>&1; then g=gzip z=\"gzip -dc\"; else g=plain z=cat; fi; \
             echo \"LEECH-MISSING $(uname -s) $(uname -m) $g\"; read n; {install}\n"
        )
    }

    /// Starts `leech serve` on the host. `note` hears what is going on.
    pub async fn connect(
        &self,
        events: mpsc::UnboundedSender<Event>,
        note: &(dyn Fn(String) + Sync),
    ) -> anyhow::Result<Remote> {
        let mut cmd = if self.is_ssh() {
            self.command(&[
                "-T",
                "-o",
                "ServerAliveInterval=15",
                "-o",
                "ServerAliveCountMax=4",
                &self.host,
                "sh",
            ])
        } else {
            self.command(&[&self.host, "sh"])
        };
        let mut child = cmd
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("running {}", self.rsh[0]))?;
        let mut stdin = child.stdin.take().expect("piped");
        let mut stdout = BufReader::new(child.stdout.take().expect("piped"));
        let stderr = Arc::new(Mutex::new(VecDeque::new()));
        {
            let (mut lines, stderr) = (
                BufReader::new(child.stderr.take().expect("piped")).lines(),
                stderr.clone(),
            );
            tokio::spawn(async move {
                while let Ok(Some(l)) = lines.next_line().await {
                    let mut s = stderr.lock().unwrap();
                    if s.len() == 20 {
                        s.pop_front();
                    }
                    s.push_back(l);
                }
            });
        }
        let failed = |child: &mut Child, what: String| {
            let tail: Vec<String> = stderr.lock().unwrap().iter().cloned().collect();
            let status = child.try_wait().ok().flatten();
            let mut msg = what;
            if !tail.is_empty() {
                msg = format!("{msg}: {}", tail.join("; "));
            } else if let Some(s) = status {
                msg = format!("{msg} ({s})");
            }
            msg
        };

        stdin.write_all(self.script().as_bytes()).await.ok();
        stdin.flush().await.ok();
        let mut line = String::new();
        let hello = loop {
            line.clear();
            let n = stdout.read_line(&mut line).await.unwrap_or(0);
            if n == 0 {
                // Give stderr a moment to say why.
                let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
                let msg = failed(&mut child, format!("could not start leech on {}", self.host));
                return Err(if retryable_ssh_failure(&msg) {
                    Lost(msg).into()
                } else {
                    anyhow::anyhow!(msg)
                });
            }
            let l = line.trim_end();
            if let Some(rest) = l.strip_prefix(HELLO) {
                break rest.split_whitespace().map(str::to_string).collect::<Vec<_>>();
            }
            if let Some(rest) = l.strip_prefix("LEECH-MISSING") {
                let mut it = rest.split_whitespace();
                let (os, arch) = (it.next().unwrap_or("?"), it.next().unwrap_or("?"));
                let gzip = it.next() == Some("gzip");
                if self.remote_leech.is_some() {
                    bail!("{} cannot run leech at the path given", self.host);
                }
                let (bytes, from) = crate::install::binary_for(rust_os(os), rust_arch(arch), note)
                    .await
                    .with_context(|| format!("leech is not installed on {} ({os} {arch})", self.host))?;
                let payload = if gzip {
                    tokio::task::spawn_blocking(move || crate::install::gzip(&bytes)).await??
                } else {
                    bytes
                };
                note(format!(
                    "installing leech on {} ({}, {from})",
                    self.host,
                    crate::units::bytes(payload.len() as u64)
                ));
                stdin.write_all(format!("{}\n", payload.len()).as_bytes()).await?;
                stdin.write_all(&payload).await?;
                stdin.flush().await?;
                continue;
            }
            if l.starts_with("LEECH-FAILED") {
                bail!(
                    "{}",
                    failed(
                        &mut child,
                        format!(
                            "could not install leech on {} (is ~/.cache mounted noexec, or the binary linked against a different libc?)",
                            self.host
                        )
                    )
                );
            }
            // Anything else is a login banner or noise from a shell profile.
        };
        let (protocol, version) = (
            hello.first().map_or("", String::as_str),
            hello.get(1).map_or("", String::as_str),
        );
        if protocol != PROTOCOL {
            bail!(
                "{} runs leech {version}, which speaks {protocol}; this one speaks {PROTOCOL}",
                self.host
            );
        }

        let inner = Arc::new(Shared {
            host: self.host.clone(),
            pending: Mutex::new(Pending::default()),
            closed: CancellationToken::new(),
        });
        {
            let (inner, stderr) = (inner.clone(), stderr.clone());
            tokio::spawn(async move {
                let mut line = String::new();
                loop {
                    line.clear();
                    match stdout.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    let Ok(msg) = serde_json::from_str::<ServerMsg>(&line) else {
                        continue;
                    };
                    if let Some(e) = msg.event {
                        let _ = events.send(e);
                    }
                    if let Some(id) = msg.id {
                        let tx = inner.pending.lock().unwrap().calls.remove(&id);
                        if let Some(tx) = tx {
                            let _ = tx.send(match msg.err {
                                Some(e) => Err(e),
                                None => Ok(msg.ok.unwrap_or(Value::Null)),
                            });
                        }
                    }
                }
                // Give stderr a moment to say why.
                tokio::time::sleep(Duration::from_millis(200)).await;
                let why = stderr.lock().unwrap().back().cloned();
                let mut p = inner.pending.lock().unwrap();
                p.closed = Some(why.unwrap_or_else(|| "the connection closed".into()));
                p.calls.clear();
                inner.closed.cancel();
            });
        }
        let stdin = Arc::new(tokio::sync::Mutex::new(Some(stdin)));
        {
            // A blank line now and then tells the host this end is still
            // there: `leech serve` gives up on a silent control channel.
            let (stdin, closed) = (stdin.clone(), inner.closed.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(crate::proto::HEARTBEAT);
                loop {
                    tokio::select! {
                        _ = closed.cancelled() => break,
                        _ = tick.tick() => {}
                    }
                    let mut guard = stdin.lock().await;
                    let Some(s) = guard.as_mut() else { break };
                    if s.write_all(b"\n").await.is_err() || s.flush().await.is_err() {
                        break;
                    }
                }
            });
        }
        Ok(Remote {
            inner,
            stdin,
            child: Mutex::new(child),
            next: AtomicU64::new(1),
        })
    }
}

fn retryable_ssh_failure(msg: &str) -> bool {
    [
        "timed out",
        "Connection reset",
        "Connection refused",
        "Connection closed",
        "Broken pipe",
        "Network is unreachable",
        "No route to host",
        "Temporary failure in name resolution",
    ]
    .iter()
    .any(|s| msg.contains(s))
}

fn rust_os(uname: &str) -> &str {
    match uname {
        "Linux" => "linux",
        "Darwin" => "macos",
        "FreeBSD" => "freebsd",
        "OpenBSD" => "openbsd",
        "NetBSD" => "netbsd",
        other => other,
    }
}

fn rust_arch(machine: &str) -> &str {
    match machine {
        "x86_64" | "amd64" => "x86_64",
        "aarch64" | "arm64" => "aarch64",
        "armv7l" | "armv6l" => "arm",
        "i386" | "i686" => "x86",
        other => other,
    }
}

#[derive(Default)]
struct Pending {
    calls: HashMap<u64, oneshot::Sender<Result<Value, String>>>,
    /// Why the connection closed, once it has.
    closed: Option<String>,
}

struct Shared {
    host: String,
    pending: Mutex<Pending>,
    closed: CancellationToken,
}

/// `leech serve` running on a host.
pub struct Remote {
    inner: Arc<Shared>,
    stdin: Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    child: Mutex<Child>,
    next: AtomicU64,
}

impl Remote {
    fn lost(&self, why: &str) -> anyhow::Error {
        Lost(format!("lost the connection to {}: {why}", self.inner.host)).into()
    }

    pub async fn call(&self, req: Request) -> anyhow::Result<Value> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut p = self.inner.pending.lock().unwrap();
            if let Some(why) = &p.closed {
                return Err(self.lost(why));
            }
            p.calls.insert(id, tx);
        }
        let mut line = serde_json::to_vec(&ClientMsg { id, req })?;
        line.push(b'\n');
        let written = {
            let mut stdin = self.stdin.lock().await;
            match stdin.as_mut() {
                Some(s) => s.write_all(&line).await.and(s.flush().await),
                None => Err(std::io::ErrorKind::BrokenPipe.into()),
            }
        };
        if let Err(e) = written {
            self.inner.pending.lock().unwrap().calls.remove(&id);
            return Err(self.lost(&e.to_string()));
        }
        match rx.await {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(anyhow::anyhow!(e)),
            Err(_) => {
                let why = self.inner.pending.lock().unwrap().closed.clone();
                Err(self.lost(why.as_deref().unwrap_or("the connection closed")))
            }
        }
    }

    /// Resolves once the connection is gone.
    pub async fn closed(&self) -> anyhow::Error {
        self.inner.closed.cancelled().await;
        let why = self.inner.pending.lock().unwrap().closed.clone();
        self.lost(why.as_deref().unwrap_or("the connection closed"))
    }

    /// Ends the session: the far end stops when its stdin closes.
    pub async fn close(&self) {
        self.stdin.lock().await.take();
        let wait = async {
            loop {
                if !matches!(self.child.lock().unwrap().try_wait(), Ok(None)) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(3), wait).await.is_err() {
            let _ = self.child.lock().unwrap().start_kill();
        }
    }
}

/// One side of a transfer, here or over SSH, answering the same requests.
pub enum Endpoint {
    Local(Worker),
    Remote(Remote),
}

impl Endpoint {
    pub async fn call(&self, req: Request) -> anyhow::Result<Value> {
        match self {
            Endpoint::Local(w) => w.handle(req).await,
            Endpoint::Remote(r) => r.call(req).await,
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, req: Request) -> anyhow::Result<T> {
        Ok(serde_json::from_value(self.call(req).await?)?)
    }

    /// Resolves if the connection to a host is lost; never for a local one.
    pub async fn lost(&self) -> anyhow::Error {
        match self {
            Endpoint::Local(_) => std::future::pending().await,
            Endpoint::Remote(r) => r.closed().await,
        }
    }

    /// Stops any transfer and, for a host, closes the connection.
    pub async fn close(&self) {
        match self {
            Endpoint::Local(w) => w.stop().await,
            Endpoint::Remote(r) => {
                let _ = tokio::time::timeout(Duration::from_secs(5), r.call(Request::Stop)).await;
                r.close().await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_script_is_one_line() {
        let s = Ssh::new(&[], "box", None).script();
        assert_eq!(s.matches('\n').count(), 1);
        assert!(s.ends_with('\n'));
        let s = Ssh::new(&[], "box", Some("/opt/my leech".into())).script();
        assert!(s.contains("'/opt/my leech'"));
    }

    #[test]
    fn tunnels_through_the_same_command() {
        let s = Ssh::new(&["ssh".into(), "-p".into(), "2222".into()], "me@box", None);
        assert!(s.is_ssh());
        assert_eq!(
            s.tunnel_argv(),
            [
                "ssh",
                "-p",
                "2222",
                "-o",
                "ExitOnForwardFailure=yes",
                "-W",
                "{host}:{port}",
                "me@box"
            ]
        );
    }
}
