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
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
        self.tunnel_argv_to("{host}:{port}")
    }

    /// As [`Ssh::tunnel_argv`], to `target` as seen from the host whatever
    /// peer is dialled.
    pub fn tunnel_argv_to(&self, target: &str) -> Vec<String> {
        let mut argv = self.rsh.clone();
        argv.extend(
            ["-o", "ExitOnForwardFailure=yes", "-W", target, &self.host]
                .iter()
                .map(|s| s.to_string()),
        );
        argv
    }

    fn script(&self, args: &str) -> String {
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
                 exec \"$d/leech-{version}\" serve --stdio{args}; }}; rm -f \"$t\"; echo LEECH-FAILED"
            )
        } else {
            format!(
                "t=$(mktemp \"${{TMPDIR:-/tmp}}/leech.XXXXXX\") && head -c \"$n\" | $z > \"$t\" && chmod 755 \"$t\" \
                 && \"$t\" serve --protocol >/dev/null 2>&1 && {{ \"$t\" serve --stdio --unlink{args}; rm -f \"$t\"; exit; }}; \
                 rm -f \"$t\"; echo LEECH-FAILED"
            )
        };
        format!(
            "d=\"${{XDG_CACHE_HOME:-$HOME/.cache}}/leech/bin\"; \
             for c in {candidates}; do \
             if command -v \"$c\" >/dev/null 2>&1 && [ \"$(\"$c\" serve --protocol 2>/dev/null)\" = {PROTOCOL} ]; \
             then exec \"$c\" serve --stdio{args}; fi; done; \
             if command -v gzip >/dev/null 2>&1; then g=gzip z=\"gzip -dc\"; else g=plain z=cat; fi; \
             echo \"LEECH-MISSING $(uname -s) $(uname -m) $g\"; read n; {install}\n"
        )
    }

    /// Starts `leech serve --stdio` with `args` on the host, installing
    /// leech there first if need be. `note` hears what is going on.
    async fn open(&self, args: &str, note: &(dyn Fn(String) + Sync)) -> anyhow::Result<Conn> {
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

        stdin.write_all(self.script(args).as_bytes()).await.ok();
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
            if l.starts_with("LEECH-NOSESSION") {
                return Err(Gone(format!("the session on {} has ended", self.host)).into());
            }
            if l.starts_with("LEECH-TAKEN") {
                return Err(Taken(format!(
                    "another run of this copy took over the session on {}",
                    self.host
                ))
                .into());
            }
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

        Ok(Conn {
            stdin,
            stdout,
            child,
            stderr,
        })
    }

    /// Starts `leech serve` on the host. With a `session` id, the host keeps
    /// the session going if the connection drops, and this end reconnects
    /// to it, for as long as it takes, sending again whatever was waiting
    /// for an answer; without, a dropped connection ends it.
    pub async fn connect(
        &self,
        events: mpsc::UnboundedSender<Event>,
        note: Note,
        session: Option<String>,
    ) -> anyhow::Result<Remote> {
        let args = session.as_ref().map_or(String::new(), |id| format!(" --session {id}"));
        let conn = self.open(&args, &*note).await?;
        let inner = Arc::new(Shared {
            host: self.host.clone(),
            pending: Mutex::new(Pending::default()),
            closed: CancellationToken::new(),
            closing: CancellationToken::new(),
            reconnects: tokio::sync::watch::Sender::new(0),
        });
        let writer = Arc::new(tokio::sync::Mutex::new(Some(conn.stdin)));
        let child = Arc::new(Mutex::new(Some(conn.child)));
        tokio::spawn(supervise(Supervisor {
            ssh: self.clone(),
            session: session.clone(),
            inner: inner.clone(),
            writer: writer.clone(),
            child: child.clone(),
            events,
            note,
            stdout: conn.stdout,
            stderr: conn.stderr,
        }));
        {
            // A blank line now and then tells the host this end is still
            // there: `leech serve` gives up on a silent control channel.
            let (writer, closed) = (writer.clone(), inner.closed.clone());
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(crate::proto::heartbeat());
                loop {
                    tokio::select! {
                        _ = closed.cancelled() => break,
                        _ = tick.tick() => {}
                    }
                    let mut guard = writer.lock().await;
                    if let Some(s) = guard.as_mut()
                        && (s.write_all(b"\n").await.is_err() || s.flush().await.is_err())
                    {
                        guard.take();
                    }
                }
            });
        }
        Ok(Remote {
            inner,
            writer,
            child,
            next: AtomicU64::new(1),
            session,
            stop_owed: AtomicBool::new(false),
        })
    }
}

/// Where progress notes go.
pub type Note = Arc<dyn Fn(String) + Send + Sync>;

/// The session on the host has ended, so there is nothing to reconnect to.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Gone(String);

/// Another run claimed the session on the host, which then ended: starting
/// again would only take it back.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Taken(String);

/// Whether `e` says another run took the session over.
pub fn taken(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Taken>())
}

/// A started `leech serve`, past its hello line.
struct Conn {
    stdin: ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
    child: Child,
    /// The last lines it wrote to stderr.
    stderr: Arc<Mutex<VecDeque<String>>>,
}

struct Supervisor {
    ssh: Ssh,
    session: Option<String>,
    inner: Arc<Shared>,
    writer: Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    child: Arc<Mutex<Option<Child>>>,
    events: mpsc::UnboundedSender<Event>,
    note: Note,
    stdout: BufReader<tokio::process::ChildStdout>,
    stderr: Arc<Mutex<VecDeque<String>>>,
}

/// Reads what the host sends; when the connection drops in a session,
/// reconnects and sends again what is waiting for an answer. A connection
/// the host has said nothing on for [`crate::proto::silence`] counts as
/// dropped, its ssh killed: the host sends heartbeats, so that is an ssh
/// that is stuck rather than a host that is busy. A reconnection that has
/// not reached the host within the same time is killed and tried again.
async fn supervise(mut s: Supervisor) {
    let silence = crate::proto::silence();
    loop {
        let mut line = String::new();
        let mut silent = false;
        loop {
            line.clear();
            match tokio::time::timeout(silence, s.stdout.read_line(&mut line)).await {
                Ok(Ok(0) | Err(_)) => break,
                Ok(Ok(_)) => {}
                Err(_) => {
                    silent = true;
                    break;
                }
            }
            let Ok(msg) = serde_json::from_str::<ServerMsg>(&line) else {
                continue;
            };
            if let Some(e) = msg.event {
                let _ = s.events.send(e);
            }
            if let Some(id) = msg.id {
                let call = s.inner.pending.lock().unwrap().calls.remove(&id);
                if let Some((tx, _)) = call {
                    let _ = tx.send(match msg.err {
                        Some(e) => Err(e),
                        None => Ok(msg.ok.unwrap_or(Value::Null)),
                    });
                }
            }
        }
        // Give stderr a moment to say why.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let why = if silent {
            format!("no word from the host for {}s", silence.as_secs())
        } else {
            s.stderr
                .lock()
                .unwrap()
                .back()
                .cloned()
                .unwrap_or_else(|| "the connection closed".into())
        };
        s.writer.lock().await.take();
        s.child.lock().unwrap().take();
        let Some(id) = s.session.clone().filter(|_| !s.inner.closing.is_cancelled()) else {
            return s.inner.close(why);
        };
        (s.note)(format!("lost the connection to {} ({why}); reconnecting", s.ssh.host));
        let args = format!(" --session {id} --attach");
        let mut failures = 0u32;
        let mut last = String::new();
        let conn = loop {
            let wait = Duration::from_secs((1u64 << failures.min(5)).min(30));
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = s.inner.closing.cancelled() => return s.inner.close(why),
            }
            let quiet: Note = Arc::new(|_| {});
            // ssh's own timeouts leave gaps (a name lookup that hangs, a
            // connection that opens and then says nothing): an attempt that
            // has not reached the host in time is killed and made again.
            let opened = match tokio::time::timeout(silence, s.ssh.open(&args, &*quiet)).await {
                Ok(r) => r,
                Err(_) => Err(Lost(format!("no answer from {} within {}s", s.ssh.host, silence.as_secs())).into()),
            };
            match opened {
                Ok(conn) => break conn,
                Err(e) if e.is::<Gone>() => return s.inner.close(e.to_string()),
                Err(e) if e.is::<Taken>() => {
                    s.inner.pending.lock().unwrap().taken = true;
                    return s.inner.close(e.to_string());
                }
                Err(e) => {
                    failures += 1;
                    let msg = format!("{e:#}");
                    if msg != last {
                        (s.note)(format!("still cannot reach {}: {msg}; trying again", s.ssh.host));
                        last = msg;
                    }
                }
            }
        };
        {
            // Held until the new connection is in place: a call made
            // meanwhile is either among those sent again or waits to send
            // itself, never neither.
            let mut writer = s.writer.lock().await;
            let resend: Vec<Vec<u8>> = {
                let p = s.inner.pending.lock().unwrap();
                let mut calls: Vec<_> = p.calls.iter().map(|(id, (_, line))| (*id, line.clone())).collect();
                calls.sort_by_key(|(id, _)| *id);
                calls.into_iter().map(|(_, line)| line).collect()
            };
            let mut stdin = conn.stdin;
            for line in resend {
                if stdin.write_all(&line).await.is_err() {
                    break;
                }
            }
            let _ = stdin.flush().await;
            *writer = Some(stdin);
        }
        *s.child.lock().unwrap() = Some(conn.child);
        s.stdout = conn.stdout;
        s.stderr = conn.stderr;
        (s.note)(format!("reconnected to {}", s.ssh.host));
        s.inner.reconnects.send_modify(|n| *n += 1);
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

/// Where a call's answer goes.
type Answer = oneshot::Sender<Result<Value, String>>;

#[derive(Default)]
struct Pending {
    /// Calls waiting for an answer, and what was sent, to send again
    /// after reconnecting.
    calls: HashMap<u64, (Answer, Vec<u8>)>,
    /// Why the connection closed, once it has for good.
    closed: Option<String>,
    /// It closed because another run took the session over: not worth
    /// starting again.
    taken: bool,
}

struct Shared {
    host: String,
    pending: Mutex<Pending>,
    /// Cancelled once the connection is gone for good.
    closed: CancellationToken,
    /// Cancelled when this end is finishing: a drop is not reconnected.
    closing: CancellationToken,
    /// Reconnections made so far.
    reconnects: tokio::sync::watch::Sender<u64>,
}

impl Shared {
    fn close(&self, why: String) {
        let mut p = self.pending.lock().unwrap();
        p.closed = Some(why);
        p.calls.clear();
        self.closed.cancel();
    }
}

/// Removes a call from those waiting for an answer when it is dropped,
/// answered or not.
struct Forget<'a> {
    inner: &'a Shared,
    id: u64,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        self.inner.pending.lock().unwrap().calls.remove(&self.id);
    }
}

/// `leech serve` running on a host.
pub struct Remote {
    inner: Arc<Shared>,
    /// Where requests go; `None` while reconnecting.
    writer: Arc<tokio::sync::Mutex<Option<ChildStdin>>>,
    child: Arc<Mutex<Option<Child>>>,
    next: AtomicU64,
    session: Option<String>,
    /// The last `stop` was given up on before the host answered it.
    stop_owed: AtomicBool,
}

impl Remote {
    fn lost(&self, why: &str) -> anyhow::Error {
        if self.inner.pending.lock().unwrap().taken {
            return Taken(why.to_string()).into();
        }
        Lost(format!("lost the connection to {}: {why}", self.inner.host)).into()
    }

    pub async fn call(&self, req: Request) -> anyhow::Result<Value> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let mut line = serde_json::to_vec(&ClientMsg { id, req })?;
        line.push(b'\n');
        let closed = {
            let mut p = self.inner.pending.lock().unwrap();
            if p.closed.is_none() {
                p.calls.insert(id, (tx, line.clone()));
            }
            p.closed.clone()
        };
        if let Some(why) = closed {
            return Err(self.lost(&why));
        }
        // A call given up on (a timeout, a select that went another way) is
        // not sent again after reconnecting: sent late, a `stop` meant for
        // one copy would end the next.
        let _forget = Forget { inner: &self.inner, id };
        let written = {
            let mut w = self.writer.lock().await;
            match w.as_mut() {
                Some(s) => s.write_all(&line).await.and(s.flush().await),
                None => Err(std::io::ErrorKind::BrokenPipe.into()),
            }
        };
        // In a session, a call that could not be sent goes out again once
        // reconnected.
        if let Err(e) = written
            && self.session.is_none()
        {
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

    /// Changes each time the connection is made again after a drop.
    pub fn reconnects(&self) -> tokio::sync::watch::Receiver<u64> {
        self.inner.reconnects.subscribe()
    }

    /// Resolves once the connection is gone for good.
    pub async fn closed(&self) -> anyhow::Error {
        self.inner.closed.cancelled().await;
        let why = self.inner.pending.lock().unwrap().closed.clone();
        self.lost(why.as_deref().unwrap_or("the connection closed"))
    }

    /// Ends the session: a host session is told to stop, and a plain one
    /// stops when its stdin closes.
    pub async fn close(&self) {
        self.inner.closing.cancel();
        if self.session.is_some() && !self.inner.closed.is_cancelled() {
            let _ = tokio::time::timeout(Duration::from_secs(5), self.call(Request::Bye)).await;
        }
        self.writer.lock().await.take();
        let wait = async {
            loop {
                let done = match self.child.lock().unwrap().as_mut() {
                    Some(c) => !matches!(c.try_wait(), Ok(None)),
                    None => true,
                };
                if done {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        if tokio::time::timeout(Duration::from_secs(3), wait).await.is_err()
            && let Some(c) = self.child.lock().unwrap().as_mut()
        {
            let _ = c.start_kill();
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

    /// Stops any transfer, leaving the connection open for another.
    pub async fn stop(&self) {
        match self {
            Endpoint::Local(w) => w.stop().await,
            Endpoint::Remote(r) => {
                // Owed until answered, however this ends.
                r.stop_owed.store(true, Ordering::Relaxed);
                let stopped = tokio::time::timeout(Duration::from_secs(5), r.call(Request::Stop)).await;
                if matches!(stopped, Ok(Ok(_))) {
                    r.stop_owed.store(false, Ordering::Relaxed);
                }
            }
        }
    }

    /// Makes a stop that was given up on, waiting for the host to be
    /// reachable if need be: a call given up on is not sent again after
    /// reconnecting, and the next copy reuses the host's worker.
    pub async fn settle(&self) -> anyhow::Result<()> {
        if let Endpoint::Remote(r) = self
            && r.stop_owed.load(Ordering::Relaxed)
        {
            r.call(Request::Stop).await?;
            r.stop_owed.store(false, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Stops any transfer and, for a host, closes the connection, which
    /// stops the host's work by itself (`bye` to a session, or the end of
    /// its stdin).
    pub async fn close(&self) {
        match self {
            Endpoint::Local(w) => w.stop().await,
            Endpoint::Remote(r) => r.close().await,
        }
    }

    /// Whether the connection to a host is gone for good.
    pub fn is_closed(&self) -> bool {
        match self {
            Endpoint::Local(_) => false,
            Endpoint::Remote(r) => r.inner.closed.is_cancelled(),
        }
    }

    /// For a host, what changes each time the connection is made again.
    pub fn reconnects(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        match self {
            Endpoint::Local(_) => None,
            Endpoint::Remote(r) => Some(r.reconnects()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_script_is_one_line() {
        let s = Ssh::new(&[], "box", None).script("");
        assert_eq!(s.matches('\n').count(), 1);
        assert!(s.ends_with('\n'));
        let s = Ssh::new(&[], "box", Some("/opt/my leech".into())).script("");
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
