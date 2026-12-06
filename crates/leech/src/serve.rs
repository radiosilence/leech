//! `leech serve --stdio`: the far end of a transfer, speaking the control
//! protocol on stdin and stdout.
//!
//! Plain, it stops whatever it was doing when stdin closes, or stays silent
//! for [`silence`] (the other end sends a heartbeat more often than that).
//! It sends heartbeats of its own, so the other end can tell a live
//! connection from a stuck one.
//!
//! With `--session ID` (Unix), the work happens in a session process
//! detached from SSH, reached over a socket in the cache directory (or
//! `/tmp/leech-UID` where that path would be too long for a socket), and
//! what SSH runs only relays stdio to it. When the connection drops, only
//! the relay ends: the session keeps its transfer going, peers reconnect to
//! it as they can, and the other end attaches again with `--attach` when it
//! is back, however long that takes up to [`LINGER`]. `Bye` ends a session,
//! as does SIGTERM, SIGHUP or SIGINT; either way it removes its files.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::proto::{ClientMsg, HELLO, PROTOCOL, Request, ServerMsg, heartbeat, silence};
use crate::worker::Worker;

/// How long a session waits for the other end to come back before it
/// stops.
pub const LINGER: Duration = Duration::from_secs(24 * 60 * 60);

/// Replies kept for requests the other end may send again after
/// reattaching.
const KEPT_REPLIES: usize = 1024;

/// The first line written, before any protocol message.
pub fn hello_line() -> String {
    format!(
        "{HELLO} {PROTOCOL} {} {} {}",
        env!("CARGO_PKG_VERSION"),
        std::env::consts::OS,
        std::env::consts::ARCH
    )
}

/// `name` in seconds from the environment, for tests, else `default`.
fn secs_from_env(name: &str, default: Duration) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .map_or(default, Duration::from_secs)
}

fn unlink_self() {
    // A binary sent for this run alone is removed now: running processes
    // keep it open, and nothing is left however they end.
    if let Ok(exe) = std::env::current_exe() {
        let _ = std::fs::remove_file(exe);
    }
}

/// Writes `out` to `w` as JSON lines, batching whatever is ready, until
/// every sender is gone.
async fn write_loop(mut w: impl AsyncWrite + Unpin, mut out: mpsc::UnboundedReceiver<ServerMsg>) -> anyhow::Result<()> {
    let mut buf = Vec::new();
    while let Some(first) = out.recv().await {
        serde_json::to_writer(&mut buf, &first)?;
        buf.push(b'\n');
        while buf.len() < 1 << 16 {
            let Ok(next) = out.try_recv() else { break };
            serde_json::to_writer(&mut buf, &next)?;
            buf.push(b'\n');
        }
        w.write_all(&buf).await?;
        w.flush().await?;
        buf.clear();
    }
    Ok(())
}

fn answer(id: u64, r: anyhow::Result<serde_json::Value>) -> ServerMsg {
    match r {
        Ok(v) => ServerMsg {
            id: Some(id),
            ok: Some(v),
            ..ServerMsg::default()
        },
        Err(e) => ServerMsg {
            id: Some(id),
            err: Some(format!("{e:#}")),
            ..ServerMsg::default()
        },
    }
}

fn bad_request(line: &str, e: serde_json::Error) -> ServerMsg {
    let id = serde_json::from_str::<serde_json::Value>(line)
        .ok()
        .and_then(|v| v.get("id")?.as_u64());
    ServerMsg {
        id,
        err: Some(format!("bad request: {e}")),
        ..ServerMsg::default()
    }
}

/// Serves one connection on stdio, ending with it.
pub async fn stdio(unlink: bool) -> anyhow::Result<()> {
    if unlink {
        unlink_self();
    }
    let (events_tx, mut events) = mpsc::unbounded_channel();
    let worker = Arc::new(Worker::new(events_tx)?);
    let (out_tx, out) = mpsc::unbounded_channel::<ServerMsg>();
    {
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            while let Some(e) = events.recv().await {
                let _ = out_tx.send(ServerMsg {
                    event: Some(e),
                    ..ServerMsg::default()
                });
            }
        });
    }
    {
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(heartbeat());
            loop {
                tick.tick().await;
                if out_tx.send(ServerMsg::default()).is_err() {
                    break;
                }
            }
        });
    }
    let mut stdout = tokio::io::stdout();
    stdout.write_all(format!("{}\n", hello_line()).as_bytes()).await?;
    stdout.flush().await?;
    let writer = tokio::spawn(write_loop(stdout, out));

    let silence = silence();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        let line = match tokio::time::timeout(silence, lines.next_line()).await {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => break,
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => {
                eprintln!(
                    "leech serve: no word from the other end for {}s; stopping",
                    silence.as_secs()
                );
                break;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let msg: ClientMsg = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                let _ = out_tx.send(bad_request(&line, e));
                continue;
            }
        };
        let (worker, out) = (worker.clone(), out_tx.clone());
        tokio::spawn(async move {
            let _ = out.send(answer(msg.id, worker.handle(msg.req).await));
        });
    }
    worker.stop().await;
    drop(out_tx);
    writer.abort();
    Ok(())
}

#[cfg(unix)]
pub use session::run as session;

#[cfg(unix)]
mod session {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::path::{Path, PathBuf};

    use anyhow::{Context, bail};
    use tokio::sync::watch;
    use tokio_util::sync::CancellationToken;

    use super::*;

    /// The longest socket path every Unix takes (macOS allows 104 bytes).
    const SOCKET_PATH_MAX: usize = 100;

    /// Where sessions keep their sockets: the cache directory, or when a
    /// socket path there would be too long, a private directory in /tmp,
    /// as tmux does.
    fn dir() -> anyhow::Result<PathBuf> {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let cached = crate::hashcache::cache_dir().map(|d| d.join("sessions"));
        let d = match cached {
            // A slash, a session id of up to 32 bytes, and ".sock".
            Some(d) if d.as_os_str().len() + 38 <= SOCKET_PATH_MAX => d,
            _ => PathBuf::from(format!("/tmp/leech-{}", unsafe { libc::getuid() })),
        };
        std::fs::create_dir_all(&d).with_context(|| format!("creating {}", d.display()))?;
        let _ = std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700));
        let meta = std::fs::metadata(&d)?;
        if meta.uid() != unsafe { libc::getuid() } || meta.mode() & 0o077 != 0 {
            bail!("{} is not private to this user", d.display());
        }
        Ok(d)
    }

    /// Runs `leech serve --stdio --session ID`: relays stdio to the
    /// session, starting it first unless `attach` (which reports a session
    /// that is gone instead). Called before any thread is started, so the
    /// session can be forked off.
    pub fn run(id: &str, attach: bool, unlink: bool) -> anyhow::Result<()> {
        if id.is_empty() || id.len() > 32 || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
            bail!("bad session id {id:?}");
        }
        let dir = dir()?;
        let sock = dir.join(format!("{id}.sock"));
        if let Ok(s) = UnixStream::connect(&sock) {
            if unlink {
                unlink_self();
            }
            return relay(s);
        }
        sweep(&dir);
        if attach {
            let taken = dir.join(format!("{id}.taken"));
            if std::fs::remove_file(&taken).is_ok() {
                println!("LEECH-TAKEN");
            } else {
                println!("LEECH-NOSESSION");
            }
            return Ok(());
        }
        let _ = std::fs::remove_file(&sock);
        let listener = UnixListener::bind(&sock).with_context(|| format!("listening on {}", sock.display()))?;
        start(listener, &dir, id)?;
        if unlink {
            unlink_self();
        }
        relay(UnixStream::connect(&sock).context("reaching the session just started")?)
    }

    /// The files a session keeps beside its socket.
    const FILES: [&str; 4] = ["sock", "log", "root", "key"];

    fn remove_files(dir: &Path, id: &str) {
        for ext in FILES {
            let _ = std::fs::remove_file(dir.join(format!("{id}.{ext}")));
        }
    }

    /// Removes the files of sessions that ended without doing so themselves,
    /// killed outright or by a reboot: their sockets refuse connections. A
    /// socket less than a minute old is left, in case its session is still
    /// starting. Marks left by [`claim`] go once nobody can come back for
    /// them.
    fn sweep(dir: &Path) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for e in entries.flatten() {
            let path = e.path();
            let Some(id) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            let older = |than| {
                e.metadata()
                    .and_then(|m| m.modified())
                    .is_ok_and(|t| t.elapsed().is_ok_and(|age| age > than))
            };
            if path.extension().is_some_and(|x| x == "taken") && older(LINGER) {
                let _ = std::fs::remove_file(&path);
            }
            let old = older(Duration::from_secs(60));
            if path.extension().is_some_and(|x| x == "sock")
                && old
                && UnixStream::connect(&path).is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionRefused)
            {
                remove_files(dir, id);
            }
        }
    }

    /// Forks off the session process, detached from SSH, serving on
    /// `listener` (bound beforehand, so the relay can connect at once).
    fn start(listener: UnixListener, dir: &Path, id: &str) -> anyhow::Result<()> {
        let log = dir.join(format!("{id}.log"));
        // SAFETY: no other thread exists yet, so the child is a complete
        // copy of this process.
        match unsafe { libc::fork() } {
            -1 => bail!("fork failed: {}", std::io::Error::last_os_error()),
            0 => {
                unsafe { libc::setsid() };
                if unsafe { libc::fork() } != 0 {
                    unsafe { libc::_exit(0) };
                }
                detach_stdio(&log);
                let code = match daemon_main(listener, dir, id) {
                    Ok(()) => 0,
                    Err(e) => {
                        eprintln!("leech session: {e:#}");
                        1
                    }
                };
                remove_files(dir, id);
                unsafe { libc::_exit(code) };
            }
            pid => {
                let mut status = 0;
                unsafe { libc::waitpid(pid, &mut status, 0) };
                drop(listener);
                Ok(())
            }
        }
    }

    /// Points stdin and stdout at /dev/null and stderr at `log`, so the
    /// session holds nothing of the SSH connection open.
    fn detach_stdio(log: &Path) {
        use std::os::fd::AsRawFd;
        let null = std::fs::OpenOptions::new().read(true).write(true).open("/dev/null");
        let err = std::fs::OpenOptions::new().create(true).append(true).open(log);
        if let Ok(null) = &null {
            unsafe {
                libc::dup2(null.as_raw_fd(), 0);
                libc::dup2(null.as_raw_fd(), 1);
            }
        }
        if let Ok(err) = err.as_ref().or(null.as_ref()) {
            unsafe { libc::dup2(err.as_raw_fd(), 2) };
        }
    }

    fn daemon_main(listener: UnixListener, dir: &Path, id: &str) -> anyhow::Result<()> {
        listener.set_nonblocking(true)?;
        let runtime = tokio::runtime::Runtime::new()?;
        let linger = secs_from_env("LEECH_LINGER", LINGER);
        let r = runtime.block_on(async {
            let listener = tokio::net::UnixListener::from_std(listener)?;
            daemon(listener, dir, id, linger, silence()).await
        });
        let _ = std::fs::remove_file(dir.join(format!("{id}.sock")));
        runtime.shutdown_timeout(Duration::from_millis(100));
        r
    }

    struct Daemon {
        /// Where sessions keep their files, and this one's id.
        dir: PathBuf,
        id: String,
        worker: Arc<Worker>,
        /// The attached connection, by number, and where its messages go.
        current: Mutex<Option<(u64, mpsc::UnboundedSender<ServerMsg>)>>,
        /// Requests running (`None`) or answered, by id.
        replies: Mutex<BTreeMap<u64, Option<ServerMsg>>>,
        attached: watch::Sender<bool>,
        bye: CancellationToken,
    }

    impl Daemon {
        fn send(&self, m: ServerMsg) {
            if let Some((_, tx)) = &*self.current.lock().unwrap() {
                let _ = tx.send(m);
            }
        }

        fn handle(self: &Arc<Self>, line: &str) {
            let msg: ClientMsg = match serde_json::from_str(line) {
                Ok(m) => m,
                Err(e) => return self.send(bad_request(line, e)),
            };
            if matches!(msg.req, Request::Bye) {
                self.send(answer(msg.id, Ok(serde_json::Value::Null)));
                self.bye.cancel();
                return;
            }
            {
                let mut replies = self.replies.lock().unwrap();
                match replies.get(&msg.id) {
                    // Sent again after reattaching: answered already, or
                    // still running and answered when done.
                    Some(Some(done)) => return self.send(done.clone()),
                    Some(None) => return,
                    None => {
                        replies.insert(msg.id, None);
                    }
                }
            }
            let d = self.clone();
            tokio::spawn(async move {
                if let Request::Receive { root, .. } = &msg.req {
                    let root = crate::worker::expand(root);
                    let root = root.canonicalize().unwrap_or(root).display().to_string();
                    let (dir, id) = (d.dir.clone(), d.id.clone());
                    let _ = tokio::task::spawn_blocking(move || claim(&dir, &id, "root", &root)).await;
                }
                let reply = match msg.req {
                    Request::Claim { key } => {
                        let (dir, id) = (d.dir.clone(), d.id.clone());
                        let _ = tokio::task::spawn_blocking(move || claim(&dir, &id, "key", &key)).await;
                        answer(msg.id, Ok(serde_json::Value::Null))
                    }
                    req => answer(msg.id, d.worker.handle(req).await),
                };
                {
                    let mut replies = d.replies.lock().unwrap();
                    replies.insert(msg.id, Some(reply.clone()));
                    // The oldest answered go; one still running (a
                    // `changed` waiting for a change) stays.
                    while replies.len() > KEPT_REPLIES {
                        let Some(old) = replies.iter().find(|(_, r)| r.is_some()).map(|(id, _)| *id) else {
                            break;
                        };
                        replies.remove(&old);
                    }
                }
                d.send(reply);
            });
        }

        /// Makes `stream` the attached connection, dropping any other.
        fn attach(self: &Arc<Self>, number: u64, stream: tokio::net::UnixStream, silence: Duration) {
            let (read, write) = stream.into_split();
            let (tx, rx) = mpsc::unbounded_channel();
            *self.current.lock().unwrap() = Some((number, tx));
            self.attached.send_replace(true);
            tokio::spawn(async move {
                let _ = write_loop(write, rx).await;
            });
            let d = self.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(heartbeat());
                loop {
                    tick.tick().await;
                    match &*d.current.lock().unwrap() {
                        Some((n, tx)) if *n == number && tx.send(ServerMsg::default()).is_ok() => {}
                        _ => break,
                    }
                }
            });
            let d = self.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(read).lines();
                while let Ok(Ok(Some(line))) = tokio::time::timeout(silence, lines.next_line()).await {
                    if !line.trim().is_empty() {
                        d.handle(&line);
                    }
                }
                // Gone or silent: detach, unless another has taken over.
                let mut current = d.current.lock().unwrap();
                if current.as_ref().is_some_and(|(n, _)| *n == number) {
                    *current = None;
                    d.attached.send_replace(false);
                }
            });
        }
    }

    /// Records `value` as this session's `kind` (`root`, where it receives;
    /// `key`, which run it is), first ending any other session with the
    /// same: one left waiting by a run that was interrupted, say. Two
    /// sessions writing the same part files would spoil each other's work,
    /// and one serving a run that has been started again is waiting for
    /// nobody; the newest wins. The session ended is marked as taken over,
    /// so that a run still using it stops when it tries to reattach rather
    /// than starting again and taking it back.
    fn claim(dir: &Path, id: &str, kind: &str, value: &str) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let path = e.path();
                let Some(other) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if other == id
                    || path.extension().is_none_or(|x| x != kind)
                    || std::fs::read_to_string(&path).ok().as_deref() != Some(value)
                {
                    continue;
                }
                match UnixStream::connect(dir.join(format!("{other}.sock"))) {
                    Ok(mut s) => {
                        let _ = std::fs::write(dir.join(format!("{other}.taken")), "");
                        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = s.write_all(b"{\"id\":0,\"op\":\"bye\"}\n");
                        // It closes the connection as it stops.
                        let _ = std::io::copy(&mut s, &mut std::io::sink());
                        let _ = std::fs::remove_file(&path);
                    }
                    // Killed before it could clean up: nobody to tell.
                    Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => remove_files(dir, other),
                    Err(_) => {
                        let _ = std::fs::remove_file(&path);
                    }
                }
            }
        }
        let _ = std::fs::write(dir.join(format!("{id}.{kind}")), value);
    }

    async fn daemon(
        listener: tokio::net::UnixListener,
        dir: &Path,
        id: &str,
        linger: Duration,
        silence: Duration,
    ) -> anyhow::Result<()> {
        let (events_tx, mut events) = mpsc::unbounded_channel();
        let d = Arc::new(Daemon {
            dir: dir.to_path_buf(),
            id: id.to_string(),
            worker: Arc::new(Worker::new(events_tx)?),
            current: Mutex::new(None),
            replies: Mutex::new(BTreeMap::new()),
            attached: watch::Sender::new(false),
            bye: CancellationToken::new(),
        });
        {
            // Events while nobody is attached are dropped: progress is a
            // snapshot, and the outcome is in the replies.
            let d = d.clone();
            tokio::spawn(async move {
                while let Some(e) = events.recv().await {
                    d.send(ServerMsg {
                        event: Some(e),
                        ..ServerMsg::default()
                    });
                }
            });
        }
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        let mut hup = signal(SignalKind::hangup())?;
        let mut int = signal(SignalKind::interrupt())?;
        let mut attached = d.attached.subscribe();
        let mut number = 0;
        loop {
            let detached = !*attached.borrow_and_update();
            tokio::select! {
                r = listener.accept() => {
                    let (stream, _) = r?;
                    number += 1;
                    d.attach(number, stream, silence);
                }
                _ = tokio::time::sleep(linger), if detached => {
                    eprintln!("leech session: nobody came back for {}s; stopping", linger.as_secs());
                    break;
                }
                _ = attached.changed() => {}
                _ = term.recv() => break,
                _ = hup.recv() => break,
                _ = int.recv() => break,
                _ = d.bye.cancelled() => {
                    // Let the answer to Bye go out.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    break;
                }
            }
        }
        d.worker.stop().await;
        Ok(())
    }

    /// Copies stdin to the session and the session to stdout, after the
    /// hello line, until the session closes the connection.
    fn relay(stream: UnixStream) -> anyhow::Result<()> {
        let mut out = std::io::stdout().lock();
        writeln!(out, "{}", hello_line())?;
        out.flush()?;
        let mut up = stream.try_clone()?;
        std::thread::spawn(move || {
            let mut stdin = std::io::stdin().lock();
            let mut buf = [0u8; 1 << 16];
            loop {
                match stdin.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if up.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                }
            }
            let _ = up.shutdown(std::net::Shutdown::Write);
        });
        let mut down = stream;
        let mut buf = [0u8; 1 << 16];
        loop {
            match down.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if out.write_all(&buf[..n]).and_then(|()| out.flush()).is_err() {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
