//! leech copies files between machines the way rsync does, but moves the
//! data as a private BitTorrent transfer over several connections, with SSH
//! only carrying the negotiation.

mod checklist;
mod complete;
mod edges;
mod filter;
mod hashcache;
mod install;
mod location;
mod net;
mod pick;
mod plan;
mod proto;
mod public;
mod recv;
mod remote;
mod routes;
mod send;
mod serve;
mod sync;
mod ui;
mod units;
mod watch;
mod worker;

use std::collections::HashSet;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, CommandFactory, Parser, Subcommand};
use clap_complete::engine::ArgValueCompleter;
use leech_backend::Kind;
use tokio::sync::mpsc;

use crate::location::Location;
use crate::proto::{ListEntry, Request};
use crate::remote::{Endpoint, Ssh};
use crate::sync::Outcome;
use crate::ui::{Style, Ui};
use crate::worker::Worker;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// rsync's exit status for a partial transfer.
const PARTIAL: u8 = 23;
/// rsync's exit status when interrupted.
const INTERRUPTED: u8 = 20;

/// Copies files between machines over BitTorrent, negotiated over SSH.
///
/// A location is a local path or host:path, as with rsync. A source
/// directory named with a trailing slash has its contents copied; without
/// one, the directory itself is copied into the destination.
#[derive(Parser)]
#[command(
    name = "leech",
    version,
    args_conflicts_with_subcommands = true,
    subcommand_negates_reqs = true,
    after_help = "Completions: source <(COMPLETE=bash leech), or COMPLETE=zsh / fish / elvish / powershell."
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Cmd>,
    #[command(flatten)]
    copy: CopyArgs,
}

#[derive(Args)]
struct CopyArgs {
    /// What to copy: a path, or host:path.
    #[arg(required = true, value_name = "SRC", add = ArgValueCompleter::new(complete::location))]
    src: Option<String>,
    /// Where to copy it.
    #[arg(required = true, value_name = "DST", add = ArgValueCompleter::new(complete::location))]
    dst: Option<String>,
    /// Delete files in the destination that are not in the source.
    #[arg(long)]
    delete: bool,
    /// Show what would change without changing anything.
    #[arg(short = 'n', long)]
    dry_run: bool,
    /// Compare file contents, not size and modification time. Only pieces
    /// that differ are sent.
    #[arg(short = 'c', long)]
    checksum: bool,
    /// Leave out paths matching PATTERN (rsync style; may be repeated).
    #[arg(long, value_name = "PATTERN")]
    exclude: Vec<String>,
    /// Copy only the files chosen from a list on a terminal. With PATTERN
    /// (rsync style, as --exclude; may be repeated) the matches are listed,
    /// all ticked, and without a terminal all are taken. Without a PATTERN,
    /// every file is listed and none is ticked; put a bare --pick last.
    /// With --delete, nothing outside the pick is deleted.
    #[arg(long, value_name = "PATTERN", num_args = 0..=1, default_missing_value = "")]
    pick: Vec<String>,
    /// After copying, keep watching the source, here or on the host, and
    /// copy again whenever it changes, until interrupted. With --delete,
    /// removals are carried over too.
    #[arg(short = 'w', long, conflicts_with = "dry_run")]
    watch: bool,
    /// Give up after N fresh starts in a row that moved no data. A start
    /// is needed only when the host session is gone (the host restarted,
    /// say); a dropped connection is reconnected without one. By default
    /// leech keeps trying until interrupted.
    #[arg(long, value_name = "N")]
    retries: Option<u32>,
    #[command(flatten)]
    net: NetArgs,
    #[command(flatten)]
    out: OutputArgs,
    /// rsync's -a, -r and -z, accepted out of habit: leech always copies
    /// recursively and keeps times, permissions and symlinks.
    #[arg(short = 'a', hide = true, action = clap::ArgAction::Count)]
    archive: u8,
    #[arg(short = 'r', hide = true, action = clap::ArgAction::Count)]
    recursive: u8,
    #[arg(short = 'z', hide = true, action = clap::ArgAction::Count)]
    compress: u8,
}

#[derive(Args)]
struct NetArgs {
    /// Connections to open to the other side.
    #[arg(long, default_value_t = 4, value_name = "N")]
    connections: usize,
    /// Send data without TLS. It is still checked against the piece hashes.
    #[arg(long)]
    no_tls: bool,
    /// Make data connections through a proxy: socks5://host:port or
    /// http://host:port.
    #[arg(long, env = "LEECH_PROXY", value_name = "URL")]
    proxy: Option<String>,
    /// Carry data inside SSH instead of connecting to the host directly.
    #[arg(long)]
    tunnel: bool,
    /// The remote shell, with its options.
    #[arg(
        short = 'e',
        long = "rsh",
        env = "LEECH_RSH",
        default_value = "ssh",
        value_name = "COMMAND"
    )]
    rsh: String,
    /// The port the host listens on for data (default: any free port).
    #[arg(long, default_value_t = 0)]
    port: u16,
    /// Connect to the host's data port at this address instead of the one
    /// SSH uses.
    #[arg(long, value_name = "ADDRESS")]
    connect: Option<String>,
    /// Where leech is on the host, if it should not be looked for (or
    /// installed).
    #[arg(long, value_name = "PATH")]
    remote_leech: Option<String>,
    /// Hold the data, sent and received together, to RATE: bytes a second
    /// like 2M or 500k, or bits like 20mbit. Kind to a shared link.
    #[arg(long, value_name = "RATE", value_parser = units::parse_rate)]
    limit: Option<u64>,
    /// Remove a leech installed on the host when done, rather than keeping
    /// it in the host's cache for next time.
    #[arg(long)]
    no_keep: bool,
    /// Warn after this many seconds without data. A stalled transfer is
    /// waited out, as connections are reopened, not abandoned.
    #[arg(long, default_value_t = 120, value_name = "SECONDS")]
    stall: u64,
}

#[derive(Args)]
struct OutputArgs {
    /// Print one JSON object per line on stdout instead of progress.
    #[arg(long)]
    json: bool,
    /// Print nothing but errors.
    #[arg(short, long, conflicts_with = "verbose")]
    quiet: bool,
    /// List each file as it completes.
    #[arg(short, long)]
    verbose: bool,
}

#[derive(Args)]
struct SwarmArgs {
    /// The port to accept peers on (default: any free port).
    #[arg(long, default_value_t = 0)]
    port: u16,
    /// Leave the DHT out: peers come only from the magnet link and the
    /// command line.
    #[arg(long)]
    no_dht: bool,
    /// Hold the data, sent and received together, to RATE: bytes a second
    /// like 2M or 500k, or bits like 20mbit. Kind to a shared link.
    #[arg(long, value_name = "RATE", value_parser = units::parse_rate)]
    limit: Option<u64>,
}

impl SwarmArgs {
    fn swarming(&self) -> public::Swarming {
        public::Swarming {
            port: self.port,
            dht: !self.no_dht,
            limit: self.limit,
        }
    }
}

#[derive(Subcommand)]
enum Cmd {
    /// List a directory, here or on a host.
    Ls {
        #[arg(default_value = ".", add = ArgValueCompleter::new(complete::location))]
        location: String,
        /// Print JSON.
        #[arg(long)]
        json: bool,
        #[arg(
            short = 'e',
            long = "rsh",
            env = "LEECH_RSH",
            default_value = "ssh",
            value_name = "COMMAND"
        )]
        rsh: String,
        #[arg(long, value_name = "PATH")]
        remote_leech: Option<String>,
    },
    /// Share a file or directory as a public torrent: prints its magnet link,
    /// then seeds until interrupted.
    Share {
        /// The file or directory to share.
        #[arg(value_name = "PATH", add = ArgValueCompleter::new(complete::local_path))]
        path: String,
        /// Leave out paths matching PATTERN (rsync style; may be repeated).
        #[arg(long, value_name = "PATTERN")]
        exclude: Vec<String>,
        /// Put ADDRESS (a host or IP address others reach this machine at,
        /// optionally with a port) in the magnet link, so it works without
        /// the DHT. May be repeated.
        #[arg(long, value_name = "ADDRESS")]
        addr: Vec<String>,
        /// Also write the torrent to FILE.
        #[arg(long, value_name = "FILE")]
        torrent: Option<std::path::PathBuf>,
        #[command(flatten)]
        swarm: SwarmArgs,
        #[command(flatten)]
        out: OutputArgs,
    },
    /// Fetch a public torrent into a directory.
    Get {
        /// A magnet link, an info hash, or a .torrent file.
        #[arg(value_name = "SOURCE", add = ArgValueCompleter::new(complete::local_path))]
        source: String,
        /// The directory to put it in.
        #[arg(default_value = ".", value_name = "DIR", add = ArgValueCompleter::new(complete::local_path))]
        dest: String,
        /// Fetch from the peer at ADDRESS (host:port). May be repeated.
        #[arg(long, value_name = "ADDRESS")]
        peer: Vec<String>,
        /// Keep sharing it once complete, until interrupted.
        #[arg(long)]
        seed: bool,
        /// Fetch only the files chosen from a list on a terminal. With
        /// PATTERN (rsync style; may be repeated), matched below the
        /// torrent's top directory, the matches are listed, all ticked, and
        /// without a terminal all are taken. Without a PATTERN, every file
        /// is listed and none is ticked; put a bare --pick last.
        #[arg(long, value_name = "PATTERN", num_args = 0..=1, default_missing_value = "")]
        pick: Vec<String>,
        /// Connect to peers through a proxy: socks5://host:port or
        /// http://host:port. Nothing listens for peers then.
        #[arg(long, env = "LEECH_PROXY", value_name = "URL")]
        proxy: Option<String>,
        #[command(flatten)]
        swarm: SwarmArgs,
        #[command(flatten)]
        out: OutputArgs,
    },
    /// The far end of a transfer, started over SSH.
    #[command(hide = true)]
    /// Print the shell code that sets up completion:
    /// `source <(leech completions zsh)`.
    Completions {
        #[arg(value_parser = ["bash", "zsh", "fish", "elvish", "powershell"])]
        shell: String,
    },
    Serve {
        /// Speak the control protocol on stdin and stdout.
        #[arg(long)]
        stdio: bool,
        /// Print the protocol version and exit.
        #[arg(long)]
        protocol: bool,
        /// Delete this executable once started (for a copy sent for one
        /// run).
        #[arg(long, hide = true)]
        unlink: bool,
        /// Serve the session with this id, which outlives the connection,
        /// starting it if need be.
        #[arg(long, hide = true, value_name = "ID")]
        session: Option<String>,
        /// With --session: only reach a session already running.
        #[arg(long, hide = true, requires = "session")]
        attach: bool,
    },
}

fn main() -> ExitCode {
    // The shell code calls `leech` through PATH rather than this file's
    // path, so a saved copy keeps working after an upgrade moves it.
    clap_complete::CompleteEnv::with_factory(Cli::command)
        .completer("leech")
        .complete();
    let cli = Cli::parse();
    // A session is forked off before any thread exists.
    #[cfg(unix)]
    if let Some(Cmd::Serve {
        session: Some(id),
        attach,
        unlink,
        ..
    }) = &cli.command
    {
        return match serve::session(id, *attach, *unlink) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("leech serve: {e:#}");
                ExitCode::FAILURE
            }
        };
    }
    let serving = matches!(cli.command, Some(Cmd::Serve { .. }));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_env("LEECH_LOG")
                .unwrap_or_else(|_| (if serving { "warn" } else { "error" }).into()),
        )
        .init();
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("leech: {e}");
            return ExitCode::FAILURE;
        }
    };
    let code = runtime.block_on(run(cli));
    // Tasks still winding down (a peer connection timing out, say) are not
    // waited for.
    runtime.shutdown_timeout(Duration::from_millis(100));
    code
}

fn completions(shell: &str) -> anyhow::Result<ExitCode> {
    let shells = clap_complete::env::Shells::builtins();
    let sh = shells
        .completer(shell)
        .ok_or_else(|| anyhow::anyhow!("no completion for {shell}"))?;
    let mut buf = Vec::new();
    sh.write_registration("COMPLETE", "leech", "leech", "leech", &mut buf)?;
    let mut code = String::from_utf8(buf)?;
    if shell == "zsh" {
        code = autoloadable(&code);
    }
    std::io::Write::write_all(&mut std::io::stdout().lock(), code.as_bytes())?;
    Ok(ExitCode::SUCCESS)
}

/// zsh code that also works as a completion file on `fpath`: autoloaded
/// by the first tab, it completes at once instead of only registering
/// itself for the next one.
fn autoloadable(code: &str) -> String {
    const REGISTER: &str = "compdef _clap_dynamic_completer_leech leech";
    code.replacen(
        REGISTER,
        "if [[ $zsh_eval_context[-1] == loadautofunc ]]; then\n    \
         _clap_dynamic_completer_leech \"$@\"\nelse\n    \
         compdef _clap_dynamic_completer_leech leech\nfi",
        1,
    )
}

async fn run(cli: Cli) -> ExitCode {
    let result = match cli.command {
        Some(Cmd::Completions { shell }) => completions(&shell),
        Some(Cmd::Serve {
            stdio,
            protocol,
            unlink,
            ..
        }) => {
            if protocol {
                println!("{}", proto::PROTOCOL);
                Ok(ExitCode::SUCCESS)
            } else if stdio {
                serve::stdio(unlink).await.map(|()| ExitCode::SUCCESS)
            } else {
                Err(anyhow::anyhow!("leech serve needs --stdio"))
            }
        }
        Some(Cmd::Ls {
            location,
            json,
            rsh,
            remote_leech,
        }) => ls(&location, json, &rsh, remote_leech)
            .await
            .map(|()| ExitCode::SUCCESS),
        Some(Cmd::Share {
            path,
            exclude,
            addr,
            torrent,
            swarm,
            out,
        }) => {
            let opts = public::ShareOptions {
                path,
                exclude,
                addrs: addr,
                torrent_file: torrent,
                swarm: swarm.swarming(),
            };
            return public_command(&out, ("share", "shared"), async |report, _, stop| {
                public::share(&opts, &report, stop).await
            })
            .await;
        }
        Some(Cmd::Get {
            source,
            dest,
            peer,
            seed,
            pick,
            proxy,
            swarm,
            out,
        }) => {
            let pick = match picking(&pick, Style::pick(out.json, out.quiet)) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("leech: {e:#}");
                    return ExitCode::FAILURE;
                }
            };
            let opts = public::GetOptions {
                source,
                dest,
                peers: peer,
                proxy,
                seed,
                pick,
                swarm: swarm.swarming(),
            };
            return public_command(&out, ("get", "got"), async |report, chooser, stop| {
                public::get(&opts, &report, chooser, stop).await
            })
            .await;
        }
        None => return copy(cli.copy).await,
    };
    result.unwrap_or_else(|e| {
        eprintln!("leech: {e:#}");
        ExitCode::FAILURE
    })
}

/// `--pick`'s patterns, if any were given. A bare `--pick` is refused
/// before anything starts where no checklist can be shown in `style`.
fn picking(patterns: &[String], style: Style) -> anyhow::Result<Option<std::sync::Arc<pick::Pick>>> {
    if patterns.is_empty() {
        return Ok(None);
    }
    let pick = pick::Pick::new(patterns)?;
    anyhow::ensure!(
        !pick.bare() || ui::can_choose(style),
        "--pick without a pattern needs a terminal to choose on"
    );
    Ok(Some(std::sync::Arc::new(pick)))
}

fn rsh_argv(rsh: &str) -> anyhow::Result<Vec<String>> {
    let argv = shell_words::split(rsh).map_err(|e| anyhow::anyhow!("bad remote shell {rsh:?}: {e}"))?;
    anyhow::ensure!(!argv.is_empty(), "the remote shell command is empty");
    Ok(argv)
}

async fn copy(a: CopyArgs) -> ExitCode {
    let style = Style::pick(a.out.json, a.out.quiet);
    let fail = |e: anyhow::Error| {
        if style == Style::Json {
            println!("{}", serde_json::json!({"type": "error", "error": format!("{e:#}")}));
        } else {
            eprintln!("leech: {e:#}");
        }
        ExitCode::FAILURE
    };
    let rsh = match rsh_argv(&a.net.rsh) {
        Ok(r) => r,
        Err(e) => return fail(e),
    };
    let pick = match picking(&a.pick, style) {
        Ok(p) => p,
        Err(e) => return fail(e),
    };
    let src = Location::parse(a.src.as_deref().unwrap_or_default());
    let dst = Location::parse(a.dst.as_deref().unwrap_or_default());
    let mut opts = sync::Options {
        pick,
        chooser: None,
        delete: a.delete,
        checksum: a.checksum,
        dry_run: a.dry_run,
        exclude: a.exclude,
        connections: a.net.connections,
        tls: !a.net.no_tls,
        proxy: a.net.proxy,
        tunnel: a.net.tunnel,
        rsh,
        port: a.net.port,
        connect: a.net.connect,
        remote_leech: a.net.remote_leech,
        keep_remote: !a.net.no_keep,
        limit: a.net.limit,
        retries: a.retries,
        stall: Duration::from_secs(a.net.stall.max(5)),
        watch: false,
    };
    if a.watch {
        return watching(&src, &dst, &opts, style, a.out.verbose)
            .await
            .unwrap_or_else(fail);
    }
    let ui = Ui::start(style, a.out.verbose);
    opts.chooser = ui.chooser();
    let result = tokio::select! {
        r = sync::run(&src, &dst, &opts, ui.reporter()) => Some(r),
        _ = stop_requested() => None,
    };
    let shown = ui.finish().await;
    match result {
        None => finish(Err(public::Interrupted.into()), style, &shown, ("send", "sent")),
        Some(r) => finish(r, style, &shown, ("send", "sent")),
    }
}

/// `--watch`: copies, then again after each change to the source, until
/// interrupted. The source's end watches it, and the connections to a host
/// stay open between copies. A copy that fails is reported and watching
/// carries on; one that leaves no connection because the host could not be
/// reached is tried again after a while. A signal, a cancelled pick,
/// another run taking over, or an error that can never recover (a missing
/// source, two hosts, a host that refuses this end for good) ends it.
async fn watching(
    src: &Location,
    dst: &Location,
    opts: &sync::Options,
    style: Style,
    verbose: bool,
) -> anyhow::Result<ExitCode> {
    let mut opts = opts.clone();
    opts.watch = true;
    // Notes about a host's connection come between copies as well as
    // during them: they go to whichever display is current.
    let current: std::sync::Arc<std::sync::Mutex<sync::Reporter>> =
        std::sync::Arc::new(std::sync::Mutex::new(std::sync::Arc::new(|_| {})));
    let report: sync::Reporter = {
        let current = current.clone();
        std::sync::Arc::new(move |r| {
            let to = current.lock().unwrap().clone();
            to(r)
        })
    };
    // One signal handler for the whole watch: a signal that comes while a
    // display is being cleared or a host told to stop is not lost.
    let stop = tokio_util::sync::CancellationToken::new();
    let on_signal = {
        let stop = stop.clone();
        // Listening from now on, so that no signal falls between two waits.
        let mut signals = Signals::new();
        tokio::spawn(async move {
            signals.recv().await;
            stop.cancel();
            // A second signal while the host is told to stop does not
            // wait for it.
            signals.recv().await;
            eprintln!("leech: interrupted");
            std::process::exit(i32::from(INTERRUPTED));
        })
    };
    let verbs = ("send", "sent");
    let mut link = None;
    // Seconds to wait before trying again without a link.
    let mut wait = 0u64;
    let mut ui = Ui::start(style, verbose);
    let code = loop {
        *current.lock().unwrap() = ui.reporter();
        opts.chooser = ui.chooser();
        let result = tokio::select! {
            r = sync::cycle(&mut link, src, dst, &opts, &report) => Some(r),
            () = stop.cancelled() => None,
        };
        let shown = ui.finish().await;
        let Some(result) = result else {
            break ExitCode::SUCCESS;
        };
        // A failure that leaves no link is waited out only when it is about
        // reaching the host; a copy that can never work ends the watch.
        let fatal = result
            .as_ref()
            .is_err_and(|e| pick::cancelled(e) || remote::taken(e) || (link.is_none() && !sync::retryable(e)));
        let code = finish(result, style, &shown, verbs);
        if fatal || stop.is_cancelled() {
            break code;
        }
        if link.is_none() {
            // The host is away (restarting, say): a watch is meant to
            // outlast that, so it tries again for as long as it is left
            // running.
            wait = (wait * 2).clamp(2, 60);
            ui = Ui::start(style, verbose);
            *current.lock().unwrap() = ui.reporter();
            report(sync::Report::Note {
                message: format!("trying again in {wait}s"),
            });
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(wait)) => continue,
                () = stop.cancelled() => {
                    ui.finish().await;
                    break ExitCode::SUCCESS;
                }
            }
        }
        wait = 0;
        if style == Style::Tty {
            eprintln!("watching {src} for changes (ctrl-c to stop)");
        }
        ui = Ui::start(style, verbose);
        *current.lock().unwrap() = ui.reporter();
        let Some(l) = link.as_mut() else { continue };
        let woke = tokio::select! {
            r = l.changed(&report) => Some(r),
            () = stop.cancelled() => None,
        };
        match woke {
            None => {
                ui.finish().await;
                break ExitCode::SUCCESS;
            }
            Some(Ok(())) => {}
            Some(Err(e)) if remote::taken(&e) => {
                let shown = ui.finish().await;
                break finish(Err(e), style, &shown, verbs);
            }
            // The next copy connects again.
            Some(Err(e)) => {
                report(sync::Report::Warning {
                    message: format!("{e:#}"),
                });
                sync::close(&mut link).await;
            }
        }
    };
    *current.lock().unwrap() = std::sync::Arc::new(|_| {});
    sync::close(&mut link).await;
    on_signal.abort();
    Ok(code)
}

/// Runs `share` or `get` with progress shown as `out` says, stopping it on
/// ctrl-c.
async fn public_command(
    out: &OutputArgs,
    verbs: (&str, &str),
    run: impl AsyncFnOnce(
        sync::Reporter,
        Option<pick::Chooser>,
        tokio_util::sync::CancellationToken,
    ) -> anyhow::Result<Outcome>,
) -> ExitCode {
    let style = Style::pick(out.json, out.quiet);
    let ui = Ui::start(style, out.verbose);
    let stop = tokio_util::sync::CancellationToken::new();
    let on_signal = {
        let stop = stop.clone();
        tokio::spawn(async move {
            stop_requested().await;
            stop.cancel();
        })
    };
    let result = run(ui.reporter(), ui.chooser(), stop).await;
    on_signal.abort();
    let shown = ui.finish().await;
    finish(result, style, &shown, verbs)
}

/// Waits for ctrl-c, or on Unix for SIGTERM or SIGHUP as well, so that a
/// leech stopped by a service manager or a closed terminal ends the way an
/// interrupted one does, taking its ssh connections with it.
async fn stop_requested() {
    Signals::new().recv().await;
}

/// The signals that stop leech, listened for from the moment this is made
/// for as many waits as it is used for.
struct Signals {
    #[cfg(unix)]
    unix: Option<[tokio::signal::unix::Signal; 3]>,
}

impl Signals {
    fn new() -> Signals {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            let all = || -> std::io::Result<_> {
                Ok([
                    signal(SignalKind::interrupt())?,
                    signal(SignalKind::terminate())?,
                    signal(SignalKind::hangup())?,
                ])
            };
            Signals { unix: all().ok() }
        }
        #[cfg(not(unix))]
        Signals {}
    }

    async fn recv(&mut self) {
        #[cfg(unix)]
        if let Some([int, term, hup]) = self.unix.as_mut() {
            tokio::select! {
                _ = int.recv() => {}
                _ = term.recv() => {}
                _ = hup.recv() => {}
            }
            return;
        }
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Prints how a command went and picks its exit status.
fn finish(result: anyhow::Result<Outcome>, style: Style, shown: &HashSet<String>, verbs: (&str, &str)) -> ExitCode {
    match result {
        Err(e) if e.is::<public::Interrupted>() => {
            eprintln!("leech: interrupted; run the same command again to resume");
            ExitCode::from(INTERRUPTED)
        }
        Err(e) if pick::cancelled(&e) => {
            eprintln!("leech: nothing picked");
            ExitCode::from(INTERRUPTED)
        }
        Err(e) => {
            if style == Style::Json {
                println!("{}", serde_json::json!({"type": "error", "error": format!("{e:#}")}));
            } else {
                eprintln!("leech: {e:#}");
            }
            ExitCode::FAILURE
        }
        Ok(o) => {
            if style == Style::Json {
                let mut v = serde_json::to_value(&o).unwrap_or_default();
                v["type"] = "done".into();
                println!("{v}");
            } else {
                print_outcome(&o, shown, style == Style::Quiet, verbs);
            }
            if o.complete() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(PARTIAL)
            }
        }
    }
}

fn plural(n: u64, one: &str) -> String {
    if n == 1 {
        format!("1 {one}")
    } else {
        format!("{n} {one}s")
    }
}

fn print_outcome(o: &Outcome, shown: &HashSet<String>, quiet: bool, (verb, done): (&str, &str)) {
    for (path, why) in &o.failed {
        if !shown.contains(path) {
            eprintln!("failed: {path}: {why}");
        }
    }
    for e in &o.errors {
        eprintln!("error: {e}");
    }
    if quiet {
        return;
    }
    let mut parts = Vec::new();
    if o.dry_run {
        parts.push(format!(
            "would {verb} {} ({})",
            plural(o.files, "file"),
            units::bytes(o.bytes)
        ));
        if o.deleted > 0 {
            parts.push(format!("would delete {}", o.deleted));
        }
    } else if verb == "share" {
        parts.push(format!(
            "shared {} ({}) for {}",
            plural(o.files, "file"),
            units::bytes(o.bytes),
            units::seconds(o.seconds)
        ));
    } else if o.files == 0 {
        parts.push(format!("nothing to {verb}"));
    } else {
        let rate = if o.seconds >= 1.0 {
            format!(" at {}", units::rate((o.downloaded as f64 / o.seconds) as u64))
        } else {
            String::new()
        };
        parts.push(format!(
            "{done} {} ({}) in {}",
            plural(o.files, "file"),
            units::bytes(o.bytes),
            units::seconds(o.seconds)
        ));
        if o.downloaded != o.bytes {
            parts.push(format!("{} over the network{rate}", units::bytes(o.downloaded)));
        } else {
            parts.last_mut().expect("pushed above").push_str(&rate);
        }
    }
    if !o.dry_run && o.deleted > 0 {
        parts.push(format!("deleted {}", o.deleted));
    }
    if o.uploaded > 0 {
        parts.push(format!("{} uploaded", units::bytes(o.uploaded)));
    }
    if o.unchanged > 0 {
        parts.push(format!("{} unchanged", o.unchanged));
    }
    if !o.failed.is_empty() {
        parts.push(format!("{} failed", o.failed.len()));
    }
    if o.attempts > 1 {
        parts.push(format!("{} attempts", o.attempts));
    }
    eprintln!("{}", parts.join(", "));
}

/// Days since 1970 as a proleptic Gregorian date (Howard Hinnant's
/// `civil_from_days`).
fn civil(secs: i64) -> String {
    let (days, rem) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}", rem / 3600, rem % 3600 / 60)
}

async fn ls(location: &str, json: bool, rsh: &str, remote_leech: Option<String>) -> anyhow::Result<()> {
    let loc = Location::parse(location);
    let (tx, _rx) = mpsc::unbounded_channel();
    let ep = match &loc {
        Location::Local(_) => Endpoint::Local(Worker::new(tx)?),
        Location::Remote { host, .. } => Endpoint::Remote(
            Ssh::new(&rsh_argv(rsh)?, host, remote_leech)
                .connect(tx, std::sync::Arc::new(|m| eprintln!("{m}")), None)
                .await?,
        ),
    };
    let entries: anyhow::Result<Vec<ListEntry>> = ep
        .get(Request::List {
            path: loc.path().to_string(),
        })
        .await;
    ep.close().await;
    let entries = entries?;
    if json {
        println!("{}", serde_json::to_string(&entries)?);
        return Ok(());
    }
    for e in entries {
        let (k, suffix) = match e.kind {
            Kind::Dir => ('d', "/"),
            Kind::Symlink => ('l', "@"),
            Kind::File => ('-', ""),
            Kind::Other => ('?', ""),
        };
        let size = if e.kind == Kind::File {
            units::bytes(e.size)
        } else {
            String::new()
        };
        println!("{k} {size:>9}  {}  {}{suffix}", civil(e.mtime.secs), e.name);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates() {
        assert_eq!(civil(0), "1970-01-01 00:00");
        assert_eq!(civil(951_782_400), "2000-02-29 00:00");
        assert_eq!(civil(1_767_225_600 + 3_723), "2026-01-01 01:02");
        assert_eq!(civil(-86_400), "1969-12-31 00:00");
    }

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }
}
