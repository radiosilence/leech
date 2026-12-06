//! Showing a sync's progress: a few redrawn lines on a terminal, plain lines
//! when stderr is not one, or one JSON object per line on stdout for
//! programs.

use std::collections::{HashSet, VecDeque};
use std::io::{IsTerminal, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crossterm::style::Stylize;
use crossterm::{cursor, queue, terminal};
use tokio::sync::{mpsc, oneshot};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::checklist;
use crate::pick::{Answer, Chooser, Item};
use crate::proto::{Event, Snapshot};
use crate::sync::{Change, Phase, Report, Reporter};
use crate::units;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Style {
    Tty,
    Plain,
    Json,
    Quiet,
}

impl Style {
    pub fn pick(json: bool, quiet: bool) -> Style {
        if json {
            Style::Json
        } else if quiet {
            Style::Quiet
        } else if std::io::stderr().is_terminal() {
            Style::Tty
        } else {
            Style::Plain
        }
    }
}

enum Msg {
    Report(Report),
    /// Show a checklist, holding the status lines back until it is done.
    Ask(Vec<Item>, oneshot::Sender<Answer>),
    Finish,
}

pub struct Ui {
    style: Style,
    /// Closes an open checklist.
    closing: Arc<AtomicBool>,
    tx: mpsc::UnboundedSender<Msg>,
    task: tokio::task::JoinHandle<HashSet<String>>,
}

impl Ui {
    pub fn start(style: Style, verbose: bool) -> Ui {
        let (tx, rx) = mpsc::unbounded_channel();
        let closing = Arc::new(AtomicBool::new(false));
        Ui {
            style,
            closing: closing.clone(),
            tx,
            task: tokio::spawn(View::new(style, verbose, closing).run(rx)),
        }
    }

    pub fn reporter(&self) -> Reporter {
        let tx = self.tx.clone();
        Arc::new(move |r| {
            let _ = tx.send(Msg::Report(r));
        })
    }

    /// Shows `--pick`'s checklist, when both stderr and stdin are a
    /// terminal.
    pub fn chooser(&self) -> Option<Chooser> {
        if self.style != Style::Tty || !std::io::stdin().is_terminal() {
            return None;
        }
        let tx = self.tx.clone();
        Some(Chooser(Arc::new(move |items| {
            let (reply, rx) = oneshot::channel();
            let _ = tx.send(Msg::Ask(items, reply));
            rx
        })))
    }

    /// Clears the display, returning the paths whose failure it showed.
    pub async fn finish(self) -> HashSet<String> {
        self.closing.store(true, Ordering::Relaxed);
        let _ = self.tx.send(Msg::Finish);
        self.task.await.unwrap_or_default()
    }
}

/// How fast a count is growing, over the last few seconds, for the rate
/// and time left of a phase that reports only how far it has got.
#[derive(Debug, Default)]
struct Pace {
    samples: VecDeque<(Instant, u64)>,
}

impl Pace {
    const WINDOW: Duration = Duration::from_secs(10);

    fn update(&mut self, now: Instant, done: u64) {
        // A count that goes back is a new run of the phase.
        if self.samples.back().is_some_and(|&(_, d)| done < d) {
            self.samples.clear();
        }
        self.samples.push_back((now, done));
        while self.samples.len() > 2 && self.samples.front().is_some_and(|&(t, _)| now - t > Self::WINDOW) {
            self.samples.pop_front();
        }
    }

    /// Bytes a second, once a second or more has been seen.
    fn rate(&self) -> Option<u64> {
        let (&(t0, d0), &(t1, d1)) = (self.samples.front()?, self.samples.back()?);
        let secs = (t1 - t0).as_secs_f64();
        (secs >= 1.0).then(|| ((d1 - d0) as f64 / secs) as u64)
    }

    /// `  88 MB/s  eta 28s`, or nothing until a rate is known.
    fn describe(&self, done: u64, total: u64) -> String {
        match self.rate() {
            Some(0) => format!("  {}  eta --", units::rate(0)),
            Some(rate) => format!(
                "  {}  eta {}",
                units::rate(rate),
                units::duration(total.saturating_sub(done) / rate)
            ),
            None => String::new(),
        }
    }
}

struct View {
    style: Style,
    closing: Arc<AtomicBool>,
    verbose: bool,
    phase: Option<Phase>,
    hashing: (u64, u64, u64),
    hash_pace: Pace,
    checking: (u64, u64),
    check_pace: Pace,
    snap: Snapshot,
    last_file: String,
    waiting: Option<String>,
    shown_failed: HashSet<String>,
    logs: Vec<String>,
    /// Output for stdout, held while stdout and the status lines share a
    /// terminal so the two do not tear each other.
    outs: Vec<String>,
    drawn: usize,
    last_plain: Instant,
    last_plain_line: String,
}

/// Cuts `s` to at most `width` columns.
pub(crate) fn fit(s: &str, width: usize) -> &str {
    if s.width() <= width {
        return s;
    }
    let mut w = 0;
    for (i, c) in s.char_indices() {
        w += c.width().unwrap_or(0);
        if w > width {
            return &s[..i];
        }
    }
    s
}

fn percent(done: u64, total: u64) -> u64 {
    done.saturating_mul(100).checked_div(total).unwrap_or(100)
}

/// Files in progress the terminal view lists.
const FILES_SHOWN: usize = 4;
/// Connections the terminal view lists.
const CONNS_SHOWN: usize = 4;

/// A status line: its label, how far along a bar it is, and the rest.
/// Detail lines (single files and connections) are left out of plain
/// output.
struct Status {
    label: &'static str,
    bar: Option<(u64, u64)>,
    rest: String,
    detail: bool,
}

impl Status {
    fn new(label: &'static str, bar: Option<(u64, u64)>, rest: String) -> Status {
        Status {
            label,
            bar,
            rest,
            detail: false,
        }
    }

    fn detail(bar: Option<(u64, u64)>, rest: String) -> Status {
        Status {
            label: "",
            bar,
            rest,
            detail: true,
        }
    }
}

/// Lines for the busiest files in progress, then a count of the rest.
fn file_lines(s: &Snapshot, lines: &mut Vec<Status>) {
    for f in s.active.iter().take(FILES_SHOWN) {
        lines.push(Status::detail(
            Some((f.done, f.size)),
            format!(
                "{} / {}  {}  {}",
                units::bytes(f.done),
                units::bytes(f.size),
                units::rate(f.rate),
                f.path
            ),
        ));
    }
    let more = s.files_active.saturating_sub(FILES_SHOWN as u64);
    if more > 0 {
        lines.push(Status::detail(None, format!("{more} more in progress")));
    }
}

/// Lines for the busiest connections, then a count of the rest.
/// Rows are kept within 80 columns: when every connection goes to the same
/// host, only its port is shown, and a rate only for a direction that moves.
fn conn_lines(s: &Snapshot, lines: &mut Vec<Status>) {
    let host = |a: &str| a.rsplit_once(':').map_or(a.to_string(), |(h, _)| h.to_string());
    let shared = s.peers.split_first().is_some_and(|(first, rest)| {
        let h = host(&first.addr);
        rest.iter().all(|p| host(&p.addr) == h)
    });
    for (i, p) in s.peers.iter().take(CONNS_SHOWN).enumerate() {
        let addr = match p.addr.rsplit_once(':') {
            Some((_, port)) if shared => format!(":{port}"),
            _ => p.addr.clone(),
        };
        let mut rest = format!("{addr}  {}", p.state());
        if p.rate_down > 0 {
            rest.push_str(&format!("  ↓ {}", units::rate(p.rate_down)));
        }
        if p.rate_up > 0 {
            rest.push_str(&format!("  ↑ {}", units::rate(p.rate_up)));
        }
        rest.push_str(&format!("  {}{}", p.route, if p.tls { " tls" } else { "" }));
        let mut line = Status::detail(None, rest);
        if i == 0 {
            line.label = "conns";
        }
        lines.push(line);
    }
    let more = (s.connections as usize).saturating_sub(CONNS_SHOWN.min(s.peers.len()));
    if more > 0 && !s.peers.is_empty() {
        lines.push(Status::detail(None, format!("{more} more")));
    }
}

impl View {
    fn new(style: Style, verbose: bool, closing: Arc<AtomicBool>) -> View {
        View {
            style,
            closing,
            verbose,
            phase: None,
            hashing: (0, 0, 0),
            hash_pace: Pace::default(),
            checking: (0, 0),
            check_pace: Pace::default(),
            snap: Snapshot::default(),
            last_file: String::new(),
            waiting: None,
            shown_failed: HashSet::new(),
            logs: Vec::new(),
            outs: Vec::new(),
            drawn: 0,
            last_plain: Instant::now(),
            last_plain_line: String::new(),
        }
    }

    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Msg>) -> HashSet<String> {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut dirty = false;
        loop {
            tokio::select! {
                m = rx.recv() => match m {
                    Some(Msg::Report(r)) => {
                        self.take(r);
                        dirty = true;
                    }
                    Some(Msg::Ask(items, reply)) => {
                        let _ = reply.send(self.ask(items).await);
                        dirty = true;
                    }
                    Some(Msg::Finish) | None => break,
                },
                _ = tick.tick(), if dirty => {
                    self.draw();
                    dirty = false;
                }
            }
        }
        self.phase = None;
        self.draw();
        self.shown_failed
    }

    /// Clears the status lines and shows the checklist in their place.
    async fn ask(&mut self, items: Vec<Item>) -> Answer {
        let phase = self.phase.take();
        self.draw_tty();
        self.phase = phase;
        let closing = self.closing.clone();
        let r = tokio::task::spawn_blocking(move || checklist::run(items, &closing)).await;
        Ok(r??)
    }

    fn log(&mut self, line: String) {
        match self.style {
            Style::Tty => self.logs.push(line),
            Style::Plain | Style::Quiet => eprintln!("{line}"),
            Style::Json => {}
        }
    }

    /// Prints `line` on stdout: output, not progress.
    fn print(&mut self, line: String) {
        if self.style == Style::Tty && std::io::stdout().is_terminal() {
            self.outs.push(line);
        } else {
            println!("{line}");
        }
    }

    fn warn(&mut self, message: &str) {
        let line = if self.style == Style::Tty {
            format!("{} {message}", "warning:".yellow())
        } else {
            format!("warning: {message}")
        };
        self.log(line);
    }

    fn take(&mut self, r: Report) {
        if self.style == Style::Json {
            if let Ok(line) = serde_json::to_string(&r) {
                println!("{line}");
            }
            return;
        }
        match r {
            Report::Phase { phase } => {
                self.phase = Some(phase);
                if self.style == Style::Plain && self.verbose {
                    eprintln!("{}", format!("{phase:?}").to_lowercase());
                }
            }
            Report::Planned {
                files,
                bytes,
                unchanged,
                deleted,
            } => {
                if self.verbose && self.style != Style::Quiet {
                    let mut line = format!("{files} files to send ({}), {unchanged} unchanged", units::bytes(bytes));
                    if deleted > 0 {
                        line.push_str(&format!(", {deleted} to delete"));
                    }
                    self.log(line);
                }
            }
            Report::Change { change, path, size } => {
                // A dry run's listing is its output.
                let what = match change {
                    Change::Send => "send",
                    Change::Delete => "delete",
                    Change::Mkdir => "mkdir",
                    Change::Symlink => "symlink",
                    Change::Empty => "empty",
                };
                let size = if change == Change::Send {
                    units::bytes(size)
                } else {
                    String::new()
                };
                self.print(format!("{what:<8} {size:>9}  {path}"));
            }
            Report::Event { event, .. } => match event {
                Event::Hashing {
                    done, total, cached, ..
                } => {
                    self.hashing = (done, total, cached);
                    self.hash_pace.update(Instant::now(), done);
                }
                Event::Checking { done, total } => {
                    self.checking = (done, total);
                    self.check_pace.update(Instant::now(), done);
                }
                Event::Progress(s) => {
                    if s.connections > 0 {
                        self.waiting = None;
                    }
                    self.snap = s;
                }
                Event::FileDone { path, size } => {
                    if self.verbose && self.style != Style::Quiet {
                        self.log(format!("{:>9}  {path}", units::bytes(size)));
                    }
                    self.last_file = path.to_string();
                }
                Event::FileFailed { path, error } => {
                    let line = if self.style == Style::Tty {
                        format!("{} {path}: {error}", "failed:".red())
                    } else {
                        format!("failed: {path}: {error}")
                    };
                    self.shown_failed.insert(path.to_string());
                    self.log(line);
                }
                Event::ConnectFailed { addr, error } => self.waiting = Some(format!("{addr}: {error}")),
                Event::Warning { message } => self.warn(&message),
                Event::Unreadable { .. } | Event::Peers { .. } => {}
            },
            Report::Note { message } => {
                if self.style != Style::Quiet {
                    let line = if self.style == Style::Tty {
                        format!("{}", message.dark_grey())
                    } else {
                        message
                    };
                    self.log(line);
                }
            }
            Report::Warning { message } => self.warn(&message),
            Report::Batch {
                batch,
                batches,
                files,
                bytes,
            } => {
                if self.verbose && self.style != Style::Quiet {
                    let line = format!(
                        "batch {} of {batches}: {files} files ({})",
                        batch + 1,
                        units::bytes(bytes)
                    );
                    self.log(line);
                }
            }
            Report::Shared { magnet, .. } => self.print(magnet),
            Report::Retry {
                attempt,
                retries,
                error,
                wait,
            } => {
                let left = match retries {
                    Some(n) => {
                        let left = n.saturating_sub(attempt) + 1;
                        format!(" ({left} {} left)", if left == 1 { "try" } else { "tries" })
                    }
                    None => String::new(),
                };
                self.warn(&format!("{error}; trying again in {wait}s{left}"));
            }
        }
    }

    /// The status lines for the current phase, without colour.
    fn status(&self) -> Vec<Status> {
        let Some(phase) = self.phase else {
            return Vec::new();
        };
        match phase {
            Phase::Connecting => vec![Status::new("connecting", None, String::new())],
            Phase::Scanning => vec![Status::new("scanning", None, String::new())],
            Phase::Hashing => vec![self.hashing_line()],
            Phase::Checking => {
                let (done, total) = self.checking;
                vec![Status::new(
                    "checking",
                    Some((done, total)),
                    format!(
                        "{} / {} already here{}",
                        units::bytes(done),
                        units::bytes(total),
                        self.check_pace.describe(done, total)
                    ),
                )]
            }
            Phase::Metadata => vec![Status::new(
                "metadata",
                None,
                "asking peers what the torrent holds".into(),
            )],
            Phase::Seeding => {
                let s = &self.snap;
                let mut lines = vec![Status::new(
                    "seeding",
                    None,
                    format!(
                        "{} {}  {} sent  {}",
                        s.connections,
                        if s.connections == 1 { "peer" } else { "peers" },
                        units::bytes(s.uploaded),
                        units::rate(s.upload_rate)
                    ),
                )];
                conn_lines(s, &mut lines);
                lines
            }
            Phase::Transferring | Phase::Downloading => {
                let s = &self.snap;
                let eta = match (s.total.saturating_sub(s.verified), s.rate) {
                    (0, _) => "0s".to_string(),
                    (_, 0) => "--".to_string(),
                    (left, rate) => units::duration(left / rate),
                };
                let mut lines = vec![
                    Status::new(
                        if phase == Phase::Downloading {
                            "getting"
                        } else {
                            "copying"
                        },
                        Some((s.verified, s.total)),
                        {
                            let mut rest = format!(
                                "{} / {}  {}  eta {eta}",
                                units::bytes(s.verified),
                                units::bytes(s.total),
                                units::rate(s.rate),
                            );
                            // The connection lines below count them on a
                            // terminal.
                            if self.style != Style::Tty || s.peers.is_empty() {
                                rest.push_str(&format!("  {} conn", s.connections));
                            }
                            rest
                        },
                    ),
                    Status::new(
                        "files",
                        None,
                        format!("{} / {}  {}", s.files_done, s.files_total, self.last_file),
                    ),
                ];
                // A copy sent in batches hashes the next while this one
                // is sent.
                if phase == Phase::Transferring && self.hashing.0 < self.hashing.1 {
                    lines.push(self.hashing_line());
                }
                file_lines(s, &mut lines);
                conn_lines(s, &mut lines);
                if s.connections == 0
                    && let Some(w) = &self.waiting
                {
                    lines.push(Status::new("waiting", None, w.clone()));
                }
                lines
            }
            Phase::Finishing => vec![Status::new("finishing", None, String::new())],
        }
    }

    fn hashing_line(&self) -> Status {
        let (done, total, cached) = self.hashing;
        let mut rest = format!("{} / {}", units::bytes(done), units::bytes(total));
        if cached > 0 {
            rest.push_str(&format!("  {} cached", units::bytes(cached)));
        }
        rest.push_str(&self.hash_pace.describe(done, total));
        Status::new("hashing", Some((done, total)), rest)
    }

    fn draw(&mut self) {
        match self.style {
            Style::Tty => self.draw_tty(),
            Style::Plain if self.last_plain.elapsed() >= Duration::from_secs(10) => {
                let busiest = self.snap.active.first().map(|f| f.path.to_string());
                for Status {
                    label,
                    bar,
                    rest,
                    detail,
                } in self.status()
                {
                    if detail {
                        continue;
                    }
                    if let Some((done, total)) = bar.filter(|b| b.1 > 0) {
                        let mut line = format!("{label} {}%  {rest}", percent(done, total));
                        if let Some(path) = busiest.as_ref().filter(|_| label == "copying" || label == "getting") {
                            line.push_str(&format!("  now {path}"));
                        }
                        if line != self.last_plain_line {
                            eprintln!("{line}");
                            self.last_plain_line = line;
                        }
                        self.last_plain = Instant::now();
                    }
                }
            }
            _ => {}
        }
    }

    fn draw_tty(&mut self) {
        // Some terminals report a size of zero; take that as unknown.
        let (width, rows) = match terminal::size() {
            Ok((w, h)) if w > 0 && h > 0 => (w as usize, h as usize),
            _ => (80, 24),
        };
        let width = width.max(30) - 1;
        let mut err = std::io::stderr().lock();
        if self.drawn > 0 {
            let _ = queue!(err, cursor::MoveToPreviousLine(self.drawn as u16));
        } else {
            let _ = queue!(err, cursor::MoveToColumn(0));
        }
        let _ = queue!(err, terminal::Clear(terminal::ClearType::FromCursorDown));
        for l in self.logs.drain(..) {
            let _ = writeln!(err, "{l}");
        }
        if !self.outs.is_empty() {
            let _ = err.flush();
            let mut out = std::io::stdout().lock();
            for l in self.outs.drain(..) {
                let _ = writeln!(out, "{l}");
            }
            let _ = out.flush();
        }
        let mut lines = self.status();
        // Never more lines than the terminal holds, or the redraw could not
        // move back up over them.
        lines.truncate(rows.saturating_sub(1).max(1));
        // A status line wider than the terminal (resized mid-draw, or a
        // character the terminal draws wider than expected) is clipped
        // rather than wrapped, so the next redraw moves up exactly as many
        // rows as were drawn.
        let _ = queue!(err, terminal::DisableLineWrap);
        for Status { label, bar, rest, .. } in &lines {
            let mut used = 12;
            let _ = write!(err, "{:>10}  ", label.cyan());
            if let Some((done, total)) = *bar {
                let cells = (width / 5).clamp(10, 30);
                let full = if total == 0 {
                    cells
                } else {
                    (done.min(total) as u128 * cells as u128 / total as u128) as usize
                };
                let pct = format!("{:>3}%  ", percent(done, total));
                let _ = write!(
                    err,
                    "{}{}  {pct}",
                    "━".repeat(full).green(),
                    "━".repeat(cells - full).dark_grey()
                );
                used += cells + 2 + pct.len();
            }
            let _ = writeln!(err, "{}", fit(rest, width.saturating_sub(used)));
        }
        let _ = queue!(err, terminal::EnableLineWrap);
        self.drawn = lines.len();
        let _ = err.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fits_by_display_width() {
        assert_eq!(fit("abcdef", 3), "abc");
        assert_eq!(fit("ab", 3), "ab");
        assert_eq!(fit("日本語", 4), "日本");
        assert_eq!(percent(1, 0), 100);
        assert_eq!(percent(1, 3), 33);
    }

    fn busy_snapshot(files: u64, conns: u32) -> Snapshot {
        use crate::proto::{FileProgress, PeerProgress};
        Snapshot {
            verified: 50,
            total: 100,
            connections: conns,
            files_total: files,
            files_active: files,
            active: (0..files)
                .map(|i| FileProgress {
                    path: leech_backend::RelPath::new(&format!("f{i}")).unwrap(),
                    done: 1,
                    size: 2,
                    rate: 10,
                })
                .collect(),
            peers: (0..conns)
                .map(|i| PeerProgress {
                    addr: format!("127.0.0.1:{}", 7000 + i),
                    route: "command".into(),
                    tls: true,
                    rate_down: 1000,
                    rate_up: 0,
                    downloaded: 1,
                    uploaded: 0,
                    choked: false,
                    interested: true,
                    choking: false,
                    peer_interested: false,
                    outstanding: 3,
                    client: None,
                })
                .collect(),
            ..Snapshot::default()
        }
    }

    #[test]
    fn lists_the_busiest_files_and_connections_and_counts_the_rest() {
        let mut v = View::new(Style::Plain, false, Arc::default());
        v.phase = Some(Phase::Transferring);
        v.snap = busy_snapshot(10, 6);
        let lines = v.status();
        let rests: Vec<&str> = lines.iter().map(|l| l.rest.as_str()).collect();
        // Totals, files, four files and a count, four connections and a count.
        assert_eq!(lines.len(), 2 + FILES_SHOWN + 1 + CONNS_SHOWN + 1, "{rests:#?}");
        assert!(rests[2].ends_with("f0"), "{rests:#?}");
        assert_eq!(rests[6], "6 more in progress");
        assert_eq!(lines[7].label, "conns");
        // One host for all: only the port, and only the rate that moves.
        assert_eq!(rests[7], ":7000  receiving  ↓ 1.00 kB/s  command tls");
        assert_eq!(rests[11], "2 more");
        assert_eq!(lines.iter().filter(|l| !l.detail).count(), 2);

        // Nothing past what there is.
        v.snap = busy_snapshot(2, 1);
        assert_eq!(v.status().len(), 2 + 2 + 1);

        v.phase = Some(Phase::Seeding);
        v.snap = busy_snapshot(0, 3);
        assert_eq!(v.status().len(), 1 + 3);
    }

    #[test]
    fn hashing_ahead_shows_beside_the_transfer_until_done() {
        let mut v = View::new(Style::Plain, false, Arc::default());
        v.phase = Some(Phase::Transferring);
        v.snap = busy_snapshot(0, 0);
        v.hashing = (40, 100, 0);
        let lines = v.status();
        let labels: Vec<&str> = lines.iter().map(|l| l.label).collect();
        assert_eq!(labels, ["copying", "files", "hashing"]);
        assert_eq!(lines[2].bar, Some((40, 100)));
        v.hashing = (100, 100, 0);
        assert_eq!(v.status().len(), 2);
    }

    #[test]
    fn connection_rows_fit_eighty_columns() {
        let mut v = View::new(Style::Tty, false, Arc::default());
        v.phase = Some(Phase::Transferring);
        v.snap = busy_snapshot(1, 2);
        v.snap.peers[1].addr = "[2001:db8::1]:40123".into();
        v.snap.peers[1].rate_down = 123_456_789;
        let lines = v.status();
        // Hosts differ, so the full address is kept.
        let conn = &lines[4].rest;
        assert!(conn.starts_with("[2001:db8::1]:40123  receiving"), "{conn}");
        assert!(12 + conn.width() <= 79, "{conn}");
        // The totals leave the connection count to the rows below.
        assert!(!lines[0].rest.contains("conn"), "{}", lines[0].rest);
    }

    #[test]
    fn a_pace_gives_the_rate_and_time_left_once_it_has_a_second() {
        let start = Instant::now();
        let mut p = Pace::default();
        p.update(start, 0);
        assert_eq!(p.describe(0, 1000), "");
        p.update(start + Duration::from_secs(2), 200);
        assert_eq!(p.rate(), Some(100));
        assert!(p.describe(200, 1000).ends_with("eta 8s"));
        // A new run starts the count again.
        p.update(start + Duration::from_secs(3), 10);
        assert_eq!(p.rate(), None);
        // Only the last ten seconds count.
        p.update(start + Duration::from_secs(4), 20);
        p.update(start + Duration::from_secs(30), 2620);
        p.update(start + Duration::from_secs(31), 2720);
        assert_eq!(p.rate(), Some(100));
    }
}
