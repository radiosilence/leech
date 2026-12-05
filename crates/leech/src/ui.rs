//! Showing a sync's progress: a few redrawn lines on a terminal, plain lines
//! when stderr is not one, or one JSON object per line on stdout for
//! programs.

use std::collections::HashSet;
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

struct View {
    style: Style,
    closing: Arc<AtomicBool>,
    verbose: bool,
    phase: Option<Phase>,
    hashing: (u64, u64, u64),
    checking: (u64, u64),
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

/// A status line: its label, how far along a bar it is, and the rest.
type Status = (&'static str, Option<(u64, u64)>, String);

impl View {
    fn new(style: Style, verbose: bool, closing: Arc<AtomicBool>) -> View {
        View {
            style,
            closing,
            verbose,
            phase: None,
            hashing: (0, 0, 0),
            checking: (0, 0),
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
                Event::Hashing { done, total, cached } => self.hashing = (done, total, cached),
                Event::Checking { done, total } => self.checking = (done, total),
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
                Event::Unreadable { .. } => {}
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
            Phase::Connecting => vec![("connecting", None, String::new())],
            Phase::Scanning => vec![("scanning", None, String::new())],
            Phase::Hashing => {
                let (done, total, cached) = self.hashing;
                let mut rest = format!("{} / {}", units::bytes(done), units::bytes(total));
                if cached > 0 {
                    rest.push_str(&format!("  {} cached", units::bytes(cached)));
                }
                vec![("hashing", Some((done, total)), rest)]
            }
            Phase::Checking => {
                let (done, total) = self.checking;
                vec![(
                    "checking",
                    Some((done, total)),
                    format!("{} / {} already here", units::bytes(done), units::bytes(total)),
                )]
            }
            Phase::Metadata => vec![("metadata", None, "asking peers what the torrent holds".into())],
            Phase::Seeding => {
                let s = &self.snap;
                vec![(
                    "seeding",
                    None,
                    format!(
                        "{} {}  {} sent  {}",
                        s.connections,
                        if s.connections == 1 { "peer" } else { "peers" },
                        units::bytes(s.uploaded),
                        units::rate(s.upload_rate)
                    ),
                )]
            }
            Phase::Transferring | Phase::Downloading => {
                let s = &self.snap;
                let eta = match (s.total.saturating_sub(s.verified), s.rate) {
                    (0, _) => "0s".to_string(),
                    (_, 0) => "--".to_string(),
                    (left, rate) => units::duration(left / rate),
                };
                let mut lines = vec![
                    (
                        if phase == Phase::Downloading {
                            "getting"
                        } else {
                            "copying"
                        },
                        Some((s.verified, s.total)),
                        format!(
                            "{} / {}  {}  eta {eta}  {} conn",
                            units::bytes(s.verified),
                            units::bytes(s.total),
                            units::rate(s.rate),
                            s.connections
                        ),
                    ),
                    (
                        "files",
                        None,
                        format!("{} / {}  {}", s.files_done, s.files_total, self.last_file),
                    ),
                ];
                if s.connections == 0
                    && let Some(w) = &self.waiting
                {
                    lines.push(("waiting", None, w.clone()));
                }
                lines
            }
            Phase::Finishing => vec![("finishing", None, String::new())],
        }
    }

    fn draw(&mut self) {
        match self.style {
            Style::Tty => self.draw_tty(),
            Style::Plain if self.last_plain.elapsed() >= Duration::from_secs(10) => {
                for (label, bar, rest) in self.status() {
                    if let Some((done, total)) = bar.filter(|b| b.1 > 0) {
                        let line = format!("{label} {}%  {rest}", percent(done, total));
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
        let width = terminal::size().map_or(80, |(w, _)| w as usize).max(30) - 1;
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
        let lines = self.status();
        // A status line wider than the terminal (resized mid-draw, or a
        // character the terminal draws wider than expected) is clipped
        // rather than wrapped, so the next redraw moves up exactly as many
        // rows as were drawn.
        let _ = queue!(err, terminal::DisableLineWrap);
        for (label, bar, rest) in &lines {
            let mut used = 12;
            let _ = write!(err, "{:>10}  ", label.cyan());
            if let Some((done, total)) = *bar {
                let cells = (width / 4).clamp(10, 30);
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
}
