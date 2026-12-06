//! `--pick`: narrowing a source to the files chosen from a checklist on a
//! terminal.
//!
//! With patterns, the matches are offered, all ticked. Patterns are read as
//! `--exclude` reads them. A file is a match when a pattern matches it or one
//! of the directories it is in, so `Season 2/` takes everything below that
//! directory. Without a pattern, every file is offered and none is ticked.
//!
//! The choice is made once per run: an attempt started again, or a copy
//! repeated by `--watch`, keeps what was chosen and takes new matches
//! without asking. Without a pattern there are no new matches, so new files
//! are left out.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use muzamana_backend::{Kind, RelPath};
use tokio::sync::oneshot;

use crate::filter::Filter;
use crate::proto::Entry;

/// A file offered for picking.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub path: String,
    pub size: u64,
    /// Whether it starts ticked: it matches a pattern.
    pub ticked: bool,
}

/// The user cancelled the checklist, or unticked everything.
#[derive(Debug, thiserror::Error)]
#[error("nothing picked")]
pub struct Cancelled;

pub fn cancelled(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.is::<Cancelled>())
}

/// What a checklist answers: which items stay ticked, or `None` when it was
/// cancelled.
pub type Answer = anyhow::Result<Option<Vec<bool>>>;

/// Shows a checklist of items and answers with the ticks.
#[derive(Clone)]
pub struct Chooser(pub Arc<dyn Fn(Vec<Item>) -> oneshot::Receiver<Answer> + Send + Sync>);

impl std::fmt::Debug for Chooser {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Chooser")
    }
}

#[derive(Debug)]
pub struct Pick {
    /// `None` when no pattern was given: every file is offered, unticked.
    filter: Option<Filter>,
    choice: Mutex<Option<Choice>>,
}

/// What the user chose, kept for the rest of the run.
#[derive(Debug)]
struct Choice {
    ticked: HashSet<String>,
    unticked: HashSet<String>,
}

impl Pick {
    /// A pick by `patterns`; empty ones (a bare `--pick`) stand for none.
    pub fn new(patterns: &[String]) -> anyhow::Result<Pick> {
        let patterns: Vec<String> = patterns.iter().filter(|p| !p.is_empty()).cloned().collect();
        Ok(Pick {
            filter: (!patterns.is_empty())
                .then(|| Filter::patterns(&patterns, "pick"))
                .transpose()?,
            choice: Mutex::new(None),
        })
    }

    /// Whether a pattern matches the file `path` or a directory it is in.
    pub fn matches(&self, path: &RelPath) -> bool {
        let Some(filter) = &self.filter else {
            return false;
        };
        if filter.matches(path, Kind::File) {
            return true;
        }
        let mut at = path.parent();
        while let Some(dir) = at.filter(|d| !d.is_root()) {
            if filter.matches(&dir, Kind::Dir) {
                return true;
            }
            at = dir.parent();
        }
        false
    }

    /// Whether no pattern was given: everything is offered, unticked.
    pub fn bare(&self) -> bool {
        self.filter.is_none()
    }

    /// Whether the file `path` is offered in the checklist.
    pub fn offers(&self, path: &RelPath) -> bool {
        self.filter.is_none() || self.matches(path)
    }

    /// The checklist's entry for the file `path`.
    pub fn item(&self, path: &RelPath, size: u64) -> Item {
        Item {
            path: path.as_str().to_string(),
            size,
            ticked: self.matches(path),
        }
    }

    /// Whether `path` is taken: ticked when the choice was made, or, for a
    /// file not offered then, a match.
    pub fn taken(&self, path: &RelPath) -> bool {
        match self.choice.lock().unwrap().as_ref() {
            Some(c) => c.ticked.contains(path.as_str()) || (self.matches(path) && !c.unticked.contains(path.as_str())),
            None => self.matches(path),
        }
    }

    /// The paths of `items` (those offered) to take: those ticked in the
    /// checklist `chooser` shows, the matches without a chooser, or, once
    /// chosen, those [`Pick::taken`] allows. Once chosen, nothing to take is
    /// an empty choice rather than an error, so that `--watch --delete`
    /// carries the last match's removal over.
    pub async fn choose(&self, items: Vec<Item>, chooser: Option<&Chooser>) -> anyhow::Result<HashSet<String>> {
        if self.choice.lock().unwrap().is_some() {
            return Ok(items
                .into_iter()
                .map(|i| i.path)
                .filter(|p| RelPath::new(p).is_ok_and(|p| self.taken(&p)))
                .collect());
        }
        match &self.filter {
            Some(_) => anyhow::ensure!(!items.is_empty(), "--pick matches nothing"),
            None => anyhow::ensure!(!items.is_empty(), "--pick: there are no files to pick from"),
        }
        let ticks = match chooser {
            Some(c) => (c.0)(items.clone())
                .await
                .map_err(|_| anyhow::anyhow!("the checklist went away"))??
                .ok_or(Cancelled)?,
            None if self.filter.is_none() => {
                anyhow::bail!("--pick without a pattern needs a terminal to choose on")
            }
            None => items.iter().map(|i| i.ticked).collect(),
        };
        let (taken, left): (Vec<_>, Vec<_>) = items.into_iter().zip(ticks).partition(|(_, t)| *t);
        if taken.is_empty() {
            return Err(Cancelled.into());
        }
        let paths = |v: Vec<(Item, bool)>| v.into_iter().map(|(i, _)| i.path).collect::<HashSet<_>>();
        let ticked = paths(taken);
        *self.choice.lock().unwrap() = Some(Choice {
            ticked: ticked.clone(),
            unticked: paths(left),
        });
        Ok(ticked)
    }
}

/// The files of a source manifest a pick is offered, in order.
pub fn candidates(pick: &Pick, src: &[Entry]) -> Vec<Item> {
    src.iter()
        .filter(|e| e.kind != Kind::Dir && pick.offers(&e.path))
        .map(|e| pick.item(&e.path, e.size))
        .collect()
}

/// Narrows two manifests to the `chosen` source paths and the directories
/// holding them, so that `--delete` can remove nothing but what the pick
/// covers. The destination also keeps the files `deletable` allows, which
/// are then deleted one by one. Directories absent from the source are left
/// out, so none is ever removed whole: a manifest leaves excluded entries
/// out, so nothing it lists proves a directory holds nothing else.
pub fn narrow(
    src: Vec<Entry>,
    dst: Vec<Entry>,
    chosen: &HashSet<String>,
    deletable: impl Fn(&RelPath) -> bool,
) -> (Vec<Entry>, Vec<Entry>) {
    let mut keep: HashSet<String> = HashSet::from([String::new()]);
    for p in chosen {
        let mut at = RelPath::new(p).ok();
        while let Some(path) = at {
            at = path.parent();
            if !keep.insert(path.as_str().to_string()) {
                break;
            }
        }
    }
    let src = src.into_iter().filter(|e| keep.contains(e.path.as_str())).collect();
    let dst = dst
        .into_iter()
        .filter(|e| keep.contains(e.path.as_str()) || (e.kind != Kind::Dir && deletable(&e.path)))
        .collect();
    (src, dst)
}

#[cfg(test)]
mod tests {
    use super::*;
    use muzamana_backend::Timestamp;

    fn pick(p: &[&str]) -> Pick {
        Pick::new(&p.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }

    fn rel(s: &str) -> RelPath {
        RelPath::new(s).unwrap()
    }

    fn entry(path: &str, kind: Kind) -> Entry {
        Entry {
            path: rel(path),
            kind,
            size: path.len() as u64,
            mtime: Timestamp { secs: 0, nanos: 0 },
            mode: 0o644,
            target: None,
        }
    }

    fn paths(v: &[Entry]) -> Vec<&str> {
        v.iter().map(|e| e.path.as_str()).collect()
    }

    fn set(v: &[&str]) -> HashSet<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn patterns_match_files_and_the_directories_they_are_in() {
        let p = pick(&["Show-S02E*", "/extras/", "docs/*.pdf"]);
        assert!(p.matches(&rel("Show-S02E01.mkv")));
        assert!(p.matches(&rel("tv/Show-S02E10.mkv")));
        assert!(!p.matches(&rel("tv/Show-S01E01.mkv")));
        assert!(p.matches(&rel("extras/a/b.txt")));
        assert!(!p.matches(&rel("tv/extras/b.txt")));
        assert!(p.matches(&rel("x/docs/a.pdf")));
        assert!(!p.matches(&rel("docs/a.txt")));
        // An empty pattern, as a bare --pick gives, is no pattern.
        let bare = Pick::new(&["".into()]).unwrap();
        assert!(!bare.matches(&rel("a.mkv")) && bare.offers(&rel("a.mkv")));
    }

    #[test]
    fn candidates_are_the_matching_files() {
        let p = pick(&["*.mkv"]);
        let src = [
            entry("", Kind::Dir),
            entry("a.mkv", Kind::File),
            entry("b.txt", Kind::File),
            entry("d.mkv", Kind::Dir),
            entry("d.mkv/c.srt", Kind::File),
            entry("l.mkv", Kind::Symlink),
        ];
        let got: Vec<String> = candidates(&p, &src).into_iter().map(|i| i.path).collect();
        assert_eq!(got, ["a.mkv", "d.mkv/c.srt", "l.mkv"]);
    }

    fn items(v: &[&str]) -> Vec<Item> {
        v.iter()
            .map(|p| Item {
                path: p.to_string(),
                size: 1,
                ticked: true,
            })
            .collect()
    }

    fn answering(answer: Option<Vec<bool>>) -> (Chooser, Arc<Mutex<u32>>) {
        let asked = Arc::new(Mutex::new(0));
        let count = asked.clone();
        let chooser = Chooser(Arc::new(move |_| {
            *count.lock().unwrap() += 1;
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(Ok(answer.clone()));
            rx
        }));
        (chooser, asked)
    }

    #[tokio::test]
    async fn without_a_chooser_every_match_is_taken() {
        let p = pick(&["*"]);
        assert_eq!(p.choose(items(&["a", "b"]), None).await.unwrap(), set(&["a", "b"]));
        assert!(pick(&["*"]).choose(Vec::new(), None).await.is_err());
    }

    #[tokio::test]
    async fn the_choice_is_asked_once_and_kept() {
        let p = pick(&["*"]);
        let (c, asked) = answering(Some(vec![true, false, true]));
        let got = p.choose(items(&["a", "b", "c"]), Some(&c)).await.unwrap();
        assert_eq!(got, set(&["a", "c"]));
        assert!(!p.taken(&rel("b")) && p.taken(&rel("a")));
        // Again, as a retry or a watch would: b stays out, d comes in.
        let got = p.choose(items(&["a", "b", "c", "d"]), Some(&c)).await.unwrap();
        assert_eq!(got, set(&["a", "c", "d"]));
        assert_eq!(*asked.lock().unwrap(), 1);
    }

    #[tokio::test]
    async fn once_chosen_no_match_is_an_empty_choice() {
        let p = pick(&["*"]);
        p.choose(items(&["a"]), None).await.unwrap();
        assert!(p.choose(Vec::new(), None).await.unwrap().is_empty());
        // Narrowed to nothing, the roots stay, so --delete reaches the match.
        let src = vec![entry("", Kind::Dir)];
        let dst = vec![entry("", Kind::Dir), entry("a", Kind::File)];
        let (s, d) = narrow(src, dst, &HashSet::new(), |path| p.matches(path));
        assert_eq!(paths(&s), [""]);
        assert_eq!(paths(&d), ["", "a"]);
    }

    #[tokio::test]
    async fn cancelling_or_unticking_everything_picks_nothing() {
        for answer in [None, Some(vec![false, false])] {
            let p = pick(&["*"]);
            let (c, _) = answering(answer);
            let e = p.choose(items(&["a", "b"]), Some(&c)).await.unwrap_err();
            assert!(e.is::<Cancelled>());
        }
    }

    #[test]
    fn narrowing_keeps_the_chosen_files_and_their_directories() {
        let src = vec![
            entry("", Kind::Dir),
            entry("s1", Kind::Dir),
            entry("s1/e1.mkv", Kind::File),
            entry("s2", Kind::Dir),
            entry("s2/e1.mkv", Kind::File),
            entry("s2/e2.mkv", Kind::File),
            entry("s2/notes.txt", Kind::File),
        ];
        let dst = vec![
            entry("", Kind::Dir),
            entry("s1", Kind::Dir),
            entry("s1/old.mkv", Kind::File),
            entry("s2", Kind::Dir),
            entry("s2/e2.mkv", Kind::File),
            entry("s2/gone.mkv", Kind::File),
            entry("s2/keep.txt", Kind::File),
            entry("s3", Kind::Dir),
        ];
        let p = pick(&["s2/*.mkv"]);
        let chosen = set(&["s2/e1.mkv"]);
        // e2 was unticked: it is neither sent nor deleted.
        let unticked = set(&["s2/e2.mkv"]);
        let (s, d) = narrow(src, dst, &chosen, |path| {
            p.matches(path) && !unticked.contains(path.as_str())
        });
        assert_eq!(paths(&s), ["", "s2", "s2/e1.mkv"]);
        assert_eq!(paths(&d), ["", "s2", "s2/gone.mkv"]);
    }

    #[test]
    fn with_delete_only_picked_paths_go() {
        use crate::plan::{PlanOptions, plan};
        use crate::proto::Op;
        let src = vec![entry("", Kind::Dir), entry("a.mkv", Kind::File)];
        let dst = vec![
            entry("", Kind::Dir),
            entry("b.mkv", Kind::File),
            entry("c.txt", Kind::File),
            entry("dir", Kind::Dir),
            entry("dir/x.txt", Kind::File),
            entry("empty", Kind::Dir),
            entry("gone", Kind::Dir),
            entry("gone/a.mkv", Kind::File),
            entry("mixed", Kind::Dir),
            entry("mixed/a.mkv", Kind::File),
            entry("mixed/b.txt", Kind::File),
            entry("old.mkv", Kind::Dir),
        ];
        let p = pick(&["*.mkv"]);
        let (s, d) = narrow(src, dst, &set(&["a.mkv"]), |path| p.matches(path));
        let pl = plan(
            &s,
            &d,
            PlanOptions {
                delete: true,
                checksum: false,
            },
        );
        let mut removed: Vec<&str> = pl
            .after
            .iter()
            .filter_map(|op| match op {
                Op::Remove { path } => Some(path.as_str()),
                _ => None,
            })
            .collect();
        removed.sort();
        // Files go one by one; no directory is removed whole.
        assert_eq!(removed, ["b.mkv", "gone/a.mkv", "mixed/a.mkv"]);
    }

    #[tokio::test]
    async fn without_a_pattern_everything_is_offered_and_nothing_ticked() {
        let p = pick(&[""]);
        let src = [
            entry("", Kind::Dir),
            entry("a.mkv", Kind::File),
            entry("b.txt", Kind::File),
        ];
        let offered = candidates(&p, &src);
        assert_eq!(
            offered.iter().map(|i| (i.path.as_str(), i.ticked)).collect::<Vec<_>>(),
            [("a.mkv", false), ("b.txt", false)]
        );
        assert!(p.choose(offered.clone(), None).await.is_err());

        let (c, _) = answering(Some(vec![false, true]));
        assert_eq!(p.choose(offered, Some(&c)).await.unwrap(), set(&["b.txt"]));
        // A file that turns up later was never chosen: it stays out.
        let again = p.choose(items(&["a.mkv", "b.txt", "c.txt"]), Some(&c)).await.unwrap();
        assert_eq!(again, set(&["b.txt"]));
        assert!(p.taken(&rel("b.txt")) && !p.taken(&rel("c.txt")));
    }

    #[test]
    fn a_bare_pick_beside_patterns_adds_nothing() {
        let p = pick(&["", "*.mkv"]);
        let src = [
            entry("", Kind::Dir),
            entry("a.mkv", Kind::File),
            entry("b.txt", Kind::File),
        ];
        let offered = candidates(&p, &src);
        assert_eq!(
            offered.iter().map(|i| (i.path.as_str(), i.ticked)).collect::<Vec<_>>(),
            [("a.mkv", true)]
        );
    }
}
