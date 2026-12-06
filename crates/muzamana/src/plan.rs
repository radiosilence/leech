//! What a sync has to do, worked out from the two sides' manifests.
//!
//! A file is unchanged when it has the same size and modification time
//! (to the second) on both sides, as rsync's quick check has it; with
//! `checksum`, files of the same size are sent anyway, and the receiver
//! keeps whatever pieces it already holds, so only changed pieces travel.
//!
//! A manifest may start with the root directory itself (the empty path), so
//! that it is created if missing and gets its metadata like any other
//! directory.

use std::collections::{HashMap, HashSet};

use muzamana_backend::{Kind, RelPath};

use crate::proto::{Entry, Op};

#[derive(Debug, Clone, Copy, Default)]
pub struct PlanOptions {
    pub delete: bool,
    pub checksum: bool,
}

#[derive(Debug, Default)]
pub struct Plan {
    /// Files whose content has to be sent.
    pub send: Vec<Entry>,
    /// Before the transfer: entries in the way, directories, empty files and
    /// symlinks.
    pub before: Vec<Op>,
    /// After it: deletions, then metadata, directories deepest first.
    pub after: Vec<Op>,
    pub skipped: Vec<(RelPath, String)>,
    pub unchanged: u64,
    /// Bytes in `send`.
    pub bytes: u64,
    /// Paths `after` deletes.
    pub deleted: u64,
}

/// Plans copying the tree `src` over `dst`. Both are manifests of
/// everything below their roots, sorted by path.
pub fn plan(src: &[Entry], dst: &[Entry], opts: PlanOptions) -> Plan {
    let theirs: HashMap<&RelPath, &Entry> = dst.iter().map(|e| (&e.path, e)).collect();
    let mut p = Plan::default();
    // Source paths skipped, with everything below them.
    let mut dead: Vec<&RelPath> = Vec::new();
    // Destination entries removed to make way, with everything below them.
    let mut replaced: Vec<&RelPath> = Vec::new();
    // Source directories, with whether their metadata differs.
    let mut dirs: Vec<(&Entry, bool)> = Vec::new();
    let mut file_meta = Vec::new();

    for s in src {
        if dead.iter().any(|d| s.path.starts_with(d)) {
            continue;
        }
        let d = theirs.get(&s.path).copied();
        // Something of another kind is in the way. A directory with things in
        // it only goes with --delete, as with rsync.
        let in_way = d.filter(|d| d.kind != s.kind);
        if let Some(d) = in_way {
            if d.kind == Kind::Dir && !opts.delete {
                p.skipped.push((
                    s.path.clone(),
                    "a directory is in the way (use --delete to replace it)".into(),
                ));
                dead.push(&s.path);
                continue;
            }
            if s.kind != Kind::Other {
                p.before.push(Op::Remove { path: s.path.clone() });
                replaced.push(&s.path);
            }
        }
        let d = d.filter(|d| d.kind == s.kind);
        match s.kind {
            Kind::Dir => {
                if d.is_none() {
                    p.before.push(Op::Mkdir { path: s.path.clone() });
                }
                dirs.push((s, d.is_none_or(|d| d.mode != s.mode || d.mtime.secs != s.mtime.secs)));
            }
            Kind::File => {
                let unchanged = !opts.checksum && d.is_some_and(|d| d.size == s.size && d.mtime.secs == s.mtime.secs);
                if unchanged {
                    p.unchanged += 1;
                    if d.is_some_and(|d| d.mode != s.mode) {
                        file_meta.push(Op::SetMeta {
                            path: s.path.clone(),
                            mode: Some(s.mode),
                            mtime: None,
                        });
                    }
                } else if s.size == 0 {
                    p.before.push(Op::Empty { path: s.path.clone() });
                    file_meta.push(Op::SetMeta {
                        path: s.path.clone(),
                        mode: Some(s.mode),
                        mtime: Some(s.mtime),
                    });
                } else {
                    p.bytes += s.size;
                    p.send.push(s.clone());
                }
            }
            Kind::Symlink => {
                let target = s.target.clone().unwrap_or_default();
                if d.is_some_and(|d| d.target.as_deref() == Some(target.as_str())) {
                    p.unchanged += 1;
                } else {
                    if d.is_some() {
                        p.before.push(Op::Remove { path: s.path.clone() });
                    }
                    p.before.push(Op::Symlink {
                        path: s.path.clone(),
                        target,
                    });
                    file_meta.push(Op::SetMeta {
                        path: s.path.clone(),
                        mode: None,
                        mtime: Some(s.mtime),
                    });
                }
            }
            Kind::Other => p
                .skipped
                .push((s.path.clone(), "not a file, directory or symlink".into())),
        }
    }

    if opts.delete {
        let ours: HashMap<&RelPath, &Entry> = src.iter().map(|e| (&e.path, e)).collect();
        let mut gone: Vec<&RelPath> = replaced;
        for d in dst {
            if ours.contains_key(&d.path) || gone.iter().any(|g| d.path.starts_with(g)) {
                continue;
            }
            p.after.push(Op::Remove { path: d.path.clone() });
            p.deleted += 1;
            gone.push(&d.path);
        }
    }
    // Adding or removing anything in a directory changes its modification
    // time, so those directories get theirs set again afterwards.
    let touched: HashSet<RelPath> = p
        .send
        .iter()
        .map(|e| &e.path)
        .chain(p.before.iter().chain(&p.after).filter_map(|op| match op {
            Op::SetMeta { .. } => None,
            Op::Mkdir { path } | Op::Remove { path } | Op::Symlink { path, .. } | Op::Empty { path } => Some(path),
        }))
        .filter_map(RelPath::parent)
        .collect();
    p.after.extend(file_meta);
    p.after.extend(
        dirs.iter()
            .rev()
            .filter(|(e, differs)| *differs || touched.contains(&e.path))
            .map(|(e, _)| Op::SetMeta {
                path: e.path.clone(),
                mode: Some(e.mode),
                mtime: Some(e.mtime),
            }),
    );
    p
}

#[cfg(test)]
mod tests {
    use muzamana_backend::Timestamp;

    use super::*;

    fn e(path: &str, kind: Kind, size: u64, secs: i64) -> Entry {
        Entry {
            path: RelPath::new(path).unwrap(),
            kind,
            size,
            mtime: Timestamp { secs, nanos: 0 },
            mode: if kind == Kind::Dir { 0o755 } else { 0o644 },
            target: (kind == Kind::Symlink).then(|| "t".to_string()),
        }
    }

    fn paths(es: &[Entry]) -> Vec<&str> {
        es.iter().map(|e| e.path.as_str()).collect()
    }

    #[test]
    fn quick_check_skips_unchanged_and_sends_the_rest() {
        let src = [
            e("a", Kind::File, 10, 1),
            e("b", Kind::File, 10, 2),
            e("c", Kind::File, 0, 1),
            e("d", Kind::Dir, 0, 1),
            e("d/e", Kind::File, 5, 1),
        ];
        let dst = [e("a", Kind::File, 10, 1), e("b", Kind::File, 10, 1)];
        let p = plan(&src, &dst, PlanOptions::default());
        assert_eq!(paths(&p.send), ["b", "d/e"]);
        assert_eq!(p.unchanged, 1);
        assert_eq!(p.bytes, 15);
        assert!(p.before.contains(&Op::Empty {
            path: RelPath::new("c").unwrap()
        }));
        assert!(p.before.contains(&Op::Mkdir {
            path: RelPath::new("d").unwrap()
        }));

        let p = plan(
            &src,
            &dst,
            PlanOptions {
                checksum: true,
                ..PlanOptions::default()
            },
        );
        assert_eq!(paths(&p.send), ["a", "b", "d/e"]);
    }

    #[test]
    fn replaces_what_is_in_the_way_and_deletes_extras() {
        let src = [
            e("x", Kind::File, 3, 1),
            e("y", Kind::Dir, 0, 1),
            e("z", Kind::Symlink, 0, 1),
        ];
        let dst = [
            e("old", Kind::Dir, 0, 1),
            e("old/f", Kind::File, 1, 1),
            e("x", Kind::Dir, 0, 1),
            e("x/inner", Kind::File, 1, 1),
            e("y", Kind::File, 1, 1),
        ];
        let p = plan(&src, &dst, PlanOptions::default());
        assert_eq!(p.skipped.len(), 1);
        assert!(p.send.is_empty());
        assert!(p.after.iter().all(|op| !matches!(op, Op::Remove { .. })));

        let p = plan(
            &src,
            &dst,
            PlanOptions {
                delete: true,
                ..PlanOptions::default()
            },
        );
        assert_eq!(paths(&p.send), ["x"]);
        let removed: Vec<&str> = p
            .after
            .iter()
            .filter_map(|op| match op {
                Op::Remove { path } => Some(path.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(removed, ["old"]);
        assert_eq!(
            p.before[0],
            Op::Remove {
                path: RelPath::new("x").unwrap()
            }
        );
        assert!(p.before.contains(&Op::Symlink {
            path: RelPath::new("z").unwrap(),
            target: "t".into()
        }));
    }

    #[test]
    fn directories_written_into_get_their_times_back() {
        let src = [
            e("", Kind::Dir, 0, 1),
            e("d", Kind::Dir, 0, 1),
            e("d/new", Kind::File, 1, 1),
            e("same", Kind::Dir, 0, 1),
            e("same/f", Kind::File, 1, 1),
        ];
        let dst = [
            e("", Kind::Dir, 0, 1),
            e("d", Kind::Dir, 0, 1),
            e("same", Kind::Dir, 0, 1),
            e("same/f", Kind::File, 1, 1),
        ];
        let p = plan(&src, &dst, PlanOptions::default());
        let metas: Vec<&str> = p
            .after
            .iter()
            .filter_map(|op| match op {
                Op::SetMeta { path, .. } => Some(path.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(metas, ["d"]);
        assert!(p.before.is_empty());

        let p = plan(&src, &[], PlanOptions::default());
        assert_eq!(p.before[0], Op::Mkdir { path: RelPath::root() });
        assert!(matches!(p.after.last(), Some(Op::SetMeta { path, .. }) if path.is_root()));
    }
}
