//! Exclude patterns, read the way rsync reads them.
//!
//! A pattern without a slash matches a name at any depth (`*.tmp`,
//! `node_modules`). A leading slash anchors it at the transfer root
//! (`/build`). A slash inside (`docs/*.pdf`) matches that path at any depth.
//! A trailing slash matches directories only. A directory that is excluded
//! is not descended into.

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use leech_backend::{Kind, RelPath};

use crate::proto::FilterSpec;

/// Suffix of the temporary files a transfer writes beside its destinations.
pub const PART_SUFFIX: &str = ".leech.part";

#[derive(Debug, Clone)]
pub struct Filter {
    names: GlobSet,
    name_dirs: GlobSet,
    paths: GlobSet,
    path_dirs: GlobSet,
}

impl Filter {
    pub fn new(spec: &FilterSpec) -> anyhow::Result<Filter> {
        Filter::patterns(&spec.exclude, "exclude")
    }

    /// A filter matching `patterns`; `what` names them in errors.
    pub fn patterns(patterns: &[String], what: &str) -> anyhow::Result<Filter> {
        let mut names = GlobSetBuilder::new();
        let mut name_dirs = GlobSetBuilder::new();
        let mut paths = GlobSetBuilder::new();
        let mut path_dirs = GlobSetBuilder::new();
        for raw in patterns {
            let dir_only = raw.ends_with('/');
            let p = raw.trim_end_matches('/');
            if p.is_empty() {
                anyhow::bail!("empty {what} pattern {raw:?}");
            }
            let (pattern, by_path) = if let Some(anchored) = p.strip_prefix('/') {
                (anchored.to_string(), true)
            } else if p.contains('/') {
                (format!("**/{p}"), true)
            } else {
                (p.to_string(), false)
            };
            let glob = GlobBuilder::new(&pattern)
                .literal_separator(true)
                .build()
                .map_err(|e| anyhow::anyhow!("bad {what} pattern {raw:?}: {e}"))?;
            match (by_path, dir_only) {
                (false, false) => names.add(glob),
                (false, true) => name_dirs.add(glob),
                (true, false) => paths.add(glob),
                (true, true) => path_dirs.add(glob),
            };
        }
        Ok(Filter {
            names: names.build()?,
            name_dirs: name_dirs.build()?,
            paths: paths.build()?,
            path_dirs: path_dirs.build()?,
        })
    }

    /// Whether `path` (relative to the transfer root) of kind `kind` is left
    /// out. leech's own part files always are, and so are the records and
    /// edge stores a picked `get` keeps (`.NAME.INFOHASH.leech-pick` and
    /// `.NAME.INFOHASH.leech-edges`), wherever they are.
    pub fn excludes(&self, path: &RelPath, kind: Kind) -> bool {
        let Some(name) = path.file_name() else {
            return false;
        };
        if name.starts_with('.')
            && (name.ends_with(PART_SUFFIX) || crate::edges::is_kept_name(name))
            && kind == Kind::File
        {
            return true;
        }
        self.matches(path, kind)
    }

    /// Whether a pattern matches `path` of kind `kind` itself.
    pub fn matches(&self, path: &RelPath, kind: Kind) -> bool {
        let Some(name) = path.file_name() else {
            return false;
        };
        let dir = kind == Kind::Dir;
        self.names.is_match(name)
            || self.paths.is_match(path.as_str())
            || (dir && (self.name_dirs.is_match(name) || self.path_dirs.is_match(path.as_str())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(p: &[&str]) -> Filter {
        Filter::new(&FilterSpec {
            exclude: p.iter().map(|s| s.to_string()).collect(),
        })
        .unwrap()
    }

    fn rel(s: &str) -> RelPath {
        RelPath::new(s).unwrap()
    }

    #[test]
    fn patterns_match_like_rsync() {
        let f = filter(&["*.tmp", "/build", "docs/*.pdf", "cache/"]);
        assert!(f.excludes(&rel("a/b/x.tmp"), Kind::File));
        assert!(f.excludes(&rel("build"), Kind::Dir));
        assert!(!f.excludes(&rel("src/build"), Kind::Dir));
        assert!(f.excludes(&rel("docs/a.pdf"), Kind::File));
        assert!(f.excludes(&rel("x/docs/a.pdf"), Kind::File));
        assert!(!f.excludes(&rel("docs/sub/a.pdf"), Kind::File));
        assert!(f.excludes(&rel("deep/cache"), Kind::Dir));
        assert!(!f.excludes(&rel("deep/cache"), Kind::File));
        assert!(!f.excludes(&rel("keep.txt"), Kind::File));
    }

    #[test]
    fn part_files_are_always_left_out() {
        let f = filter(&[]);
        assert!(f.excludes(&rel("d/.big.iso.leech.part"), Kind::File));
        assert!(!f.excludes(&rel("d/big.iso.leech.part"), Kind::File));
        let record = format!(".show.{}.leech-pick", "0a".repeat(20));
        assert!(f.excludes(&rel(&record), Kind::File));
        assert!(!f.excludes(&rel(".show.leech-pick"), Kind::File));
        assert!(!f.excludes(&rel(&format!(".{}.leech-pick", "0a".repeat(20))), Kind::File));
    }
}
