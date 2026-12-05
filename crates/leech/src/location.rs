//! Path arguments: here, or on a host reached over SSH.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Location {
    Local(String),
    Remote { host: String, path: String },
}

impl Location {
    /// Reads an argument the way rsync does: `host:path` and
    /// `user@host:path` are remote, as is `[v6::addr]:path`; anything with a
    /// slash before its first colon, or with no colon, is local. An empty
    /// remote path is the remote home directory.
    pub fn parse(s: &str) -> Location {
        if let Some(rest) = s.strip_prefix('[')
            && let Some((host, path)) = rest.split_once("]:")
        {
            return Location::Remote {
                host: host.to_string(),
                path: path.to_string(),
            };
        }
        match s.find(':') {
            Some(i) if i > 0 && !s[..i].contains('/') => Location::Remote {
                host: s[..i].to_string(),
                path: s[i + 1..].to_string(),
            },
            _ => Location::Local(s.to_string()),
        }
    }

    pub fn path(&self) -> &str {
        match self {
            Location::Local(p) => p,
            Location::Remote { path, .. } => path,
        }
    }

    pub fn host(&self) -> Option<&str> {
        match self {
            Location::Local(_) => None,
            Location::Remote { host, .. } => Some(host),
        }
    }

    pub fn is_remote(&self) -> bool {
        matches!(self, Location::Remote { .. })
    }

    pub fn with_path(&self, path: String) -> Location {
        match self {
            Location::Local(_) => Location::Local(path),
            Location::Remote { host, .. } => Location::Remote {
                host: host.clone(),
                path,
            },
        }
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Location::Local(p) => f.write_str(p),
            Location::Remote { host, path } if host.contains(':') => write!(f, "[{host}]:{path}"),
            Location::Remote { host, path } => write!(f, "{host}:{path}"),
        }
    }
}

/// `path` without trailing slashes, keeping a lone `/`.
pub fn trim_slashes(path: &str) -> &str {
    let t = path.trim_end_matches('/');
    if t.is_empty() && path.starts_with('/') { "/" } else { t }
}

/// The last component of `path`, if it has one that names something.
pub fn base_name(path: &str) -> Option<&str> {
    let t = trim_slashes(path);
    let name = t.rsplit('/').next().unwrap_or(t);
    (!name.is_empty() && name != "." && name != ".." && name != "/" && name != "~").then_some(name)
}

/// `path` with its last component removed: `.` for a bare name.
pub fn parent_of(path: &str) -> String {
    let t = trim_slashes(path);
    match t.rfind('/') {
        Some(0) => "/".to_string(),
        Some(i) => t[..i].to_string(),
        None => ".".to_string(),
    }
}

/// Joins `name` below directory `dir`.
pub fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() || dir == "." {
        name.to_string()
    } else if dir.ends_with('/') {
        format!("{dir}{name}")
    } else {
        format!("{dir}/{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tells_remote_from_local() {
        assert_eq!(
            Location::parse("box:/data"),
            Location::Remote {
                host: "box".into(),
                path: "/data".into()
            }
        );
        assert_eq!(
            Location::parse("me@box:"),
            Location::Remote {
                host: "me@box".into(),
                path: "".into()
            }
        );
        assert_eq!(
            Location::parse("[::1]:x"),
            Location::Remote {
                host: "::1".into(),
                path: "x".into()
            }
        );
        assert_eq!(Location::parse("./a:b"), Location::Local("./a:b".into()));
        assert_eq!(Location::parse("/tmp/a:b"), Location::Local("/tmp/a:b".into()));
        assert_eq!(Location::parse("plain"), Location::Local("plain".into()));
        assert_eq!(Location::parse(":x"), Location::Local(":x".into()));
        assert_eq!(Location::parse("box:p").to_string(), "box:p");
    }

    #[test]
    fn splits_paths() {
        assert_eq!(base_name("a/b/"), Some("b"));
        assert_eq!(base_name("/"), None);
        assert_eq!(base_name("."), None);
        assert_eq!(base_name(""), None);
        assert_eq!(parent_of("a/b/"), "a");
        assert_eq!(parent_of("/a"), "/");
        assert_eq!(parent_of("a"), ".");
        assert_eq!(join(".", "x"), "x");
        assert_eq!(join("/", "x"), "/x");
        assert_eq!(join("d", "x"), "d/x");
    }
}
