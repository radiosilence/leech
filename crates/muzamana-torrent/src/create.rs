//! Making torrents: laying files out over pieces and hashing them in
//! parallel.
//!
//! Files of at least [`Options::align_at`] bytes get pieces to themselves:
//! BEP 47 padding goes before and after them, so their piece hashes depend on
//! their own bytes alone. That is what lets a receiver check an older copy of
//! a large file piece by piece and fetch only what changed, and what makes
//! cached hashes reusable when the files around them change. Smaller files are
//! packed together, since a piece each would multiply per-request overhead.

use std::io;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use sha1::{Digest, Sha1};
use sha2::Sha256;

use crate::bencode::Value;
use crate::info::{Attr, FileEntry, Info, encode_file};

/// Smallest piece chosen automatically. Smaller pieces make finer deltas but
/// cost a request round per piece and 20 bytes of metadata each.
const MIN_AUTO_PIECE: u64 = 64 << 10;
const MAX_AUTO_PIECE: u64 = 16 << 20;
/// Roughly how many pieces an automatically sized torrent aims for.
const TARGET_PIECES: u64 = 8192;

#[derive(Debug, Clone)]
pub struct SourceFile {
    /// Path components below the torrent root.
    pub path: Vec<String>,
    pub length: u64,
    pub executable: bool,
    pub mtime: Option<i64>,
    /// A stable identity for this file's current content (device, inode,
    /// size, timestamps). Pieces made only of files with an identity have
    /// their hashes cached under it.
    pub identity: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub name: String,
    /// Fixed piece length; chosen from the total size when `None`.
    pub piece_length: Option<u64>,
    pub private: bool,
    /// Files at least this long start and end on piece boundaries.
    pub align_at: u64,
    pub threads: usize,
    /// Make a single-file torrent. Requires exactly one source file.
    pub single_file: bool,
    /// Random bytes stored in the info dictionary, so its hash cannot be
    /// worked out from the content alone.
    pub nonce: Option<[u8; 16]>,
}

impl Options {
    pub fn new(name: impl Into<String>) -> Options {
        Options {
            name: name.into(),
            piece_length: None,
            private: false,
            align_at: 1 << 20,
            threads: std::thread::available_parallelism().map_or(4, |n| n.get()),
            single_file: false,
            nonce: None,
        }
    }
}

/// Reads source file bytes for hashing. Called from several threads at once.
pub trait Source: Sync {
    /// Fills `buf` from `offset` in source file `file`.
    fn read_at(&self, file: usize, offset: u64, buf: &mut [u8]) -> io::Result<()>;
}

/// A persistent store of piece hashes keyed by what the piece was made of.
pub trait PieceCache: Sync {
    fn get(&self, key: &[u8; 32]) -> Option<[u8; 20]>;
    fn put(&self, key: [u8; 32], hash: [u8; 20]);
}

/// Live counters for a build in progress, safe to read from another thread.
#[derive(Debug, Default)]
pub struct Progress {
    /// Payload bytes to hash, set when a build starts.
    pub total: AtomicU64,
    /// Payload bytes read and hashed.
    pub hashed: AtomicU64,
    /// Payload bytes whose piece hash came from the cache.
    pub cached: AtomicU64,
    /// Set to stop a build early; it then fails with `Interrupted`.
    pub cancel: AtomicBool,
}

#[derive(Debug, Clone)]
pub struct Built {
    pub info: Info,
    /// For each entry of `info.files`, the source file it holds, or `None`
    /// for padding.
    pub source_of: Vec<Option<usize>>,
}

/// The piece length for `total` bytes: a power of two giving roughly
/// [`TARGET_PIECES`] pieces, kept between 64 KiB and 16 MiB.
pub fn auto_piece_length(total: u64) -> u64 {
    (total / TARGET_PIECES)
        .next_power_of_two()
        .clamp(MIN_AUTO_PIECE, MAX_AUTO_PIECE)
}

/// Lays `files` out over pieces, inserting padding around large files.
pub fn layout(files: &[SourceFile], piece_length: u64, align_at: u64) -> (Vec<FileEntry>, Vec<Option<usize>>) {
    let mut out = Vec::with_capacity(files.len());
    let mut source_of = Vec::with_capacity(files.len());
    let mut offset = 0u64;
    let mut prev_aligned = false;
    for (i, f) in files.iter().enumerate() {
        let aligned = f.length >= align_at && f.length > 0;
        let misaligned = !offset.is_multiple_of(piece_length);
        if f.length > 0 && misaligned && (aligned || prev_aligned) {
            let pad = piece_length - offset % piece_length;
            out.push(FileEntry {
                path: vec![".pad".into(), pad.to_string()],
                length: pad,
                offset,
                attr: Attr {
                    pad: true,
                    ..Attr::default()
                },
                symlink_target: None,
                mtime: None,
            });
            source_of.push(None);
            offset += pad;
        }
        out.push(FileEntry {
            path: f.path.clone(),
            length: f.length,
            offset,
            attr: Attr {
                executable: f.executable,
                ..Attr::default()
            },
            symlink_target: None,
            mtime: f.mtime,
        });
        source_of.push(Some(i));
        offset += f.length;
        if f.length > 0 {
            prev_aligned = aligned;
        }
    }
    (out, source_of)
}

fn encode_info(opts: &Options, piece_length: u64, files: &[FileEntry], pieces: &[[u8; 20]]) -> Vec<u8> {
    let mut pairs = vec![
        ("name", Value::bytes(opts.name.as_bytes())),
        ("piece length", Value::Int(piece_length as i64)),
        ("pieces", Value::Bytes(pieces.concat())),
    ];
    if opts.private {
        pairs.push(("private", Value::Int(1)));
    }
    if let Some(n) = opts.nonce {
        pairs.push(("x-leech-nonce", Value::Bytes(n.to_vec())));
    }
    if opts.single_file {
        let f = &files[0];
        pairs.push(("length", Value::Int(f.length as i64)));
        if f.attr.executable {
            pairs.push(("attr", Value::bytes("x")));
        }
        if let Some(m) = f.mtime {
            pairs.push(("mtime", Value::Int(m)));
        }
    } else {
        pairs.push(("files", Value::List(files.iter().map(encode_file).collect())));
    }
    Value::dict(pairs).encode()
}

/// Lays out and hashes `files`, reading them through `src`.
pub fn build(
    files: &[SourceFile],
    opts: &Options,
    src: &dyn Source,
    cache: Option<&dyn PieceCache>,
    progress: &Progress,
) -> io::Result<Built> {
    if opts.single_file && files.len() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a single-file torrent needs exactly one file",
        ));
    }
    let total: u64 = files.iter().map(|f| f.length).sum();
    progress.total.store(total, Ordering::Relaxed);
    let piece_length = opts.piece_length.unwrap_or_else(|| auto_piece_length(total));
    let (entries, source_of) = if opts.single_file {
        layout(files, piece_length, u64::MAX)
    } else {
        layout(files, piece_length, opts.align_at)
    };
    let padded_total = entries.last().map_or(0, |f| f.offset + f.length);
    let num_pieces = padded_total.div_ceil(piece_length) as usize;

    // The layout as an `Info` with placeholder hashes, for its span mapping.
    let skeleton_bytes = encode_info(opts, piece_length, &entries, &vec![[0u8; 20]; num_pieces]);
    let skeleton = Info::from_bytes(&skeleton_bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let next = AtomicU32::new(0);
    let failure: Mutex<Option<io::Error>> = Mutex::new(None);
    let mut hashes = vec![[0u8; 20]; num_pieces];
    let threads = opts.threads.clamp(1, num_pieces.max(1));

    let results: Vec<Vec<(u32, [u8; 20])>> = std::thread::scope(|s| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                s.spawn(|| {
                    let mut out = Vec::new();
                    let mut buf = vec![0u8; piece_length as usize];
                    loop {
                        if progress.cancel.load(Ordering::Relaxed) {
                            break;
                        }
                        let piece = next.fetch_add(1, Ordering::Relaxed);
                        if piece as usize >= num_pieces {
                            break;
                        }
                        match hash_piece(&skeleton, &source_of, files, src, cache, piece, &mut buf, progress) {
                            Ok(h) => out.push((piece, h)),
                            Err(e) => {
                                progress.cancel.store(true, Ordering::Relaxed);
                                failure.lock().unwrap().get_or_insert(e);
                                break;
                            }
                        }
                    }
                    out
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().expect("hash worker panicked"))
            .collect()
    });

    if let Some(e) = failure.into_inner().unwrap() {
        return Err(e);
    }
    if progress.cancel.load(Ordering::Relaxed) {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "hashing cancelled"));
    }
    for (piece, h) in results.into_iter().flatten() {
        hashes[piece as usize] = h;
    }

    let bytes = encode_info(opts, piece_length, &entries, &hashes);
    let info = Info::from_bytes(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Built { info, source_of })
}

#[allow(clippy::too_many_arguments)]
fn hash_piece(
    layout: &Info,
    source_of: &[Option<usize>],
    files: &[SourceFile],
    src: &dyn Source,
    cache: Option<&dyn PieceCache>,
    piece: u32,
    buf: &mut [u8],
    progress: &Progress,
) -> io::Result<[u8; 20]> {
    let range = layout.piece_range(piece);
    let size = (range.end - range.start) as usize;
    let payload: u64 = layout
        .spans(range.start, size as u64)
        .filter(|s| source_of[s.file].is_some())
        .map(|s| s.len)
        .sum();

    let key = cache.and_then(|_| cache_key(layout, source_of, files, piece));
    if let (Some(cache), Some(key)) = (cache, key.as_ref())
        && let Some(h) = cache.get(key)
    {
        progress.cached.fetch_add(payload, Ordering::Relaxed);
        return Ok(h);
    }

    let buf = &mut buf[..size];
    for span in layout.spans(range.start, size as u64) {
        let dst = &mut buf[span.buf_offset as usize..(span.buf_offset + span.len) as usize];
        match source_of[span.file] {
            None => dst.fill(0),
            Some(i) => src.read_at(i, span.file_offset, dst)?,
        }
    }
    let h: [u8; 20] = Sha1::digest(&*buf).into();
    progress.hashed.fetch_add(payload, Ordering::Relaxed);
    if let (Some(cache), Some(key)) = (cache, key) {
        cache.put(key, h);
    }
    Ok(h)
}

/// What a piece is made of, as a cache key: the piece length and, for each
/// span, the source file's identity and the slice taken from it. `None` when
/// a file in the piece has no identity.
fn cache_key(layout: &Info, source_of: &[Option<usize>], files: &[SourceFile], piece: u32) -> Option<[u8; 32]> {
    let range = layout.piece_range(piece);
    let mut h = Sha256::new();
    h.update(b"leech-piece-v1");
    h.update(layout.piece_length.to_le_bytes());
    h.update((range.end - range.start).to_le_bytes());
    for span in layout.spans(range.start, range.end - range.start) {
        match source_of[span.file] {
            None => h.update(b"pad"),
            Some(i) => h.update(files[i].identity?),
        }
        h.update(span.file_offset.to_le_bytes());
        h.update(span.len.to_le_bytes());
    }
    Some(h.finalize().into())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    struct Mem(Vec<Vec<u8>>);

    impl Source for Mem {
        fn read_at(&self, file: usize, offset: u64, buf: &mut [u8]) -> io::Result<()> {
            let data = &self.0[file];
            let start = offset as usize;
            if start + buf.len() > data.len() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            buf.copy_from_slice(&data[start..start + buf.len()]);
            Ok(())
        }
    }

    #[derive(Default)]
    struct MapCache(Mutex<HashMap<[u8; 32], [u8; 20]>>);

    impl PieceCache for MapCache {
        fn get(&self, key: &[u8; 32]) -> Option<[u8; 20]> {
            self.0.lock().unwrap().get(key).copied()
        }
        fn put(&self, key: [u8; 32], hash: [u8; 20]) {
            self.0.lock().unwrap().insert(key, hash);
        }
    }

    fn source(path: &str, data: &[u8]) -> SourceFile {
        SourceFile {
            path: path.split('/').map(str::to_string).collect(),
            length: data.len() as u64,
            executable: false,
            mtime: Some(1_700_000_000),
            identity: Some(Sha256::digest(data).into()),
        }
    }

    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn auto_piece_length_is_bounded_power_of_two() {
        assert_eq!(auto_piece_length(0), MIN_AUTO_PIECE);
        assert_eq!(auto_piece_length(10 << 30), 2 << 20);
        assert_eq!(auto_piece_length(1 << 50), MAX_AUTO_PIECE);
    }

    #[test]
    fn large_files_get_their_own_pieces() {
        let files = [
            source("small1", &[1; 10]),
            source("big", &[2; 100]),
            source("small2", &[3; 10]),
            source("empty", &[]),
            source("small3", &[4; 10]),
        ];
        let (entries, source_of) = layout(&files, 64, 50);
        let shape: Vec<_> = entries.iter().map(|e| (e.path_str(), e.offset, e.length)).collect();
        assert_eq!(
            shape,
            vec![
                ("small1".into(), 0, 10),
                (".pad/54".into(), 10, 54),
                ("big".into(), 64, 100),
                (".pad/28".into(), 164, 28),
                ("small2".into(), 192, 10),
                ("empty".into(), 202, 0),
                ("small3".into(), 202, 10),
            ]
        );
        assert_eq!(source_of, vec![Some(0), None, Some(1), None, Some(2), Some(3), Some(4)]);
    }

    #[test]
    fn hashes_match_a_serial_reference() {
        let data = [
            pattern(70_000, 1),
            pattern(5, 2),
            pattern(300_000, 3),
            Vec::new(),
            pattern(1, 4),
        ];
        let files: Vec<_> = data
            .iter()
            .enumerate()
            .map(|(i, d)| source(&format!("d/f{i}"), d))
            .collect();
        let mut opts = Options::new("root");
        opts.piece_length = Some(32 << 10);
        opts.align_at = 64 << 10;
        opts.threads = 3;
        let built = build(&files, &opts, &Mem(data.to_vec()), None, &Progress::default()).unwrap();

        let mut stream = Vec::new();
        for (entry, src) in built.info.files.iter().zip(&built.source_of) {
            match src {
                Some(i) => stream.extend_from_slice(&data[*i]),
                None => stream.resize(stream.len() + entry.length as usize, 0),
            }
        }
        let expected: Vec<[u8; 20]> = stream.chunks(32 << 10).map(|c| Sha1::digest(c).into()).collect();
        assert_eq!(&*built.info.pieces, &expected[..]);
        assert_eq!(built.info.payload_length(), 370_006);
        built.info.validate_paths().unwrap();
    }

    #[test]
    fn cached_pieces_skip_reading() {
        let data = vec![pattern(200_000, 9)];
        let files = vec![source("f", &data[0])];
        let mut opts = Options::new("f");
        opts.single_file = true;
        opts.piece_length = Some(64 << 10);
        let cache = MapCache::default();
        let first = build(&files, &opts, &Mem(data.clone()), Some(&cache), &Progress::default()).unwrap();

        let progress = Progress::default();
        let second = build(&files, &opts, &Mem(vec![Vec::new()]), Some(&cache), &progress).unwrap();
        assert_eq!(first.info.info_hash(), second.info.info_hash());
        assert_eq!(progress.hashed.load(Ordering::Relaxed), 0);
        assert_eq!(progress.cached.load(Ordering::Relaxed), 200_000);
        assert!(!second.info.multi_file);
    }

    #[test]
    fn read_errors_fail_the_build() {
        let files = vec![source("f", &pattern(100_000, 1))];
        let opts = Options::new("x");
        let err = build(&files, &opts, &Mem(vec![vec![0; 10]]), None, &Progress::default()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }
}
