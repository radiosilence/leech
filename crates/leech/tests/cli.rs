//! The leech binary end to end: local copies, and copies to and from a
//! "host" reached through a stand-in for ssh (`tests/bin/ssh`) that runs the
//! far end on this machine, with a home of its own and no leech installed.

#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

fn leech(home: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_leech"));
    c.env("FAKE_SSH_HOME", home)
        .env("XDG_CACHE_HOME", home.join("local-cache"))
        .env("LEECH_RSH", fake_ssh())
        .env("LEECH_RELEASES", format!("file://{}/no-releases", home.display()))
        .env_remove("LEECH_PROXY");
    c
}

fn fake_ssh() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/bin/ssh")
}

fn run(c: &mut Command) -> Output {
    let out = c.output().expect("leech runs");
    assert!(
        out.status.success(),
        "{:?} failed ({}):\n{}",
        c,
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn bytes(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u32).wrapping_mul(2_654_435_761).to_le_bytes()[1] ^ seed)
        .collect()
}

fn set_mtime(path: &Path, secs: i64) {
    let t = std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs as u64);
    fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(t)
        .unwrap();
}

fn tree(root: &Path) {
    fs::create_dir_all(root.join("sub/deep")).unwrap();
    fs::create_dir_all(root.join("empty")).unwrap();
    fs::write(root.join("big.bin"), bytes(3_000_000, 1)).unwrap();
    fs::write(root.join("sub/mid.bin"), bytes(300_000, 2)).unwrap();
    fs::write(root.join("sub/deep/small.txt"), "hello\n").unwrap();
    fs::write(root.join("zero"), "").unwrap();
    for i in 0..50 {
        fs::write(root.join(format!("sub/f{i}.txt")), format!("file {i}\n")).unwrap();
    }
    symlink("sub/mid.bin", root.join("link")).unwrap();
    fs::set_permissions(root.join("sub/mid.bin"), fs::Permissions::from_mode(0o640)).unwrap();
    set_mtime(&root.join("sub/deep/small.txt"), 1_577_934_245);
}

/// Asserts two trees hold the same entries, contents, symlinks, file modes
/// and modification times.
fn same(a: &Path, b: &Path) {
    let mut names: Vec<_> = fs::read_dir(a).unwrap().map(|e| e.unwrap().file_name()).collect();
    names.sort();
    let mut theirs: Vec<_> = fs::read_dir(b).unwrap().map(|e| e.unwrap().file_name()).collect();
    theirs.sort();
    assert_eq!(names, theirs, "{} and {} differ", a.display(), b.display());
    for n in names {
        let (pa, pb) = (a.join(&n), b.join(&n));
        let (ma, mb) = (fs::symlink_metadata(&pa).unwrap(), fs::symlink_metadata(&pb).unwrap());
        assert_eq!(ma.file_type(), mb.file_type(), "{}", pb.display());
        if ma.is_symlink() {
            assert_eq!(fs::read_link(&pa).unwrap(), fs::read_link(&pb).unwrap());
            continue;
        }
        assert_eq!(ma.mode() & 0o7777, mb.mode() & 0o7777, "{}", pb.display());
        if ma.is_dir() {
            same(&pa, &pb);
        } else {
            assert_eq!(ma.mtime(), mb.mtime(), "{}", pb.display());
            assert!(fs::read(&pa).unwrap() == fs::read(&pb).unwrap(), "{}", pb.display());
        }
    }
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[test]
fn local_copies_skip_what_is_unchanged_and_send_only_changes() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    tree(&src);
    let arg = |p: &Path| format!("{}/", p.display());

    run(leech(t.path()).arg(arg(&src)).arg(&dst));
    same(&src, &dst);

    let o = run(leech(t.path()).arg(arg(&src)).arg(&dst));
    assert!(stderr(&o).contains("nothing to send"), "{}", stderr(&o));

    // A small change to a big file travels as the pieces it touches.
    let mut big = fs::read(src.join("big.bin")).unwrap();
    big[1_500_000] ^= 0xff;
    fs::write(src.join("big.bin"), &big).unwrap();
    // Within the same second, a same-sized file would pass the quick check.
    set_mtime(&src.join("big.bin"), 1_600_000_000);
    fs::write(dst.join("extra"), "x").unwrap();
    let o = run(leech(t.path()).args(["--json", "--delete"]).arg(arg(&src)).arg(&dst));
    same(&src, &dst);
    let done: serde_json::Value = String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["type"] == "done")
        .unwrap();
    assert_eq!(done["files"], 1);
    assert_eq!(done["deleted"], 1);
    assert!(done["downloaded"].as_u64().unwrap() < 600_000, "{done}");
}

#[test]
fn copies_to_and_from_a_host() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path().join("remote-home");
    fs::create_dir(&home).unwrap();
    let src = t.path().join("src");
    tree(&src);

    // Push: leech is installed on the host from this binary on first use.
    run(leech(&home).arg(format!("{}/", src.display())).arg("box:pushed"));
    same(&src, &home.join("pushed"));
    let installed = fs::read_dir(home.join(".cache/leech/bin")).unwrap().count();
    assert_eq!(installed, 1);

    // Pull, with the directory itself rather than its contents.
    let back = t.path().join("back");
    run(leech(&home).arg("box:pushed").arg(&back));
    same(&src, &back.join("pushed"));

    // Through SSH, and without TLS.
    run(leech(&home)
        .args(["--tunnel", "--no-tls"])
        .arg(format!("{}/", src.display()))
        .arg("box:tunnelled"));
    same(&src, &home.join("tunnelled"));

    // One file, renamed on the way.
    run(leech(&home).arg(src.join("sub/mid.bin")).arg("box:renamed.bin"));
    assert_eq!(
        fs::read(home.join("renamed.bin")).unwrap(),
        fs::read(src.join("sub/mid.bin")).unwrap()
    );

    let o = run(leech(&home).args(["ls", "--json", "box:pushed"]));
    let listed: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 5);
}

/// The files below `root`, sorted.
fn files(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                dirs.push(p);
            } else {
                out.push(p.strip_prefix(root).unwrap().display().to_string());
            }
        }
    }
    out.sort();
    out
}

/// A checklist whose terminal hangs up (a closed window, a dropped ssh
/// session) ends the copy instead of waiting on a terminal that is gone.
#[test]
fn a_checklist_ends_when_its_terminal_hangs_up() {
    use std::io::Read;
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::time::{Duration, Instant};

    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("src");
    tree(&src);
    let (mut main, side) = {
        let (mut m, mut s) = (0, 0);
        // SAFETY: two out-parameters for the descriptors, the rest left to
        // the defaults.
        let r = unsafe {
            libc::openpty(
                &mut m,
                &mut s,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(r, 0, "openpty: {}", std::io::Error::last_os_error());
        // leech must not inherit the main side, or it holds its own
        // terminal open and no hangup comes.
        // SAFETY: m is the descriptor openpty just returned.
        assert_eq!(unsafe { libc::fcntl(m, libc::F_SETFD, libc::FD_CLOEXEC) }, 0);
        // SAFETY: openpty returned both as new descriptors owned here.
        unsafe { (fs::File::from_raw_fd(m), OwnedFd::from_raw_fd(s)) }
    };
    let mut cmd = leech(t.path());
    // SAFETY: setsid and ioctl are async-signal-safe. leech gets the
    // terminal as its controlling terminal, as a shell in a window does.
    unsafe {
        use std::os::unix::process::CommandExt;
        cmd.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = cmd
        .args(["--pick", "*.bin"])
        .arg(format!("{}/", src.display()))
        .arg(t.path().join("dst"))
        .stdin(side.try_clone().unwrap())
        .stdout(side.try_clone().unwrap())
        .stderr(side)
        .spawn()
        .unwrap();

    let mut shown = Vec::new();
    let mut buf = [0; 4096];
    while !String::from_utf8_lossy(&shown).contains("pick files") {
        let n = main.read(&mut buf).unwrap();
        assert!(n > 0, "the terminal closed before the checklist showed");
        shown.extend_from_slice(&buf[..n]);
    }
    // Hang up while the checklist waits for a key, not while it starts.
    std::thread::sleep(Duration::from_millis(500));
    drop(main);

    let start = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > Duration::from_secs(10) {
            child.kill().unwrap();
            panic!("leech kept running after its terminal hung up");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(!t.path().join("dst/big.bin").exists());
}

#[test]
fn pick_copies_only_the_matches() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path().join("remote-home");
    fs::create_dir(&home).unwrap();
    let src = t.path().join("src");
    tree(&src);

    // Not on a terminal, every match is taken without asking.
    run(leech(&home)
        .args(["--pick", "*.bin"])
        .arg(format!("{}/", src.display()))
        .arg("box:picked"));
    assert_eq!(files(&home.join("picked")), ["big.bin", "sub/mid.bin"]);

    // From the host, whose listing is narrowed here: a directory pattern
    // takes what is below it.
    run(leech(&home).arg(format!("{}/", src.display())).arg("box:full"));
    let back = t.path().join("back");
    run(leech(&home)
        .args(["--pick", "deep/", "--pick", "f1.txt"])
        .arg("box:full/")
        .arg(&back));
    assert_eq!(files(&back), ["sub/deep/small.txt", "sub/f1.txt"]);

    // --delete removes stale matches and nothing outside the pick.
    let dst = t.path().join("dst");
    fs::create_dir_all(dst.join("sub")).unwrap();
    fs::write(dst.join("stale.bin"), "old").unwrap();
    fs::write(dst.join("keep.txt"), "mine").unwrap();
    fs::write(dst.join("sub/f2.txt"), "mine too").unwrap();
    run(leech(&home)
        .args(["--pick", "*.bin", "--delete"])
        .arg(format!("{}/", src.display()))
        .arg(&dst));
    assert_eq!(files(&dst), ["big.bin", "keep.txt", "sub/f2.txt", "sub/mid.bin"]);

    let o = leech(&home)
        .args(["--pick", "*.nothing"])
        .arg(&src)
        .arg(t.path().join("none"))
        .output()
        .unwrap();
    assert!(!o.status.success());
    assert!(stderr(&o).contains("--pick matches nothing"), "{}", stderr(&o));
}

#[test]
fn a_dry_run_lists_changes_and_makes_none() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    tree(&src);
    let o = run(leech(t.path()).arg("-n").arg(format!("{}/", src.display())).arg(&dst));
    assert!(!dst.exists());
    let listing = String::from_utf8_lossy(&o.stdout);
    assert!(
        listing.lines().any(|l| l.starts_with("send") && l.ends_with("big.bin")),
        "{listing}"
    );
    assert!(
        listing.lines().any(|l| l.starts_with("symlink") && l.ends_with("link")),
        "{listing}"
    );
}

#[test]
fn a_directory_in_the_way_is_a_partial_transfer() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("x"), "file").unwrap();
    fs::create_dir_all(dst.join("x")).unwrap();
    fs::write(dst.join("x/inner"), "kept").unwrap();
    let o = leech(t.path())
        .arg(format!("{}/", src.display()))
        .arg(&dst)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(23), "{}", stderr(&o));
    assert!(dst.join("x/inner").exists());
    run(leech(t.path())
        .arg("--delete")
        .arg(format!("{}/", src.display()))
        .arg(&dst));
    assert_eq!(fs::read_to_string(dst.join("x")).unwrap(), "file");
}

#[test]
fn a_host_that_cannot_be_reached_is_an_error() {
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("src");
    tree(&src);
    let o = leech(t.path())
        .env("FAKE_SSH_FAIL", "1")
        .args(["--retries", "0"])
        .arg(&src)
        .arg("box:x")
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("Connection refused"), "{}", stderr(&o));
}

/// Kills a background leech when the test ends, however it ends.
struct Background(std::process::Child);

impl Drop for Background {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Waits up to ten seconds for `ok` to hold.
fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..100 {
        if ok() {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    panic!("timed out waiting for {what}");
}

#[test]
fn watch_carries_changes_until_stopped() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a.txt"), "one").unwrap();
    let _w = Background(
        leech(t.path())
            .args(["--watch", "--delete", "--exclude", "*.tmp"])
            .arg(format!("{}/", src.display()))
            .arg(&dst)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    eventually("the first copy", || dst.join("a.txt").exists());
    std::fs::write(src.join("b.txt"), "two").unwrap();
    std::fs::write(src.join("a.txt"), "changed").unwrap();
    eventually("changes", || {
        std::fs::read_to_string(dst.join("a.txt")).ok().as_deref() == Some("changed") && dst.join("b.txt").exists()
    });
    std::fs::remove_file(src.join("b.txt")).unwrap();
    eventually("the deletion", || !dst.join("b.txt").exists());
    std::fs::write(src.join("x.tmp"), "skip").unwrap();
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert!(!dst.join("x.tmp").exists());
}

/// A `--watch` left running, its output going to files the test can read
/// as it goes.
struct Watching {
    child: Background,
    out: PathBuf,
    err: PathBuf,
}

impl Watching {
    fn start(c: &mut Command, dir: &Path) -> Watching {
        let (out, err) = (dir.join("watch.out"), dir.join("watch.err"));
        let child = c
            .stdout(fs::File::create(&out).unwrap())
            .stderr(fs::File::create(&err).unwrap())
            .spawn()
            .unwrap();
        Watching {
            child: Background(child),
            out,
            err,
        }
    }

    fn pid(&self) -> u32 {
        self.child.0.id()
    }

    /// What it has printed so far, stdout and stderr together.
    fn said(&self) -> String {
        fs::read_to_string(&self.out).unwrap_or_default() + &fs::read_to_string(&self.err).unwrap_or_default()
    }

    /// Copies finished so far, with `--json`.
    fn copies(&self) -> usize {
        fs::read_to_string(&self.out)
            .unwrap_or_default()
            .lines()
            .filter(|l| l.contains(r#""type":"done""#))
            .count()
    }
}

/// The processes `pid` has started: for leech, its ssh connections.
fn children(pid: u32) -> Vec<String> {
    let out = Command::new("pgrep").args(["-P", &pid.to_string()]).output().unwrap();
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

#[test]
fn watch_carries_changes_from_a_host() {
    let t = short_home();
    let home = t.path();
    let (src, dst) = (home.join("src"), home.join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("a.txt"), "one").unwrap();
    let w = Watching::start(
        leech(home)
            .args(["--json", "--watch", "--delete", "--exclude", "*.tmp"])
            .arg("box:src/")
            .arg(&dst),
        home,
    );
    eventually("the first copy", || w.copies() == 1);
    assert_eq!(fs::read_to_string(dst.join("a.txt")).unwrap(), "one");
    let ssh = children(w.pid());
    assert_eq!(ssh.len(), 1, "{ssh:?}");

    fs::write(src.join("b.txt"), "two").unwrap();
    fs::write(src.join("a.txt"), "changed").unwrap();
    eventually("the changes", || {
        fs::read_to_string(dst.join("a.txt")).ok().as_deref() == Some("changed") && dst.join("b.txt").exists()
    });
    fs::remove_file(src.join("b.txt")).unwrap();
    eventually("the deletion", || !dst.join("b.txt").exists());
    fs::write(src.join("x.tmp"), "skip").unwrap();
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert!(!dst.join("x.tmp").exists());
    // Every copy went over the connection the first one made.
    assert_eq!(children(w.pid()), ssh, "{}", w.said());
}

#[test]
fn a_watch_copies_again_after_reconnecting() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let (src, dst) = (home.join("src"), home.join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("a.txt"), "one").unwrap();
    let w = Watching::start(leech(home).args(["--json", "--watch"]).arg("roam:src/").arg(&dst), home);
    eventually("the first copy", || w.copies() == 1);
    // Again and again: calls given up on are not sent again after each
    // reconnection, and none is left waiting for good.
    for round in 0..3 {
        let before = w.copies();
        drop_control(w.pid());
        // Changes made while disconnected cannot be known here, so the
        // reconnection alone calls for a copy, and only one.
        eventually("a copy after reconnecting", || w.copies() == before + 1);
        std::thread::sleep(std::time::Duration::from_secs(1));
        assert_eq!(w.copies(), before + 1, "{}", w.said());
        let name = format!("b{round}.txt");
        fs::write(src.join(&name), "two").unwrap();
        eventually("a change after reconnecting", || dst.join(&name).exists());
        eventually("its copy to finish", || w.copies() == before + 2);
    }
    assert_eq!(w.said().matches("reconnected to roam").count(), 3, "{}", w.said());
}

#[test]
fn a_reconnection_a_copy_rides_through_calls_for_no_other() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let (src, dst) = (home.join("src"), home.join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("big.bin"), bytes(24_000_000, 23)).unwrap();
    let w = Watching::start(
        leech(home)
            .args(["--json", "--watch", "--limit", "8M"])
            .arg("ride:src/")
            .arg(&dst),
        home,
    );
    eventually("the transfer to start", || dst.join(".big.bin.leech.part").exists());
    std::thread::sleep(std::time::Duration::from_millis(300));
    drop_control(w.pid());
    eventually("the first copy", || w.copies() == 1);
    assert!(w.said().contains("reconnected to ride"), "{}", w.said());
    std::thread::sleep(std::time::Duration::from_millis(1500));
    assert_eq!(w.copies(), 1, "{}", w.said());
    assert!(!w.said().contains("copying again"), "{}", w.said());
}

#[test]
fn a_watch_that_can_never_copy_ends() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    for src in [
        home.join("missing/").display().to_string(),
        "box:missing/".to_string(),
        "nowhere:src/".to_string(),
    ] {
        let mut w = Watching::start(leech(home).arg("--watch").arg(&src).arg(home.join("dst")), home);
        let mut status = None;
        eventually("the watch to end", || {
            status = w.child.0.try_wait().unwrap();
            status.is_some()
        });
        let status = status.unwrap();
        assert!(!status.success(), "{src}: {}", w.said());
        assert!(!w.said().contains("trying again"), "{src}: {}", w.said());
    }
}

#[test]
fn a_watch_outlasts_a_host_that_is_away() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let (src, dst) = (home.join("src"), home.join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("a.txt"), "one").unwrap();
    let down = home.join("down");
    fs::write(&down, "").unwrap();
    // No retries: each pass gives up on the host at once, and the watch
    // itself tries again.
    let mut w = Watching::start(
        leech(home)
            .env("FAKE_SSH_DOWN", &down)
            .args(["--json", "--watch", "--retries", "0"])
            .arg("away:src/")
            .arg(&dst),
        home,
    );
    eventually("a failed pass", || w.said().contains("Connection refused"));
    std::thread::sleep(std::time::Duration::from_secs(1));
    assert!(w.child.0.try_wait().unwrap().is_none(), "the watch ended: {}", w.said());
    fs::remove_file(&down).unwrap();
    eventually("the copy once the host is back", || dst.join("a.txt").exists());
    fs::write(src.join("b.txt"), "two").unwrap();
    eventually("a change after that", || dst.join("b.txt").exists());
}

#[test]
fn a_host_that_cannot_watch_rescans() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let (src, dst) = (home.join("src"), home.join("dst"));
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("a.txt"), "one").unwrap();
    let w = Watching::start(
        leech(home)
            .env("LEECH_WATCH_POLL", "1")
            .args(["--watch"])
            .arg("box:src/")
            .arg(&dst),
        home,
    );
    eventually("the first copy", || dst.join("a.txt").exists());
    fs::write(src.join("b.txt"), "two").unwrap();
    eventually("the change", || dst.join("b.txt").exists());
    let said = w.said();
    assert_eq!(said.matches("rescanning every 1s").count(), 1, "{said}");
}

#[test]
fn an_interrupted_watch_ends_the_host_session() {
    let t = short_home();
    let home = t.path();
    let src = home.join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("a.txt"), "one").unwrap();
    for (sig, from, to) in [
        (
            "-INT",
            "box:src/".to_string(),
            home.join("pulled").display().to_string(),
        ),
        ("-TERM", format!("{}/", src.display()), "box:pushed".to_string()),
    ] {
        let mut w = Watching::start(leech(home).args(["--json", "--watch"]).arg(&from).arg(&to), home);
        eventually("the first copy", || w.copies() == 1);
        let ssh = children(w.pid());
        fs::write(src.join("a.txt"), format!("after {sig}")).unwrap();
        eventually("the change", || w.copies() == 2);
        assert_eq!(children(w.pid()), ssh, "{}", w.said());
        Command::new("kill").args([sig, &w.pid().to_string()]).status().unwrap();
        w.child.0.wait().unwrap();
        eventually("the host session to end", || host_sessions(home) == 0);
        assert_eq!(session_files(home), Vec::<String>::new());
    }
}

#[test]
fn serve_stops_when_the_other_end_goes_quiet() {
    let t = tempfile::tempdir().unwrap();
    // A copy of the binary, standing in for one sent for a single run.
    let exe = t.path().join("leech-once");
    fs::copy(env!("CARGO_BIN_EXE_leech"), &exe).unwrap();
    let mut child = Command::new(&exe)
        .args(["serve", "--stdio", "--unlink"])
        .env("LEECH_SILENCE", "2")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Held open but silent, as a dead link looks from the host.
    let _stdin = child.stdin.take();
    eventually("the binary to remove itself", || !exe.exists());
    let child = std::cell::RefCell::new(child);
    eventually("serve to stop", || child.borrow_mut().try_wait().unwrap().is_some());
    let mut child = child.into_inner();
    let mut err = String::new();
    std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err).unwrap();
    assert!(err.contains("no word from the other end"), "{err}");
    let _ = child.wait();
}

/// Kills the control connection of the leech running as `pid`, as a dropped
/// link would: its ssh (with the fake one, a shell) and the relay that ssh
/// started on the "host". The session the relay talks to is detached from
/// both, and stays.
fn drop_control(pid: u32) {
    let out = Command::new("pgrep").args(["-P", &pid.to_string()]).output().unwrap();
    let ssh: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect();
    assert!(!ssh.is_empty(), "no control connection to drop");
    for p in &ssh {
        let _ = Command::new("pkill").args(["-KILL", "-P", p]).status();
        let _ = Command::new("kill").args(["-KILL", p]).status();
    }
}

#[test]
fn a_transfer_carries_on_when_the_control_connection_drops() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let data = bytes(24_000_000, 7);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    for (from, to, name) in [
        (src.display().to_string(), "roam:pushed.bin".to_string(), "pushed.bin"),
        (
            "roam:big.bin".to_string(),
            home.join("pulled.bin").display().to_string(),
            "pulled.bin",
        ),
    ] {
        let child = leech(home)
            .args(["--limit", "8M"])
            .arg(&from)
            .arg(&to)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let part = home.join(format!(".{name}.leech.part"));
        eventually("the transfer to start", || part.exists());
        std::thread::sleep(std::time::Duration::from_millis(300));
        drop_control(child.id());
        let out = child.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{err}");
        assert!(err.contains("reconnected to roam"), "{err}");
        // The same session carried on: nothing was started again.
        assert!(!err.contains("attempts"), "{err}");
        assert_eq!(fs::read(home.join(name)).unwrap(), data);
    }
}

#[test]
fn a_transfer_starts_again_when_the_host_session_is_gone() {
    let t = short_home();
    let home = t.path();
    let data = bytes(24_000_000, 9);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    let child = leech(home)
        .args(["--limit", "8M"])
        .arg(&src)
        .arg("reboot:got.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let part = home.join(".got.bin.leech.part");
    eventually("the transfer to start", || part.exists());
    std::thread::sleep(std::time::Duration::from_millis(300));
    // Everything leech runs on this "host", as a reboot would leave it.
    let bin = home.join(".cache/leech/bin");
    let _ = Command::new("pkill")
        .args(["-KILL", "-f", &format!("{}/leech-.* serve", bin.display())])
        .status();
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("attempts"), "{err}");
    assert_eq!(fs::read(home.join("got.bin")).unwrap(), data);
    // The killed session could not remove its files; the session that
    // replaced it, claiming the same run, removed them.
    eventually("every session to stop", || host_sessions(home) == 0);
    assert_eq!(session_files(home), Vec::<String>::new());
}

#[test]
fn a_killed_session_is_cleared_by_the_next_one_started() {
    let t = short_home();
    let home = t.path();
    let src = home.join("big.bin");
    fs::write(&src, bytes(24_000_000, 21)).unwrap();
    let mut first = leech(home)
        .args(["--limit", "8M"])
        .arg(&src)
        .arg("sweep:a.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    eventually("the transfer to start", || home.join(".a.bin.leech.part").exists());
    first.kill().unwrap();
    first.wait().unwrap();
    let bin = home.join(".cache/leech/bin");
    let _ = Command::new("pkill")
        .args(["-KILL", "-f", &format!("{}/leech-.* serve", bin.display())])
        .status();
    eventually("every session to stop", || host_sessions(home) == 0);
    let left = session_files(home);
    assert!(left.iter().any(|f| f.ends_with(".sock")), "{left:?}");
    // Old enough not to belong to a session that is still starting.
    for f in &left {
        let path = home.join(".cache/leech/sessions").join(f);
        assert!(
            Command::new("touch")
                .args(["-t", "200001010000"])
                .arg(&path)
                .status()
                .unwrap()
                .success()
        );
    }
    run(leech(home).arg(&src).arg("sweep:b.bin"));
    eventually("every session to stop", || host_sessions(home) == 0);
    assert_eq!(session_files(home), Vec::<String>::new());
}

/// Session processes running on the fake host at `home`.
fn host_sessions(home: &Path) -> usize {
    let bin = home.join(".cache/leech/bin");
    let out = Command::new("pgrep")
        .args(["-f", &format!("{}/leech-.* serve --stdio --session", bin.display())])
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).lines().count()
}

#[test]
fn a_new_run_takes_over_from_a_session_left_waiting() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let data = bytes(24_000_000, 11);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    for (from, to, name) in [
        (src.display().to_string(), "again:pushed.bin".to_string(), "pushed.bin"),
        (
            "again:big.bin".to_string(),
            home.join("pulled.bin").display().to_string(),
            "pulled.bin",
        ),
    ] {
        let mut first = leech(home)
            .args(["--limit", "8M"])
            .arg(&from)
            .arg(&to)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        eventually("the transfer to start", || {
            home.join(format!(".{name}.leech.part")).exists()
        });
        // Gone without a word, as after ctrl-c or a crash: the host session
        // waits for it.
        first.kill().unwrap();
        first.wait().unwrap();
        eventually("the relay to go", || host_sessions(home) == 1);
        run(leech(home).arg(&from).arg(&to));
        assert_eq!(fs::read(home.join(name)).unwrap(), data);
        eventually("every session to stop", || host_sessions(home) == 0);
    }
}

#[test]
fn the_same_copy_run_twice_at_once_stops_the_older() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let data = bytes(24_000_000, 19);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    let first = leech(home)
        .args(["--limit", "4M"])
        .arg(&src)
        .arg("twice:got.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eventually("the transfer to start", || home.join(".got.bin.leech.part").exists());
    run(leech(home).arg(&src).arg("twice:got.bin"));
    assert_eq!(fs::read(home.join("got.bin")).unwrap(), data);
    // The older run stops rather than starting again and taking the
    // session back, which would have the two take turns for ever.
    let out = first.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains("took over"), "{err}");
    eventually("every session to stop", || host_sessions(home) == 0);
}

/// A home whose session sockets fit in the cache directory, so that they
/// are not shared with other tests in /tmp/leech-UID.
fn short_home() -> tempfile::TempDir {
    tempfile::tempdir_in("/tmp").unwrap()
}

/// What the host sessions at `home` have left in their directory.
fn session_files(home: &Path) -> Vec<String> {
    fs::read_dir(home.join(".cache/leech/sessions"))
        .map(|d| {
            d.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn a_stuck_control_connection_is_dropped_and_reconnected() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let data = bytes(24_000_000, 13);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    let child = leech(home)
        .env("LEECH_SILENCE", "3")
        .args(["--limit", "3M"])
        .arg(&src)
        .arg("stuck:got.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eventually("the transfer to start", || home.join(".got.bin.leech.part").exists());
    std::thread::sleep(std::time::Duration::from_millis(300));
    // Stopped rather than killed, as an ssh waiting on a prompt or
    // suspended would be: it neither carries anything nor exits.
    let out = Command::new("pgrep")
        .args(["-P", &child.id().to_string()])
        .output()
        .unwrap();
    let mut stuck: Vec<String> = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect();
    assert!(!stuck.is_empty(), "no control connection to stop");
    for p in stuck.clone() {
        let out = Command::new("pgrep").args(["-P", &p]).output().unwrap();
        stuck.extend(
            String::from_utf8_lossy(&out.stdout)
                .split_whitespace()
                .map(str::to_string),
        );
    }
    for p in &stuck {
        let _ = Command::new("kill").args(["-STOP", p]).status();
    }
    let out = child.wait_with_output().unwrap();
    for p in &stuck {
        let _ = Command::new("kill").args(["-KILL", p]).status();
    }
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("no word from the host"), "{err}");
    assert!(err.contains("reconnected to stuck"), "{err}");
    assert!(!err.contains("attempts"), "{err}");
    assert_eq!(fs::read(home.join("got.bin")).unwrap(), data);
}

#[test]
fn a_reconnection_that_hangs_is_killed_and_made_again() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let data = bytes(24_000_000, 17);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    let hang = home.join("hang-once");
    let child = leech(home)
        .env("LEECH_SILENCE", "3")
        .env("FAKE_SSH_HANG_ONCE", &hang)
        .args(["--limit", "3M"])
        .arg(&src)
        .arg("hang:got.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eventually("the transfer to start", || home.join(".got.bin.leech.part").exists());
    std::thread::sleep(std::time::Duration::from_millis(300));
    fs::write(&hang, "").unwrap();
    drop_control(child.id());
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert!(!hang.exists(), "the reconnection never ran: {err}");
    assert!(err.contains("no answer from hang within 3s"), "{err}");
    assert!(err.contains("reconnected to hang"), "{err}");
    assert_eq!(fs::read(home.join("got.bin")).unwrap(), data);
}

#[test]
fn a_copy_stopped_by_a_signal_takes_its_ssh_with_it() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path();
    let src = home.join("big.bin");
    fs::write(&src, bytes(24_000_000, 19)).unwrap();
    for sig in ["-TERM", "-HUP"] {
        let child = leech(home)
            .env("LEECH_LINGER", "2")
            .args(["--limit", "1M"])
            .arg(&src)
            .arg("term:got.bin")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        eventually("the transfer to start", || home.join(".got.bin.leech.part").exists());
        std::thread::sleep(std::time::Duration::from_millis(300));
        let out = Command::new("pgrep")
            .args(["-P", &child.id().to_string()])
            .output()
            .unwrap();
        let ssh: Vec<String> = String::from_utf8_lossy(&out.stdout)
            .split_whitespace()
            .map(str::to_string)
            .collect();
        assert!(!ssh.is_empty(), "no ssh to watch");
        Command::new("kill")
            .args([sig, &child.id().to_string()])
            .status()
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(!out.status.success(), "{}", stderr(&out));
        eventually("its ssh to exit", || {
            ssh.iter().all(|p| {
                !Command::new("kill")
                    .args(["-0", p])
                    .stderr(Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            })
        });
    }
}

#[test]
fn serve_sends_heartbeats() {
    use std::io::BufRead;
    let mut child = Command::new(env!("CARGO_BIN_EXE_leech"))
        .args(["serve", "--stdio"])
        .env("LEECH_SILENCE", "6")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _stdin = child.stdin.take();
    let mut lines = std::io::BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.next().unwrap().unwrap().starts_with("LEECH-HELLO"));
    let started = std::time::Instant::now();
    assert_eq!(lines.next().unwrap().unwrap(), "{}");
    assert!(started.elapsed() < std::time::Duration::from_secs(3));
    let _ = child.kill();
    let _ = child.wait();
}

#[test]
fn a_session_stopped_by_a_signal_removes_its_files() {
    let t = short_home();
    let home = t.path();
    let data = bytes(24_000_000, 17);
    let src = home.join("big.bin");
    fs::write(&src, &data).unwrap();
    let child = leech(home)
        .args(["--limit", "8M"])
        .arg(&src)
        .arg("term:got.bin")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    eventually("the transfer to start", || home.join(".got.bin.leech.part").exists());
    let bin = home.join(".cache/leech/bin");
    let _ = Command::new("pkill")
        .args([
            "-TERM",
            "-f",
            &format!("{}/leech-.* serve --stdio --session", bin.display()),
        ])
        .status();
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{err}");
    assert_eq!(fs::read(home.join("got.bin")).unwrap(), data);
    eventually("every session to stop", || host_sessions(home) == 0);
    assert_eq!(session_files(home), Vec::<String>::new());
}

#[test]
fn shares_and_gets_a_public_torrent() {
    use std::io::{BufRead, BufReader};
    let t = tempfile::tempdir().unwrap();
    let src = t.path().join("src");
    tree(&src);
    let torrent = t.path().join("src.torrent");
    let mut share = Background(
        leech(t.path())
            .args(["share", "--no-dht", "--addr", "127.0.0.1", "--torrent"])
            .arg(&torrent)
            .arg(&src)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut magnet = String::new();
    BufReader::new(share.0.stdout.take().unwrap())
        .read_line(&mut magnet)
        .unwrap();
    let magnet = magnet.trim();
    assert!(magnet.starts_with("magnet:?xt=urn:btih:"), "{magnet:?}");
    let port = magnet.rsplit(':').next().unwrap();

    // A torrent holds neither symlinks, empty directories nor permissions
    // beyond the executable bit (files get the umask's); the rest arrives as
    // it was.
    let out = t.path().join("out");
    run(leech(t.path()).args(["get", "--no-dht", magnet]).arg(&out));
    fs::remove_file(src.join("link")).unwrap();
    fs::remove_dir(src.join("empty")).unwrap();
    fs::set_permissions(src.join("sub/mid.bin"), fs::Permissions::from_mode(0o644)).unwrap();
    same(&src, &out.join("src"));

    let again = t.path().join("again");
    run(leech(t.path())
        .args(["get", "--no-dht", "--peer", &format!("127.0.0.1:{port}")])
        .arg(&torrent)
        .arg(&again));
    same(&src, &again.join("src"));

    // Only the picked files' pieces are fetched. The left-out files' bytes
    // of the pieces they share with picked files are kept in the edge store,
    // which is removed when the fetch completes.
    let picked = t.path().join("picked");
    let hash = magnet["magnet:?xt=urn:btih:".len()..].split('&').next().unwrap();
    // A part file of a file left out, there before the pick, is left as it
    // was; an edge store an interrupted pick left is used and removed.
    fs::create_dir_all(picked.join("src/sub")).unwrap();
    fs::write(picked.join("src/sub/.f0.txt.leech.part"), "x").unwrap();
    fs::write(picked.join(format!(".src.{hash}.leech-edges")), bytes(100_000, 9)).unwrap();
    run(leech(t.path())
        .args(["get", "--no-dht", "--pick", "sub/f1*.txt", "--pick", "/big.bin"])
        .arg(&torrent)
        .arg(&picked)
        .args(["--peer", &format!("127.0.0.1:{port}")]));
    let mut want = vec!["src/big.bin".to_string()];
    want.extend((10..20).map(|i| format!("src/sub/f{i}.txt")));
    want.push("src/sub/f1.txt".into());
    want.sort();
    let mut kept = want.clone();
    kept.insert(0, format!(".src.{hash}.leech-pick"));
    kept.push("src/sub/.f0.txt.leech.part".into());
    kept.sort();
    assert_eq!(files(&picked), kept);
    assert_eq!(fs::read(picked.join("src/sub/.f0.txt.leech.part")).unwrap(), b"x");
    // Files left out get no directories of their own.
    assert!(!picked.join("src/sub/deep").exists());
    for f in &want {
        assert_eq!(
            fs::read(picked.join(f)).unwrap(),
            fs::read(t.path().join(f)).unwrap(),
            "{f}"
        );
    }

    // Everything is already there: nothing crosses the network.
    let o = run(leech(t.path()).args(["get", "--json", "--no-dht", magnet]).arg(&out));
    let done: serde_json::Value = String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["type"] == "done")
        .unwrap();
    assert_eq!(done["downloaded"], 0, "{done}");

    // A finished pick, fetched again with no peer to be had, is found
    // complete where it is.
    drop(share);
    let o = run(leech(t.path())
        .args([
            "get",
            "--json",
            "--no-dht",
            "--pick",
            "sub/f1*.txt",
            "--pick",
            "/big.bin",
        ])
        .arg(&torrent)
        .arg(&picked)
        .args(["--peer", &format!("127.0.0.1:{port}")]));
    let done: serde_json::Value = String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["type"] == "done")
        .unwrap();
    assert_eq!(done["downloaded"], 0, "{done}");
    assert_eq!(files(&picked), kept);

    // Over a complete fetch of the whole torrent, the files left out lend
    // their bytes to the pieces shared with those picked.
    let o = run(leech(t.path())
        .args(["get", "--json", "--no-dht", "--pick", "sub/f1*.txt"])
        .arg(&torrent)
        .arg(&out)
        .args(["--peer", &format!("127.0.0.1:{port}")]));
    let done: serde_json::Value = String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .find(|v| v["type"] == "done")
        .unwrap();
    assert_eq!(done["downloaded"], 0, "{done}");
    same(&src, &out.join("src"));
}

#[test]
fn a_host_gets_the_release_binary_or_none_kept() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path().join("remote-home");
    fs::create_dir(&home).unwrap();
    let src = t.path().join("src");
    tree(&src);

    // Nothing is left on the host with --no-keep.
    run(leech(&home)
        .arg("--no-keep")
        .arg(format!("{}/", src.display()))
        .arg("box:once"));
    same(&src, &home.join("once"));
    assert!(!home.join(".cache/leech/bin").exists());

    // A release laid out as GitHub serves it, holding this binary. A glibc
    // build sends the release rather than itself.
    if !cfg!(all(target_os = "linux", target_env = "gnu")) {
        return;
    }
    let arch = std::env::consts::ARCH;
    let releases = t.path().join("releases");
    let dir = releases.join(format!("v{}", env!("CARGO_PKG_VERSION")));
    fs::create_dir_all(&dir).unwrap();
    let staged = t.path().join("staged");
    fs::create_dir(&staged).unwrap();
    fs::copy(env!("CARGO_BIN_EXE_leech"), staged.join("leech")).unwrap();
    let status = Command::new("tar")
        .arg("-czf")
        .arg(dir.join(format!("leech-linux-{arch}.tar.gz")))
        .arg("-C")
        .arg(&staged)
        .arg("leech")
        .status()
        .unwrap();
    assert!(status.success());
    let o = run(leech(&home)
        .env("LEECH_RELEASES", format!("file://{}", releases.display()))
        .arg(format!("{}/", src.display()))
        .arg("box:released"));
    assert!(
        stderr(&o).contains("installing leech on box") && stderr(&o).contains("release"),
        "{}",
        stderr(&o)
    );
    same(&src, &home.join("released"));
    let kept: Vec<_> = fs::read_dir(home.join(".cache/leech/bin")).unwrap().collect();
    assert_eq!(kept.len(), 1);
    // Downloaded once, then kept here for other hosts.
    assert!(
        home.join(format!(
            "local-cache/leech/bin/{}/leech-linux-{arch}",
            env!("CARGO_PKG_VERSION")
        ))
        .exists()
    );
}

/// The JSON lines of a run's stdout.
fn json_lines(o: &Output) -> Vec<serde_json::Value> {
    String::from_utf8_lossy(&o.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// The events of one side, by type.
fn events<'a>(lines: &'a [serde_json::Value], side: &str, kind: &str) -> Vec<&'a serde_json::Value> {
    lines
        .iter()
        .filter(|v| v["type"] == "event" && v["side"] == side && v["event"]["type"] == kind)
        .map(|v| &v["event"])
        .collect()
}

#[test]
fn a_copy_in_batches_reports_the_whole_copy_and_deletes_once() {
    let t = tempfile::tempdir().unwrap();
    let home = t.path().join("remote-home");
    fs::create_dir(&home).unwrap();
    let src = t.path().join("src");
    fs::create_dir(&src).unwrap();
    for i in 0..8 {
        fs::write(src.join(format!("f{i}.bin")), bytes(200_000, i)).unwrap();
    }
    let dst = home.join("got");
    fs::create_dir(&dst).unwrap();
    fs::write(dst.join("stale"), "x").unwrap();

    let o = run(leech(&home)
        .env("LEECH_BATCH_BYTES", "200000,400000")
        .args(["--json", "--delete"])
        .arg(format!("{}/", src.display()))
        .arg("box:got"));
    same(&src, &dst);
    let lines = json_lines(&o);

    // 200 kB, then 400 kB batches; the last 200 kB is half a batch and
    // goes on its own.
    let batches: Vec<_> = lines.iter().filter(|v| v["type"] == "batch").collect();
    let files: Vec<u64> = batches.iter().map(|b| b["files"].as_u64().unwrap()).collect();
    assert_eq!(files, [1, 2, 2, 2, 1], "{batches:?}");
    assert!(batches.iter().all(|b| b["batches"] == 5));

    // Progress counts the whole copy, never going back.
    let progress = events(&lines, "dst", "progress");
    assert!(!progress.is_empty());
    let mut last = 0;
    for p in &progress {
        assert_eq!(p["total"], 1_600_000, "{p}");
        assert_eq!(p["files_total"], 8, "{p}");
        let v = p["verified"].as_u64().unwrap();
        assert!(v >= last, "{v} after {last}");
        last = v;
    }
    assert_eq!(last, 1_600_000);
    let hashing = events(&lines, "src", "hashing");
    assert!(hashing.iter().all(|h| h["total"] == 1_600_000), "{hashing:?}");
    assert_eq!(hashing.last().unwrap()["done"], 1_600_000);

    let done = lines.iter().find(|v| v["type"] == "done").unwrap();
    assert_eq!(done["files"], 8);
    assert_eq!(done["deleted"], 1);
    assert_eq!(done["attempts"], 1);
}

#[test]
fn data_moves_before_the_whole_source_is_hashed() {
    let t = tempfile::tempdir().unwrap();
    let (src, dst) = (t.path().join("src"), t.path().join("dst"));
    fs::create_dir(&src).unwrap();
    for i in 0..3 {
        fs::write(src.join(format!("f{i}.bin")), bytes(200_000, i)).unwrap();
    }
    // Each batch takes at least a second and a half to hash.
    let o = run(leech(t.path())
        .env("LEECH_BATCH_BYTES", "200000,200000")
        .env("LEECH_TEST_BUILD_DELAY_MS", "1500")
        .arg("--json")
        .arg(format!("{}/", src.display()))
        .arg(&dst));
    same(&src, &dst);
    let lines = json_lines(&o);
    let at = |pred: &dyn Fn(&serde_json::Value) -> bool| lines.iter().position(pred).unwrap();
    let first_file = at(&|v| v["type"] == "event" && v["side"] == "dst" && v["event"]["type"] == "file_done");
    let all_hashed = at(&|v| v["type"] == "event" && v["event"]["type"] == "hashing" && v["event"]["done"] == 600_000);
    assert!(
        first_file < all_hashed,
        "a file arrived only after everything was hashed"
    );
}

#[test]
fn a_copy_in_batches_resumes_at_the_batch_it_lost() {
    let t = short_home();
    let home = t.path();
    let src = home.join("src");
    fs::create_dir(&src).unwrap();
    for i in 0..6 {
        fs::write(src.join(format!("f{i}.bin")), bytes(4_000_000, 40 + i)).unwrap();
    }
    let child = leech(home)
        .env("LEECH_BATCH_BYTES", "4000000,8000000")
        .args(["--json", "--limit", "8M"])
        .arg(format!("{}/", src.display()))
        .arg("reboot:got")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let got = home.join("got");
    // The first batch is in and the second under way.
    eventually("the second batch to start", || {
        got.join("f0.bin").exists() && got.join(".f1.bin.leech.part").exists()
    });
    let bin = home.join(".cache/leech/bin");
    let _ = Command::new("pkill")
        .args(["-KILL", "-f", &format!("{}/leech-.* serve", bin.display())])
        .status();
    let o = child.wait_with_output().unwrap();
    assert!(o.status.success(), "{}", stderr(&o));
    same(&src, &got);
    let lines = json_lines(&o);
    let planned: Vec<u64> = lines
        .iter()
        .filter(|v| v["type"] == "planned")
        .map(|v| v["files"].as_u64().unwrap())
        .collect();
    // The second attempt found the first batch done and sent the rest.
    assert!(planned.len() >= 2, "{planned:?}");
    assert_eq!(planned[0], 6);
    assert!(planned[1] < 6, "{planned:?}");
    let done = lines.iter().find(|v| v["type"] == "done").unwrap();
    assert_eq!(done["files"], 6, "{done}");
    assert!(done["attempts"].as_u64().unwrap() >= 2, "{done}");
}
