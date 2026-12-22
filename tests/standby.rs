//! Starting the real binary on a standby's copy: refused, unless it's given
//! `--promote`. What a crash partway through leaves is the crash tests'
//! business (`src/server/promote_tests.rs`).
//!
//! A stopped server's directory stands in for a standby's here, with the
//! `mirror` file its receiver would have written. The real one's tests are
//! `ee/tests/binary_test.rs`.

use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use tuber::mirror::{Durable, Store};
use tuber::standby::{CHECK_FOLDER, FILE, Held, MirrorFile, State};

const PATIENCE: Duration = Duration::from_secs(10);

struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// `tuber server` on `dir`'s WAL and a Unix socket beside it.
fn command(dir: &Path, args: &[&str]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args(["server", "-s", "1g", "--sync-interval", "0", "-b"])
        .arg(dir.join("wal"))
        .arg("-l")
        .arg(format!("unix:{}", dir.join("sock").display()))
        .args(args)
        .env_remove("TUBER_PROMOTE");
    cmd
}

/// Start it, and connect once it serves.
fn serve(dir: &Path, args: &[&str]) -> (Server, Client) {
    let mut cmd = command(dir, args);
    let server = Server(
        cmd.stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let started = Instant::now();
    loop {
        match UnixStream::connect(dir.join("sock")) {
            Ok(stream) => return (server, Client(BufReader::new(stream))),
            Err(e) => assert!(started.elapsed() < PATIENCE, "it never served: {e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Start it where it should refuse; what it said.
fn refused(dir: &Path, args: &[&str]) -> String {
    let mut child = command(dir, args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > PATIENCE {
            let _ = child.kill();
            panic!("it's still running");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success(), "{out:?}");
    said(&out)
}

fn said(out: &Output) -> String {
    [&out.stdout, &out.stderr]
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .concat()
}

struct Client(BufReader<UnixStream>);

impl Client {
    fn line(&mut self) -> String {
        let mut line = String::new();
        self.0.read_line(&mut line).unwrap();
        line.trim_end().to_string()
    }

    fn ck(&mut self, command: &str, expected: &str) {
        write!(self.0.get_mut(), "{command}\r\n").unwrap();
        assert_eq!(self.line(), expected, "{command:?}");
    }

    fn stat(&mut self, key: &str) -> u64 {
        write!(self.0.get_mut(), "stats\r\n").unwrap();
        let len: usize = self.line().strip_prefix("OK ").unwrap().parse().unwrap();
        let mut body = vec![0; len + 2];
        self.0.read_exact(&mut body).unwrap();
        let body = String::from_utf8(body).unwrap();
        (body.lines())
            .find_map(|l| l.strip_prefix(&format!("{key}: ")))
            .unwrap_or_else(|| panic!("no {key} in {body}"))
            .parse()
            .unwrap()
    }
}

/// Write the `mirror` file a standby holding all that's in `wal` would have.
fn make_a_standbys(wal: &Path, whole: bool) {
    let segments = |store: Store| {
        (store.segments(wal).unwrap().into_iter())
            .map(|seq| Durable {
                seq,
                len: std::fs::metadata(store.path(wal, seq)).unwrap().len(),
            })
            .collect()
    };
    let held = Held {
        updated: whole.then(|| "2026-12-15T16:37:14Z".parse().unwrap()),
        wal: segments(Store::Wal),
        toast: segments(Store::Toast),
    };
    let file = MirrorFile {
        from: "primary:11310".into(),
        state: State::Following(held),
    };
    file.write(wal).unwrap();
}

/// A standby's copy of a primary with two jobs, the first reserved by a
/// worker in session `w1`.
fn standby(dir: &Path) {
    let (server, mut client) = serve(dir, &[]);
    client.ck("put 0 0 60 1\r\na", "INSERTED 1");
    let big = "b".repeat(5000);
    client.ck(&format!("put 1 0 60 5000\r\n{big}"), "INSERTED 2");
    client.ck("session w1", "SESSION new");
    client.ck("reserve", "RESERVED 1 1");
    assert_eq!(client.line(), "a");
    assert_eq!(client.stat("binlog-generation"), 0);
    drop(server);
    make_a_standbys(&dir.join("wal"), true);
}

#[test]
fn a_standbys_copy_is_served_only_with_promote() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    std::fs::create_dir(wal.join(CHECK_FOLDER)).unwrap();
    std::fs::write(wal.join(CHECK_FOLDER).join("binlog.000001"), b"x").unwrap();

    let said = refused(dir.path(), &[]);
    assert!(said.contains("standby's copy of primary:11310"), "{said}");
    assert!(said.contains("--promote"), "{said}");
    assert!(wal.join(FILE).exists(), "the refusal changed it");

    let (server, mut client) = serve(dir.path(), &["--promote"]);
    assert_eq!(client.stat("binlog-generation"), 1);
    assert_eq!(client.stat("current-jobs-reserved"), 1);
    assert!(!wal.join(FILE).exists());
    assert!(!wal.join(CHECK_FOLDER).exists());
    // The worker finds the promoted standby, and has its job still.
    client.ck("session w1", "SESSION resumed");
    client.ck("delete 1", "DELETED");
    drop(server);

    // Left set, it does nothing more; nor is it needed.
    for args in [&["--promote"][..], &[]] {
        let (_server, mut client) = serve(dir.path(), args);
        assert_eq!(client.stat("binlog-generation"), 1, "{args:?}");
        assert_eq!(client.stat("current-jobs-ready"), 1, "{args:?}");
    }
}

#[test]
fn a_copy_that_was_never_whole_is_not_promoted() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    make_a_standbys(&dir.path().join("wal"), false);
    let said = refused(dir.path(), &["--promote"]);
    assert!(said.contains("never finished"), "{said}");
}

#[test]
fn a_copy_whose_mirror_file_is_unreadable_is_not_promoted() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    std::fs::write(dir.path().join("wal").join(FILE), b"tuber-mirror 1\n").unwrap();
    for args in [&[][..], &["--promote"]] {
        refused(dir.path(), args);
    }
    let said = refused(dir.path(), &["--promote"]);
    assert!(said.contains("can't be read"), "{said}");
}

/// `tuber check` on `dir`'s WAL: its exit status and report.
fn check(dir: &Path, args: &[&str]) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["check", "-b"])
        .arg(dir.join("wal"))
        .arg("--scratch")
        .arg(dir)
        .args(args)
        .env_remove("TUBER_PROMOTE")
        .output()
        .unwrap();
    (out.status.code().unwrap(), said(&out))
}

#[test]
fn tuber_check_says_a_standbys_copy_takes_promote_and_shows_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    // Appended since the last manifest: a start with --promote cuts it.
    let newest = Store::Wal.path(&wal, *Store::Wal.segments(&wal).unwrap().last().unwrap());
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&newest)
        .unwrap();
    f.write_all(b"part of a record").unwrap();

    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 1, "{report}");
    assert!(
        report.contains("refuses: needs --promote (it's a standby's copy)"),
        "{report}"
    );
    assert!(report.contains("2 (ready 1, reserved 1,"), "{report}");

    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 0, "{report}");
    assert!(
        report.contains("opens cleanly, promoting a standby's copy (--promote)"),
        "{report}"
    );
    assert!(report.contains("Changes    none"), "{report}");
    assert!(wal.join(FILE).exists(), "checked on a copy");

    // One with no whole copy refuses, flag or not.
    make_a_standbys(&wal, false);
    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 1, "{report}");
    assert!(report.contains("never finished"), "{report}");
}

/// A segment file of a WAL version, with no records.
fn empty_segment(version: u32) -> Vec<u8> {
    let mut segment = b"TWAL".to_vec();
    segment.extend_from_slice(&version.to_le_bytes());
    segment.extend_from_slice(&0u32.to_le_bytes());
    segment
}

/// A standby stopped partway through an update holds segments its list
/// doesn't have, which a start with --promote removes. What they are is no
/// matter to it, so it mustn't be to the check.
#[test]
fn tuber_check_goes_by_what_the_copy_lists_not_what_an_update_left() {
    // The primary was upgraded mid-update, to a version this can't read.
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    let newest = *Store::Wal.segments(&wal).unwrap().last().unwrap();
    std::fs::write(Store::Wal.path(&wal, newest + 1), empty_segment(11)).unwrap();
    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 0, "{report}");
    assert!(report.contains("WAL        1 segment,"), "{report}");

    // Or to one that this does read, from one that takes --migrate-wal.
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    std::fs::create_dir(&wal).unwrap();
    std::fs::write(Store::Wal.path(&wal, 1), empty_segment(9)).unwrap();
    make_a_standbys(&wal, true);
    std::fs::write(Store::Wal.path(&wal, 2), empty_segment(10)).unwrap();
    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 1, "{report}");
    assert!(
        report.contains("refuses: needs --migrate-wal (the WAL holds v9 segments)"),
        "{report}"
    );
    let said = refused(dir.path(), &["--promote"]);
    assert!(said.contains("--migrate-wal"), "{said}");
    let (_server, mut client) = serve(dir.path(), &["--promote", "--migrate-wal"]);
    assert_eq!(client.stat("binlog-generation"), 1);
}

/// With the primary gone, a damaged copy may be all there is.
#[test]
fn a_damaged_copy_is_promoted_with_wal_skip_corrupt() {
    for missing in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let wal = dir.path().join("wal");
        standby(dir.path());
        let toast = Store::Toast.segments(&wal).unwrap();
        let path = Store::Toast.path(&wal, toast[0]);
        if missing {
            std::fs::remove_file(&path).unwrap();
        } else {
            let len = std::fs::metadata(&path).unwrap().len();
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.set_len(len - 100).unwrap();
        }

        let said = refused(dir.path(), &["--promote"]);
        assert!(said.contains("body."), "{said}");
        assert!(said.contains("--wal-skip-corrupt"), "{said}");
        assert!(wal.join(FILE).exists(), "the refusal changed it");
        let (code, report) = check(dir.path(), &["--promote"]);
        assert_eq!(code, 2, "{report}");
        let (code, report) = check(dir.path(), &["--promote", "--wal-skip-corrupt"]);
        assert_eq!(code, 2, "{report}");
        assert!(
            report.contains("promoted without what it lacks"),
            "{report}"
        );
        assert!(report.contains("1 (ready 0, reserved 1,"), "{report}");

        // The job whose body was there is served, the other is gone.
        let args = ["--promote", "--wal-skip-corrupt"];
        let (server, mut client) = serve(dir.path(), &args);
        assert_eq!(client.stat("binlog-generation"), 1, "missing={missing}");
        client.ck("session w1", "SESSION resumed");
        client.ck("delete 1", "DELETED");
        client.ck("peek 2", "NOT_FOUND");
        assert!(!wal.join(FILE).exists());
        drop(server);
        // Once is enough.
        let (_server, mut client) = serve(dir.path(), &[]);
        assert_eq!(client.stat("binlog-generation"), 1, "missing={missing}");
    }
}
