//! Starting the real binary on a standby's copy: refused, until `tuber promote`
//! has asked for it. What a crash partway through leaves is the crash tests'
//! business (`src/server/promote_tests.rs`), and a server that's running when
//! it's asked `ee/tests/binary_test.rs`'s.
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
use tuber::standby::{Ask, CHECK_FOLDER, FILE, Held, MirrorFile, REQUEST_FILE, Request, State};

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
        .args(args);
    cmd
}

/// `tuber promote` or `tuber resync` on `dir`'s WAL, which nothing is running
/// on: its exit status, and what it said.
fn ask(dir: &Path, args: &[&str]) -> (i32, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
    cmd.args(args).arg("-b").arg(dir.join("wal"));
    let out = cmd.output().unwrap();
    (out.status.code().unwrap(), said(&out))
}

fn promote(dir: &Path) {
    let (code, said) = ask(dir, &["promote"]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("the next start"), "{said}");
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

/// Where nothing answers.
const PRIMARY: &str = "127.0.0.1:1";

/// Where each record of a WAL segment starts, and where the zeros do that a
/// strict-mode server hadn't used when it was killed, if it has any.
fn records(segment: &Path) -> (Vec<u64>, Option<u64>) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
    let out = cmd.args(["wal", "dump", "--json"]).arg(segment).output();
    let (mut records, mut unused) = (Vec::new(), None);
    for line in String::from_utf8(out.unwrap().stdout).unwrap().lines() {
        let line: serde_json::Value = serde_json::from_str(line).unwrap();
        match (line["offset"].as_u64(), line["type"].as_str()) {
            (Some(at), Some("unused")) => unused = Some(at),
            (Some(at), _) => records.push(at),
            (None, _) => {}
        }
    }
    (records, unused)
}

/// Where the bodies of a TOAST segment end: at its end, or at the zeros a
/// strict-mode server hadn't used when it was killed.
fn bodies_end(segment: &[u8]) -> u64 {
    let mut at = 16;
    while let Some(header) = segment.get(at..at + 20)
        && header.iter().any(|&b| b != 0)
    {
        at += 20 + u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    }
    at as u64
}

/// Write the `mirror` file a standby holding all that's in `wal` would have.
fn make_a_standbys(wal: &Path, whole: bool) {
    // A primary sends only as far as its records and its bodies go.
    let newest = Store::Wal.segments(wal).unwrap().pop().unwrap();
    let newest = Store::Wal.path(wal, newest);
    if let Some(at) = records(&newest).1 {
        let file = std::fs::File::options().write(true).open(&newest).unwrap();
        file.set_len(at).unwrap();
    }
    if let Some(newest) = Store::Toast.segments(wal).unwrap().pop() {
        let newest = Store::Toast.path(wal, newest);
        let end = bodies_end(&std::fs::read(&newest).unwrap());
        let file = std::fs::File::options().write(true).open(&newest).unwrap();
        file.set_len(end).unwrap();
    }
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
        from: PRIMARY.into(),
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
fn a_standbys_copy_is_served_only_once_it_is_promoted() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    std::fs::create_dir(wal.join(CHECK_FOLDER)).unwrap();
    std::fs::write(wal.join(CHECK_FOLDER).join("binlog.000001"), b"x").unwrap();

    let said = refused(dir.path(), &[]);
    assert!(said.contains("standby's copy of 127.0.0.1:1"), "{said}");
    assert!(said.contains("tuber promote -b"), "{said}");
    assert!(wal.join(FILE).exists(), "the refusal changed it");

    // It can't know that the primary has stopped, and says so, and how old
    // the copy is.
    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 0, "{said}");
    for text in ["doesn't prove", "2026-12-15T16:37:14Z", "the next start"] {
        assert!(said.contains(text), "no {text:?} in {said}");
    }
    let (server, mut client) = serve(dir.path(), &[]);
    assert_eq!(client.stat("binlog-generation"), 1);
    assert_eq!(client.stat("current-jobs-reserved"), 1);
    for gone in [FILE, REQUEST_FILE, CHECK_FOLDER] {
        assert!(!wal.join(gone).exists(), "{gone}");
    }
    // The worker finds the promoted standby, and has its job still.
    client.ck("session w1", "SESSION resumed");
    client.ck("delete 1", "DELETED");
    drop(server);

    // Asked again, there's nothing to do.
    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("nothing to do"), "{said}");
    assert!(!wal.join(REQUEST_FILE).exists());
    let (_server, mut client) = serve(dir.path(), &[]);
    assert_eq!(client.stat("binlog-generation"), 1);
    assert_eq!(client.stat("current-jobs-ready"), 1);
}

/// What `tuber resync` and `tuber promote` won't leave a request for.
#[test]
fn what_cannot_be_asked_of_a_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    for command in ["promote", "resync"] {
        let (code, said) = ask(dir.path(), &[command]);
        assert_eq!(code, 1, "{said}");
        assert!(said.contains("is not a directory"), "{said}");
    }
    std::fs::create_dir(&wal).unwrap();
    let (code, said) = ask(dir.path(), &["resync"]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("is empty"), "{said}");

    // It would be emptied.
    let (server, _) = serve(dir.path(), &[]);
    let (code, said) = ask(dir.path(), &["resync"]);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("nothing has replaced it"), "{said}");
    drop(server);
    assert!(!wal.join(REQUEST_FILE).exists());
}

#[test]
fn a_copy_that_was_never_whole_is_not_promoted() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    make_a_standbys(&dir.path().join("wal"), false);
    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("never finished"), "{said}");
    refused(dir.path(), &[]);
}

#[test]
fn a_copy_whose_mirror_file_is_unreadable_is_not_promoted() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    std::fs::write(dir.path().join("wal").join(FILE), b"tuber-mirror 1\n").unwrap();
    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("can't be read"), "{said}");
    refused(dir.path(), &[]);
}

/// `tuber check` on `dir`'s WAL: its exit status and report.
fn check(dir: &Path, args: &[&str]) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_tuber"))
        .args(["check", "-b"])
        .arg(dir.join("wal"))
        .arg("--scratch")
        .arg(dir)
        .args(args)
        .output()
        .unwrap();
    (out.status.code().unwrap(), said(&out))
}

#[test]
fn tuber_check_says_a_standbys_copy_needs_promoting_and_shows_the_result() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    // Appended since the last manifest: promoting it cuts it.
    let newest = Store::Wal.path(&wal, *Store::Wal.segments(&wal).unwrap().last().unwrap());
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&newest)
        .unwrap();
    f.write_all(b"part of a record").unwrap();

    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 1, "{report}");
    assert!(
        report.contains("refuses: needs tuber promote (it's a standby's copy)"),
        "{report}"
    );
    assert!(report.contains("2 (ready 1, reserved 1,"), "{report}");

    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 0, "{report}");
    assert!(
        report.contains("opens cleanly, promoting a standby's copy (tuber promote)"),
        "{report}"
    );
    // Asked for already, it needn't be told.
    promote(dir.path());
    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 0, "{report}");
    assert!(report.contains("Changes    none"), "{report}");
    assert!(wal.join(FILE).exists(), "checked on a copy");

    // One with no whole copy refuses, flag or not.
    make_a_standbys(&wal, false);
    let (code, report) = check(dir.path(), &["--promote"]);
    assert_eq!(code, 1, "{report}");
    assert!(report.contains("never finished"), "{report}");
}

/// The other two a start does something about first: one that another server
/// replaced, and one whose promotion was cut short, which nobody has to ask for
/// again.
#[test]
fn tuber_check_says_which_kind_of_directory_it_is() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    let is = |state| {
        let from = PRIMARY.into();
        let file = MirrorFile { from, state };
        file.write(&dir.path().join("wal")).unwrap();
    };
    is(State::Replaced { generation: 6 });
    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 1, "{report}");
    assert!(
        report.contains("refuses: needs tuber promote (another server has replaced it)"),
        "{report}"
    );
    let said = refused(dir.path(), &[]);
    assert!(said.contains("replaced it, at generation 6"), "{said}");

    is(State::Promoting { generation: 7 });
    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 0, "{report}");
    assert!(report.contains("finishing a promotion"), "{report}");
    let (_server, mut client) = serve(dir.path(), &[]);
    assert_eq!(client.stat("binlog-generation"), 7);
}

/// One that failed isn't finished unasked, `--peer` or not: the other server may
/// have come back since. Nor is one that a resync was asked for in place of.
#[test]
fn a_promotion_that_failed_has_to_be_asked_for_again() {
    let dir = tempfile::tempdir().unwrap();
    let wal = dir.path().join("wal");
    standby(dir.path());
    let file = MirrorFile {
        from: PRIMARY.into(),
        state: State::Promoting { generation: 7 },
    };
    file.write(&wal).unwrap();
    let request = Request::new(Ask::Promote {
        skip_corrupt: false,
    });
    request.write(&wal).unwrap();
    request.fail(&wal, "the disk was full").unwrap();
    let left = Request::read(&wal).unwrap();

    let said = refused(dir.path(), &[]);
    for text in ["wasn't: the disk was full", "tuber promote -b", "--peer"] {
        assert!(said.contains(text), "no {text:?} in {said}");
    }
    let (code, report) = check(dir.path(), &[]);
    assert_eq!(code, 1, "{report}");
    assert!(
        report.contains("refuses: needs tuber promote (promoting it failed)"),
        "{report}"
    );
    assert_eq!(Request::read(&wal).unwrap(), left, "the refusal changed it");
    Request::new(Ask::Resync).write(&wal).unwrap();
    let said = refused(dir.path(), &[]);
    assert!(said.contains("a resync was asked for since"), "{said}");

    // Asked again, it's as the first time: not while the other is back.
    let back = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let file = MirrorFile {
        from: back.local_addr().unwrap().to_string(),
        ..file
    };
    file.write(&wal).unwrap();
    let answering = std::thread::spawn(move || {
        let (mut stream, _) = back.accept().unwrap();
        let _ = stream.read(&mut [0; 1024]);
        let body = "{\"state\":\"primary\"}\n";
        write!(stream, "HTTP/1.1 200 OK\r\n\r\n{body}").unwrap();
    });
    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("it's `primary`: stop it first"), "{said}");
    answering.join().unwrap();

    let (code, said) = ask(dir.path(), &["promote"]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("doesn't prove"), "{said}");
    let (_server, mut client) = serve(dir.path(), &[]);
    assert_eq!(client.stat("binlog-generation"), 7);
    assert_eq!(client.stat("current-jobs-reserved"), 1);
}

/// A segment file of a WAL version, with no records.
fn empty_segment(version: u32) -> Vec<u8> {
    let mut segment = b"TWAL".to_vec();
    segment.extend_from_slice(&version.to_le_bytes());
    segment.extend_from_slice(&0u32.to_le_bytes());
    segment
}

/// A standby stopped partway through an update holds segments its list
/// doesn't have, which promoting it removes. What they are is no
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
    promote(dir.path());
    let said = refused(dir.path(), &[]);
    assert!(said.contains("--migrate-wal"), "{said}");
    let (_server, mut client) = serve(dir.path(), &["--migrate-wal"]);
    assert_eq!(client.stat("binlog-generation"), 1);
}

/// A server's newest segment can end in what a crash tore, which a start cuts. A
/// standby's can't: it had fsynced all that it lists. So what can't be read there
/// is lost, and it's not promoted without being told to go on.
#[test]
fn damage_at_the_end_of_a_standbys_copy_is_not_taken_for_a_crashs() {
    let bad = [
        (Store::Wal, false),
        (Store::Wal, true),
        (Store::Toast, false),
    ];
    for (store, zeros) in bad {
        let dir = tempfile::tempdir().unwrap();
        standby(dir.path());
        let wal = dir.path().join("wal");
        let newest = store.segments(&wal).unwrap().pop().unwrap();
        let newest = store.path(&wal, newest);
        let mut bytes = std::fs::read(&newest).unwrap();
        // The last record of the WAL's, or the header of TOAST's only body.
        let at = match store {
            Store::Wal => bytes.len() - 1,
            Store::Toast => bytes.len() - 5000 - 10,
        };
        bytes[at] ^= 0xff;
        if zeros {
            // From where a record starts, or the start doesn't take them for
            // room it hadn't used.
            let (at, _) = records(&newest);
            bytes[*at.last().unwrap() as usize..].fill(0);
        }
        std::fs::write(&newest, &bytes).unwrap();
        let name = newest.file_name().unwrap().to_str().unwrap();
        let mirror = std::fs::read(wal.join(FILE)).unwrap();

        promote(dir.path());
        let said = refused(dir.path(), &[]);
        assert!(said.contains(name), "{said}");
        assert!(said.contains("tuber promote --wal-skip-corrupt"), "{said}");
        assert_eq!(said.contains("only zeros"), zeros, "{said}");
        // Nothing was changed, so it can still be followed on with.
        assert!(std::fs::read(&newest).unwrap() == bytes, "{store:?}");
        assert_eq!(std::fs::read(wal.join(FILE)).unwrap(), mirror);

        let (code, said) = check(dir.path(), &["--promote"]);
        assert_eq!(code, 2, "{said}");
        assert!(said.contains("would lose data"), "{said}");
        let skip = ["--promote", "--wal-skip-corrupt"];
        let (code, said) = check(dir.path(), &skip);
        assert_eq!(code, 2, "{said}");
        assert!(said.contains("cut at byte"), "{said}");
        assert!(!said.contains("what a crash leaves"), "{said}");

        let (code, said) = ask(dir.path(), &["promote", "--wal-skip-corrupt"]);
        assert_eq!(code, 0, "{said}");
        let (_server, mut client) = serve(dir.path(), &[]);
        assert_eq!(client.stat("binlog-generation"), 1, "{store:?}");
        assert_eq!(
            client.stat("current-jobs-ready") + client.stat("current-jobs-reserved"),
            match store {
                Store::Wal => 2,
                Store::Toast => 1,
            }
        );
    }

    // A server's own is started on, as before.
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    let wal = dir.path().join("wal");
    std::fs::remove_file(wal.join(FILE)).unwrap();
    let newest = Store::Wal.segments(&wal).unwrap().pop().unwrap();
    let newest = Store::Wal.path(&wal, newest);
    let len = std::fs::metadata(&newest).unwrap().len();
    let file = std::fs::File::options().write(true).open(&newest).unwrap();
    file.set_len(len - 1).unwrap();
    let (code, said) = check(dir.path(), &[]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("what a crash leaves"), "{said}");
}

/// Nor is what a newer tuber wrote taken for damage, which nothing could be done
/// about by going on without it.
#[test]
fn a_copy_of_a_newer_tubers_files_is_refused_as_that() {
    for (store, magic) in [(Store::Wal, b"TWAL"), (Store::Toast, b"TBOD")] {
        let dir = tempfile::tempdir().unwrap();
        standby(dir.path());
        let wal = dir.path().join("wal");
        let newest = store.segments(&wal).unwrap().pop().unwrap();
        let newest = store.path(&wal, newest);
        let mut bytes = std::fs::read(&newest).unwrap();
        assert_eq!(&bytes[..4], magic);
        bytes[4..8].copy_from_slice(&12u32.to_le_bytes());
        std::fs::write(&newest, bytes).unwrap();
        let mirror = std::fs::read(wal.join(FILE)).unwrap();
        promote(dir.path());
        let said = refused(dir.path(), &[]);
        assert!(said.contains("newer tuber"), "{store:?}: {said}");
        assert!(!said.contains("goes on without"), "{store:?}: {said}");
        assert_eq!(std::fs::read(wal.join(FILE)).unwrap(), mirror);
        let (code, said) = check(dir.path(), &["--promote"]);
        assert_eq!(code, 1, "{store:?}: {said}");
    }
}

/// How a standby checks its copy: on one it has made, in place, which is
/// changed. Nothing else is to be started on so.
#[test]
fn tuber_check_starts_on_a_standbys_own_copy_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    standby(dir.path());
    let wal = dir.path().join("wal");
    let on_copy = |dir: &Path| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tuber"));
        cmd.args(["check", "--on-copy", "--promote", "-b"]).arg(dir);
        let out = cmd.output().unwrap();
        (out.status.code().unwrap(), said(&out))
    };
    let before = std::fs::read(wal.join(FILE)).unwrap();
    let (code, said) = on_copy(&wal);
    assert_eq!(code, 3, "{said}");
    assert!(said.contains("only for a standby's mirror-check"), "{said}");
    assert_eq!(std::fs::read(wal.join(FILE)).unwrap(), before);

    let copy = dir.path().join(CHECK_FOLDER);
    std::fs::rename(&wal, &copy).unwrap();
    let (code, said) = on_copy(&copy);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("opens cleanly, promoting"), "{said}");
    // It has been, and it's for whoever made it to remove.
    assert!(copy.exists() && !copy.join(FILE).exists());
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

        promote(dir.path());
        let said = refused(dir.path(), &[]);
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
        let (code, said) = ask(dir.path(), &["promote", "--wal-skip-corrupt"]);
        assert_eq!(code, 0, "{said}");
        let (server, mut client) = serve(dir.path(), &[]);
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
