//! The mirror's link in one process: a primary's end over a directory this
//! writes segments in, and a standby's, over a pipe that can be cut.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream, duplex, split};
use tokio::task::JoinHandle;
use tuber::ee::replication::check::copy_to;
use tuber::ee::replication::copy::Copy;
use tuber::ee::replication::follower::{Ended, Progress, mirror};
use tuber::ee::replication::primary::{Door, Primary};
use tuber::ee::replication::wire::{Frame, Hello, LINK_VERSION, read_frame, write_frame};
use tuber::ee::replication::{MIRROR_PATH, MIRROR_PROTOCOL, Timing};
use tuber::http::{NotUpgraded, request_upgrade};
use tuber::mirror::{Durable, Hub, Reports, Store};
use tuber::server::Status;
use tuber::standby::{Ask, DirId, MirrorFile, Request, State};
use tuber::wal::DirLock;

/// How long to wait for what should come soon.
const PATIENCE: Duration = Duration::from_secs(10);
const TIMING: Timing = Timing {
    beat: Duration::from_millis(20),
    silence: Duration::from_millis(400),
};

/// Every primary's here, unless a test is about that.
const ID: DirId = DirId([7; 16]);

/// A primary's files, as this test writes them, and its end of the link.
struct Files {
    dir: tempfile::TempDir,
    hub: Arc<Hub>,
    end: Arc<Primary>,
    door: Arc<Door>,
    generation: u32,
}

impl Files {
    fn new() -> Files {
        Files::with_id(ID)
    }

    fn with_id(id: DirId) -> Files {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("toast")).unwrap();
        let hub = Hub::new();
        hub.set_id(id);
        let end = Primary::new(dir.path(), Arc::clone(&hub), TIMING, None);
        let door = Door::new(Arc::new(Status::default()));
        door.leads_to(Some(Arc::clone(&end)));
        Files {
            dir,
            hub,
            end,
            door,
            generation: 0,
        }
    }

    /// Add `len` bytes to a segment, each different from another primary's.
    fn write(&self, store: Store, seq: u64, len: usize) {
        use std::io::Write;
        let path = store.path(self.dir.path(), seq);
        let new = !path.exists();
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        if new {
            let (magic, version): (&[u8], u32) = match store {
                Store::Wal => (b"TWAL", 10),
                Store::Toast => (b"TBOD", 2),
            };
            let mut head = magic.to_vec();
            head.extend_from_slice(&version.to_le_bytes());
            head.extend_from_slice(&self.generation.to_le_bytes());
            file.write_all(&head).unwrap();
        }
        let salt = self.dir.path().as_os_str().len() as u64 ^ self as *const _ as u64;
        let bytes: Vec<u8> = (0..len as u64)
            .map(|i| ((i ^ salt ^ seq).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 56) as u8)
            .collect();
        file.write_all(&bytes).unwrap();
    }

    fn remove(&self, store: Store, seq: u64) {
        std::fs::remove_file(store.path(self.dir.path(), seq)).unwrap();
    }

    /// Publish everything in the files as durable. Its number.
    fn publish(&self) -> u64 {
        let of = |store: Store| -> Vec<Durable> {
            (store.segments(self.dir.path()).unwrap().into_iter())
                .map(|seq| Durable {
                    seq,
                    len: std::fs::metadata(store.path(self.dir.path(), seq))
                        .unwrap()
                        .len(),
                })
                .collect()
        };
        (self.hub).publish(self.generation, of(Store::Wal), of(Store::Toast));
        self.hub.latest().number
    }

    /// A connection to its end: the other side of the pipe, which breaks when
    /// it's dropped.
    fn connect(&self) -> DuplexStream {
        let (theirs, ours) = duplex(64 * 1024);
        let door = Arc::clone(&self.door);
        tokio::spawn(async move {
            let (reader, writer) = split(ours);
            door.connection(reader, writer, "standby:1".into()).await;
        });
        theirs
    }

    fn status(&self) -> String {
        self.end.status()
    }
}

/// A standby connected to a primary, and how far it's got.
struct Standby {
    progress: Arc<Progress>,
    running: JoinHandle<(Copy, Ended)>,
}

impl Standby {
    fn start(copy: Copy, stream: DuplexStream) -> Standby {
        let progress = Arc::new(Progress::new());
        let got = Arc::clone(&progress);
        let running = tokio::spawn(async move {
            let (reader, mut writer) = split(stream);
            let mut reader = BufReader::new(reader);
            let asked =
                request_upgrade(&mut reader, &mut writer, "p", MIRROR_PATH, MIRROR_PROTOCOL);
            if let Err(e) = asked.await {
                return (copy, Ended::Link(e.to_string()));
            }
            mirror(copy, &mut reader, &mut writer, TIMING, &got, None).await
        });
        Standby { progress, running }
    }

    async fn holds(&self, number: u64) {
        wait_for(&format!("the standby to hold {number}"), || {
            self.progress.number() >= number
        })
        .await;
    }

    async fn ended(self) -> (Copy, Ended) {
        let ended = tokio::time::timeout(PATIENCE, self.running).await;
        ended.expect("the link never ended").unwrap()
    }

    /// Drop its connection, without a word.
    async fn cut(self) {
        self.running.abort();
        let _ = self.running.await;
    }
}

async fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
    let waiting = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    (tokio::time::timeout(PATIENCE, waiting).await)
        .unwrap_or_else(|_| panic!("waited too long for {what}"));
}

/// The copy in `dir`, once the receiver before has let it go.
async fn open(dir: &Path) -> Copy {
    let mut lock = None;
    wait_for("the last receiver to end", || {
        lock = DirLock::take(dir).ok();
        lock.is_some()
    })
    .await;
    Copy::open(lock.unwrap(), dir, "p").unwrap()
}

/// As `tuber resync` leaves it.
fn ask_to_resync(dir: &Path) {
    Request::new(Ask::Resync).write(dir).unwrap();
}

fn assert_same(primary: &Files, standby: &Path) {
    for store in [Store::Wal, Store::Toast] {
        let seqs = store.segments(primary.dir.path()).unwrap();
        assert_eq!(store.segments(standby).unwrap(), seqs, "{store:?}");
        for seq in seqs {
            let read = |dir: &Path| std::fs::read(store.path(dir, seq)).unwrap();
            assert!(
                read(primary.dir.path()) == read(standby),
                "{store:?} segment {seq} differs"
            );
        }
    }
}

#[tokio::test]
async fn a_standby_gets_everything_then_each_change() {
    let primary = Files::new();
    primary.write(Store::Toast, 0, 700_000);
    primary.write(Store::Wal, 1, 5000);
    primary.write(Store::Wal, 2, 100);
    primary.publish();
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    standby.holds(1).await;
    assert_same(&primary, dir.path());

    primary.write(Store::Wal, 2, 300);
    primary.write(Store::Toast, 0, 10);
    standby.holds(primary.publish()).await;
    assert_same(&primary, dir.path());

    // Compacted and collected: what's gone here goes there.
    primary.write(Store::Toast, 1, 50);
    primary.write(Store::Wal, 3, 50);
    primary.remove(Store::Wal, 1);
    primary.remove(Store::Toast, 0);
    let last = primary.publish();
    // The primary knows at once that it has something new to send.
    assert!(primary.status().contains(r#""up_to_date":false"#));
    standby.holds(last).await;
    assert_same(&primary, dir.path());
    wait_for("the primary to hear it", || {
        let status = primary.status();
        status.contains(r#""up_to_date":true"#) && status.contains(r#""to_send_bytes":0"#)
    })
    .await;
    assert!(primary.hub.sent_all(PATIENCE).await);
}

/// A manifest can name a segment that's removed before it's sent. The next one
/// doesn't, and is sent instead.
#[tokio::test]
async fn a_segment_removed_before_it_was_sent_is_left_out() {
    let primary = Files::new();
    primary.write(Store::Toast, 0, 100);
    primary.write(Store::Wal, 1, 100);
    primary.write(Store::Wal, 2, 100);
    primary.publish();
    primary.remove(Store::Wal, 1);
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    // It has the rest, but no manifest to be yet.
    tokio::time::sleep(TIMING.beat * 5).await;
    assert_eq!(standby.progress.number(), 0);
    standby.holds(primary.publish()).await;
    assert_same(&primary, dir.path());
}

/// A segment none of which is durable yet is still in the manifest, and so in
/// the copy.
#[tokio::test]
async fn a_segment_with_nothing_durable_is_copied_empty() {
    let primary = Files::new();
    primary.write(Store::Wal, 1, 100);
    std::fs::write(Store::Wal.path(primary.dir.path(), 2), b"").unwrap();
    let dir = tempfile::tempdir().unwrap();
    primary.publish();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    standby.holds(1).await;
    assert_same(&primary, dir.path());
}

/// One that stays missing isn't compaction's doing. The link ends, for the
/// logs to say so, rather than wait for ever.
#[tokio::test]
async fn a_segment_that_stays_missing_ends_the_link() {
    let primary = Files::new();
    primary.write(Store::Wal, 1, 100);
    primary.write(Store::Wal, 2, 100);
    primary.publish();
    primary.remove(Store::Wal, 1);
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    let publishing = async {
        for n in 1..u64::MAX {
            // As a server does that's busy: segment 1 is still listed.
            let wal = [(1, 112), (2, 112 + n)].map(|(seq, len)| Durable { seq, len });
            primary.hub.publish(0, wal.to_vec(), vec![]);
            tokio::time::sleep(TIMING.beat).await;
        }
    };
    tokio::select! {
        (_, ended) = standby.ended() => assert!(matches!(ended, Ended::Link(_)), "{ended:?}"),
        _ = publishing => unreachable!(),
    }
}

/// Cut off partway through a copy, a standby goes on from the segments it has
/// whole, though the primary has removed and made others meanwhile.
#[tokio::test]
async fn a_standby_cut_off_partway_goes_on() {
    let primary = Files::new();
    for seq in 0..6 {
        primary.write(Store::Toast, seq, 400_000);
    }
    primary.write(Store::Wal, 1, 100_000);
    primary.publish();
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    let some = || Store::Toast.segments(dir.path()).unwrap().len() >= 3;
    wait_for("part of a copy", some).await;
    standby.cut().await;

    primary.remove(Store::Toast, 0);
    primary.remove(Store::Toast, 4);
    primary.write(Store::Toast, 5, 1000);
    primary.write(Store::Toast, 6, 1000);
    let last = primary.publish();
    let copy = open(dir.path()).await;
    assert!(copy.held().is_none() || copy.segments().unwrap().len() >= 7);
    assert!(copy.segments().unwrap().len() >= 2, "it kept nothing");
    let standby = Standby::start(copy, primary.connect());
    standby.holds(last).await;
    assert_same(&primary, dir.path());
}

/// Each end takes the other for gone when it says nothing, as one whose
/// process hangs does: the connection itself stays up.
#[tokio::test]
async fn each_end_drops_one_that_says_nothing() {
    let primary = Files::new();
    primary.write(Store::Wal, 1, 100);
    primary.publish();

    // A standby that says hello, then nothing.
    let (reader, mut writer) = split(primary.connect());
    let mut reader = BufReader::new(reader);
    request_upgrade(&mut reader, &mut writer, "p", MIRROR_PATH, MIRROR_PROTOCOL)
        .await
        .unwrap();
    let hello = Hello {
        link: LINK_VERSION,
        wal_version: 11,
        toast_version: 2,
        ..Hello::default()
    };
    write_frame(&mut writer, &Frame::Hello(hello))
        .await
        .unwrap();
    assert_eq!(read_frame(&mut reader).await.unwrap(), Frame::Welcome(ID));
    assert!(primary.status().contains(r#""connected":true"#));
    wait_for("the primary to drop it", || {
        primary.status().contains(r#""connected":false"#)
    })
    .await;
    assert!(primary.status().contains(r#""disconnects":1"#));

    // A primary that takes a standby on, then says nothing.
    let (theirs, ours) = duplex(64 * 1024);
    let hung = tokio::spawn(async move {
        let (reader, mut writer) = split(ours);
        let mut reader = BufReader::new(reader);
        tuber::http::accept(&mut reader, &mut writer).await;
        tuber::http::switch(&mut writer, MIRROR_PROTOCOL)
            .await
            .unwrap();
        read_frame(&mut reader).await.unwrap();
        write_frame(&mut writer, &Frame::Welcome(ID)).await.unwrap();
        std::future::pending::<()>().await;
    });
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, theirs);
    let (_, ended) = standby.ended().await;
    assert!(
        matches!(&ended, Ended::Link(why) if why.contains("nothing heard")),
        "{ended:?}"
    );
    hung.abort();
}

/// What a standby is told that can't follow, and whether `tuber resync` would do.
async fn refusal(primary: &Files, copy: Copy) -> (Copy, bool, String) {
    let (copy, ended) = Standby::start(copy, primary.connect()).ended().await;
    match ended {
        Ended::Refused { resync, why } => (copy, resync, why),
        other => panic!("not refused: {other:?}"),
    }
}

#[tokio::test]
async fn a_copy_of_another_primary_is_refused_until_it_is_emptied() {
    let (one, other) = (Files::new(), Files::new());
    for primary in [&one, &other] {
        primary.write(Store::Wal, 1, 9000);
        primary.publish();
    }
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, one.connect());
    standby.holds(1).await;
    standby.cut().await;

    // The same length, but other bytes.
    let copy = open(dir.path()).await;
    let (copy, resync, why) = refusal(&other, copy).await;
    assert!(resync && why.contains("isn't the start of"), "{why}");
    assert_same(&one, dir.path());

    // Longer than that one's, as an old primary's is after a failover.
    let short = Files::new();
    short.write(Store::Wal, 1, 10);
    short.publish();
    let (copy, resync, why) = refusal(&short, copy).await;
    assert!(resync && why.contains("9012 bytes"), "{why}");

    // Newer than any of that one's.
    let old = Files::new();
    old.write(Store::Wal, 0, 10);
    old.publish();
    let (mut copy, resync, why) = refusal(&old, copy).await;
    assert!(resync && why.contains("newer than any"), "{why}");
    assert_same(&one, dir.path());

    // Not on the primary's word alone.
    copy.give_up(why);
    let (copy, ended) = Standby::start(copy, other.connect()).ended().await;
    assert!(
        matches!(&ended, Ended::Link(why) if why.contains("nobody asks for that")),
        "{ended:?}"
    );
    assert_same(&one, dir.path());

    ask_to_resync(dir.path());
    let standby = Standby::start(copy, other.connect());
    standby.holds(1).await;
    assert_same(&other, dir.path());
    assert_eq!(Request::read(dir.path()).unwrap(), None);
}

/// A copy takes its primary's id, and then follows no other queue's, asked to
/// be emptied or not: the address is wrong, and it's the only standby of the
/// right one.
#[tokio::test]
async fn a_copy_follows_only_the_queue_it_began_with() {
    let (one, other) = (Files::new(), Files::with_id(DirId([8; 16])));
    for primary in [&one, &other] {
        primary.write(Store::Wal, 1, 9000);
        primary.publish();
    }
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, one.connect());
    standby.holds(1).await;
    assert_eq!(standby.progress.id(), Some(ID));
    standby.cut().await;
    assert_eq!(DirId::read(dir.path()).unwrap(), Some(ID));

    ask_to_resync(dir.path());
    let copy = open(dir.path()).await;
    let (_, resync, why) = refusal(&other, copy).await;
    assert!(!resync && why.contains("another queue's"), "{why}");
    assert_same(&one, dir.path());
}

/// A server that's changed what it is: those connected to it as a primary have
/// to come again, and are told it isn't one.
#[tokio::test]
async fn a_server_that_is_no_longer_a_primary_drops_its_standby() {
    let primary = Files::new();
    primary.write(Store::Wal, 1, 100);
    primary.publish();
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    standby.holds(1).await;

    primary.door.leads_to(None);
    let (copy, ended) = standby.ended().await;
    assert!(matches!(ended, Ended::Link(_)), "{ended:?}");
    let (copy, ended) = Standby::start(copy, primary.connect()).ended().await;
    assert!(
        matches!(&ended, Ended::Link(why) if why.contains("503 Not a primary")),
        "{ended:?}"
    );

    primary.door.leads_to(Some(Arc::clone(&primary.end)));
    primary.write(Store::Wal, 1, 100);
    let last = primary.publish();
    Standby::start(copy, primary.connect()).holds(last).await;
    assert_same(&primary, dir.path());
}

/// Copying everything again wouldn't help either of these, and would throw
/// away the newer copy in the first.
#[tokio::test]
async fn an_older_primary_and_an_older_standby_are_refused() {
    let mut primary = Files::new();
    primary.generation = 2;
    primary.write(Store::Wal, 1, 100);
    primary.publish();
    let dir = tempfile::tempdir().unwrap();
    let standby = Standby::start(open(dir.path()).await, primary.connect());
    standby.holds(1).await;
    assert_eq!(standby.progress.generation(), Some(2));
    standby.cut().await;

    let old = Files::new();
    old.write(Store::Wal, 1, 100);
    old.publish();
    let copy = open(dir.path()).await;
    let (_, resync, why) = refusal(&old, copy).await;
    assert!(!resync && why.contains("generation 2"), "{why}");

    // Nor may a resync empty a server that was promoted for the old primary it
    // replaced.
    let promoted = Files {
        generation: 1,
        ..Files::new()
    };
    promoted.write(Store::Wal, 7, 100);
    was_replaced(promoted.dir.path(), 1);
    ask_to_resync(promoted.dir.path());
    let (_, resync, why) = refusal(&old, open(promoted.dir.path()).await).await;
    assert!(!resync && why.contains("generation 1"), "{why}");
    assert!(Store::Wal.path(promoted.dir.path(), 7).exists());

    // The standby's tuber can't read what this primary writes.
    for (hello, expected) in [
        (
            Hello {
                link: LINK_VERSION,
                wal_version: 9,
                toast_version: 2,
                ..Hello::default()
            },
            "upgrade the standby first",
        ),
        (
            Hello {
                link: LINK_VERSION + 1,
                ..Hello::default()
            },
            "run the same release on both",
        ),
    ] {
        let (reader, mut writer) = split(old.connect());
        let mut reader = BufReader::new(reader);
        request_upgrade(&mut reader, &mut writer, "p", MIRROR_PATH, MIRROR_PROTOCOL)
            .await
            .unwrap();
        write_frame(&mut writer, &Frame::Hello(hello))
            .await
            .unwrap();
        match read_frame(&mut reader).await.unwrap() {
            Frame::Refused { resync: false, why } => assert!(why.contains(expected), "{why}"),
            other => panic!("not refused: {other:?}"),
        }
        // For its place to be free for the next.
        drop((reader, writer));
        wait_for("it to go", || old.status().contains(r#""connected":false"#)).await;
    }
}

/// One standby at a time, and none before there's anything to send.
#[tokio::test]
async fn a_primary_takes_one_standby_and_only_once_it_has_started() {
    let primary = Files::new();
    let ask = |stream: DuplexStream| async {
        let (reader, mut writer) = split(stream);
        let mut reader = BufReader::new(reader);
        let asked =
            request_upgrade(&mut reader, &mut writer, "p", MIRROR_PATH, MIRROR_PROTOCOL).await;
        let code = asked.map_err(|e| NotUpgraded::of(&e).unwrap().code);
        (code, reader, writer)
    };
    assert_eq!(ask(primary.connect()).await.0, Err(503));

    primary.write(Store::Wal, 1, 100);
    primary.publish();
    let first = ask(primary.connect()).await;
    assert_eq!(first.0, Ok(()));
    assert_eq!(ask(primary.connect()).await.0, Err(503));
    drop(first);
    wait_for("the first to go", || {
        primary.status().contains(r#""connected":false"#)
    })
    .await;
    assert_eq!(ask(primary.connect()).await.0, Ok(()));

    // Anything else that comes to the port gets an answer in HTTP.
    let mut stream = primary.connect();
    stream
        .write_all(b"GET /tuber HTTP/1.1\r\nHost: p\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    assert!(answer.starts_with("HTTP/1.1 4"), "{answer}");
}

/// Write down that `dir`'s server was replaced.
fn was_replaced(dir: &Path, generation: u32) {
    let file = MirrorFile {
        from: "p".into(),
        state: State::Replaced { generation },
    };
    file.write(dir).unwrap();
}

/// A directory that isn't a copy, or is a damaged one, is left alone until a
/// resync is asked for. Then, nothing goes until there's a primary to copy.
#[tokio::test]
async fn only_a_resync_empties_a_directory_and_only_once_there_is_a_primary() {
    let old = Files::new();
    old.write(Store::Wal, 5, 100);
    old.write(Store::Toast, 3, 100);
    // Not even then, if it's a primary's.
    ask_to_resync(old.dir.path());
    let lock = DirLock::take(old.dir.path()).unwrap();
    let refused = Copy::open(lock, old.dir.path(), "p").err().unwrap();
    assert!(refused.to_string().contains("is a primary's"), "{refused}");

    was_replaced(old.dir.path(), 1);
    let copy = open(old.dir.path()).await;
    assert_eq!(copy.state(), "replaced");
    assert!(copy.unfit().unwrap().contains("replaced it"));
    assert!(copy.segments().unwrap().is_empty());
    assert!(Store::Wal.path(old.dir.path(), 5).exists());

    let new = Files::new();
    new.write(Store::Wal, 1, 200);
    new.publish();
    let standby = Standby::start(copy, new.connect());
    standby.holds(1).await;
    assert_eq!(standby.progress.state(), "standby");
    assert_same(&new, old.dir.path());
    standby.cut().await;
    assert_eq!(Request::read(old.dir.path()).unwrap(), None);

    // Healthy, it isn't emptied, and whoever asked is told.
    ask_to_resync(old.dir.path());
    let copy = open(old.dir.path()).await;
    assert_eq!(copy.segments().unwrap().len(), 1);
    let standby = Standby::start(copy, new.connect());
    standby.holds(1).await;
    standby.cut().await;
    let asked = Request::read(old.dir.path()).unwrap().unwrap();
    assert!(asked.failed.unwrap().contains("can follow p as it is"));

    // A segment it lists is gone.
    std::fs::remove_file(Store::Wal.path(old.dir.path(), 1)).unwrap();
    let copy = open(old.dir.path()).await;
    assert_eq!(copy.state(), "standby");
    let why = copy.unfit().unwrap();
    assert!(why.contains("tuber resync"), "{why}");
    let State::Following(held) = MirrorFile::read(old.dir.path()).unwrap().state else {
        panic!("still a standby's");
    };
    assert_eq!(held.wal.len(), 1, "nothing changed");
    ask_to_resync(old.dir.path());
    let standby = Standby::start(copy, new.connect());
    standby.holds(1).await;
    assert_same(&new, old.dir.path());
}

/// A copy made for a check while the standby is being written is some
/// manifest's, whole, and the standby doesn't wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_to_check_is_what_was_listed_though_the_standby_goes_on() {
    let primary = Files::new();
    let standby = tempfile::tempdir().unwrap();
    primary.write(Store::Wal, 1, 50_000);
    primary.write(Store::Toast, 0, 90_000);
    primary.publish();
    let link = Standby::start(open(standby.path()).await, primary.connect());
    link.holds(1).await;

    let to = standby.path().join("mirror-check");
    let done = Arc::new(AtomicBool::new(false));
    let copied = Arc::new(AtomicUsize::new(0));
    let copying = {
        let (dir, to) = (standby.path().to_path_buf(), to.clone());
        let (done, copied) = (Arc::clone(&done), Arc::clone(&copied));
        std::thread::spawn(move || {
            let mut copies = Vec::new();
            while !done.load(Ordering::Relaxed) {
                assert!(copy_to(&dir, &to, 0, &AtomicBool::new(false)).unwrap());
                // By its own list, so one that's shorter would show.
                let State::Following(held) = MirrorFile::read(&to).unwrap().state else {
                    panic!("it isn't a standby's");
                };
                let mut segments = Vec::new();
                for store in [Store::Wal, Store::Toast] {
                    let seqs: Vec<u64> = held.segments(store).iter().map(|s| s.seq).collect();
                    assert_eq!(store.segments(&to).unwrap(), seqs, "{store:?}");
                    for s in held.segments(store) {
                        let bytes = std::fs::read(store.path(&to, s.seq)).unwrap();
                        assert_eq!(bytes.len() as u64, s.len, "{store:?} {}", s.seq);
                        segments.push((store, s.seq, crc32fast::hash(&bytes), s.len));
                    }
                }
                assert_eq!(DirId::read(&to).unwrap(), Some(ID));
                copies.push(segments);
                copied.fetch_add(1, Ordering::Relaxed);
            }
            copies
        })
    };
    // Each segment is added to for a while, and then goes.
    let mut all = std::collections::HashMap::new();
    let started = std::time::Instant::now();
    let mut rounds = 0;
    while rounds < 30 || copied.load(Ordering::Relaxed) < 5 {
        // Each waits for the disk several times, which others may be busy with.
        assert!(started.elapsed() < 6 * PATIENCE, "it's very slow");
        rounds += 1;
        for (store, keep) in [(Store::Wal, 3), (Store::Toast, 2)] {
            let newest = 1 + rounds / 3;
            primary.write(store, newest, 7_000);
            if let Some(old) = newest.checked_sub(keep)
                && store.path(primary.dir.path(), old).exists()
            {
                let bytes = std::fs::read(store.path(primary.dir.path(), old)).unwrap();
                all.insert((store, old), bytes);
                primary.remove(store, old);
            }
        }
        let number = primary.publish();
        link.holds(number).await;
    }
    done.store(true, Ordering::Relaxed);
    let copies = tokio::task::spawn_blocking(|| copying.join().unwrap());
    let copies = copies.await.unwrap();
    for store in [Store::Wal, Store::Toast] {
        for seq in store.segments(primary.dir.path()).unwrap() {
            let bytes = std::fs::read(store.path(primary.dir.path(), seq)).unwrap();
            all.insert((store, seq), bytes);
        }
    }
    for (store, seq, crc, len) in copies.iter().flatten() {
        let whole = &all[&(*store, *seq)];
        let same = crc32fast::hash(&whole[..*len as usize]) == *crc;
        assert!(same, "{store:?} segment {seq} differs");
    }
}

/// A check doesn't fill the disk, stops when it's told to, and waits for a
/// whole copy.
#[tokio::test]
async fn a_copy_to_check_is_only_made_of_a_whole_one_and_with_room_for_it() {
    let primary = Files::new();
    let standby = tempfile::tempdir().unwrap();
    let to = standby.path().join("mirror-check");
    let go = AtomicBool::new(false);
    assert!(
        !copy_to(standby.path(), &to, 0, &go).unwrap(),
        "nothing yet"
    );

    primary.write(Store::Wal, 1, 1000);
    primary.publish();
    let link = Standby::start(open(standby.path()).await, primary.connect());
    link.holds(1).await;
    link.cut().await;
    let full = copy_to(standby.path(), &to, u64::MAX, &go).unwrap_err();
    assert_eq!(full.kind(), std::io::ErrorKind::StorageFull, "{full}");
    assert!(full.to_string().contains("is free"), "{full}");
    assert!(!to.exists());
    let stopped = AtomicBool::new(true);
    assert!(!copy_to(standby.path(), &to, 0, &stopped).unwrap());
    assert!(copy_to(standby.path(), &to, 0, &go).unwrap());

    // Listed, but gone from the disk: the start on the copy is to find that.
    std::fs::remove_file(Store::Wal.path(standby.path(), 1)).unwrap();
    assert!(copy_to(standby.path(), &to, 0, &go).unwrap());
    assert!(Store::Wal.segments(&to).unwrap().is_empty());
    was_replaced(standby.path(), 3);
    assert!(!copy_to(standby.path(), &to, 0, &go).unwrap());
}
