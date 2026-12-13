//! A start reads its WAL and TOAST segments from the disk, not from the page
//! cache.
//!
//! After a failed writeback, Linux keeps the pages it couldn't write and marks
//! them clean. A server restarted without a reboot, as a supervisor restarts
//! one that exited 74, then reads data that never reached the disk, trusts it,
//! and appends after it, and the next reboot shows the hole. Tested by hand on
//! dm-flakey (`docs/wal-format.md`, "Starting after a failed write"). A failing
//! device takes root, so these tests check the part a user can see: each open
//! leaves its segments out of the cache before it reads them, which it can
//! only do by writing out pages still waiting for the disk and then dropping
//! them all. Opening reads little (the WAL a header per segment, TOAST a header
//! per body), so most of a segment is still out of the cache afterwards.
#![cfg(target_os = "linux")]

use std::fs::{self, File};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tuber::body_store::BodyStore;
use tuber::job::{BodyId, BodyRef, Job};
use tuber::wal::{Wal, WalConfig};

const TOAST_SEGMENT_SIZE: u64 = 64 * 1024 * 1024;

/// A directory on the build's own disk. /tmp is often tmpfs, where a file's
/// cached pages are the file and can't be dropped.
fn disk_dir(name: &str) -> Option<tempfile::TempDir> {
    let dir = tempfile::Builder::new()
        .prefix(name)
        .tempdir_in(env!("CARGO_TARGET_TMPDIR"))
        .unwrap();
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    let path = std::ffi::CString::new(dir.path().as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: a valid C string and a statfs to fill.
    assert_eq!(unsafe { libc::statfs(path.as_ptr(), &mut st) }, 0);
    const TMPFS_MAGIC: i64 = 0x0102_1994;
    if st.f_type as i64 == TMPFS_MAGIC {
        eprintln!("skipped: {} is on tmpfs", dir.path().display());
        return None;
    }
    Some(dir)
}

/// The segment files in `dir` whose names start with `prefix`.
fn segments(dir: &Path, prefix: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_string_lossy().starts_with(prefix))
        .collect();
    v.sort();
    assert!(!v.is_empty(), "no {prefix}* segments in {}", dir.display());
    v
}

/// (pages in the page cache, pages) over `files`.
fn cached_pages(files: &[PathBuf]) -> (usize, usize) {
    // SAFETY: sysconf has no preconditions.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as usize;
    let (mut cached, mut total) = (0, 0);
    for path in files {
        let f = File::open(path).unwrap();
        let len = f.metadata().unwrap().len() as usize;
        if len == 0 {
            continue;
        }
        let pages = len.div_ceil(page);
        let mut vec = vec![0u8; pages];
        // SAFETY: maps `len` bytes of an open file read-only, asks which of
        // its pages are in the page cache, and unmaps it again.
        unsafe {
            let addr = libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                f.as_raw_fd(),
                0,
            );
            assert_ne!(addr, libc::MAP_FAILED);
            let rc = libc::mincore(addr, len, vec.as_mut_ptr());
            libc::munmap(addr, len);
            assert_eq!(rc, 0, "mincore: {}", std::io::Error::last_os_error());
        }
        cached += vec.iter().filter(|b| *b & 1 == 1).count();
        total += pages;
    }
    (cached, total)
}

/// Read `files` whole, so all their pages are cached.
fn read_whole(files: &[PathBuf]) {
    for path in files {
        let mut buf = Vec::new();
        File::open(path).unwrap().read_to_end(&mut buf).unwrap();
    }
}

/// Assert that `open` dropped most of `files` from the cache, having checked
/// that they were all cached before.
fn assert_open_reads_disk(files: &[PathBuf], what: &str, open: impl FnOnce()) {
    read_whole(files);
    let (before, pages) = cached_pages(files);
    assert!(
        pages >= 512,
        "{what}: only {pages} pages; too small to tell"
    );
    assert!(
        before * 10 >= pages * 9,
        "{what}: only {before} of {pages} pages cached before the open, so the test can't tell"
    );
    open();
    let (after, _) = cached_pages(files);
    assert!(
        after * 2 < pages,
        "{what}: {after} of {pages} pages still cached after the open, so it read the cache, \
         which after a failed writeback holds data that never reached the disk"
    );
}

fn job(id: u64) -> Job {
    let mut job = Job::new(
        id,
        100,
        Duration::ZERO,
        Duration::from_secs(30),
        Vec::new(),
        "page-cache",
    );
    job.body = BodyRef::External(BodyId(id), Some(0));
    job
}

/// A WAL of about 3 MiB in one segment; synced unless `sync` is false, when
/// the writes since the open are left in the cache for the kernel to write.
fn write_wal(dir: &Path, sync: bool) {
    let mut wal = Wal::open(dir, WalConfig::default()).unwrap();
    for id in 1..=30_000 {
        wal.write_put(&mut job(id)).unwrap();
    }
    if sync {
        wal.sync().unwrap();
    }
}

/// Eight 1 MiB bodies; synced unless `sync` is false.
fn write_toast(dir: &Path, sync: bool) {
    let store = BodyStore::open(dir, TOAST_SEGMENT_SIZE).unwrap();
    for i in 0..8u8 {
        store.write_body(&vec![i; 1024 * 1024]).unwrap();
    }
    if sync {
        store.fsync().unwrap();
    }
}

#[test]
fn wal_open_reads_synced_segments_from_disk() {
    let Some(dir) = disk_dir("wal-synced") else {
        return;
    };
    write_wal(dir.path(), true);
    let files = segments(dir.path(), "binlog.");
    assert_open_reads_disk(&files, "WAL", || {
        Wal::open(dir.path(), WalConfig::default()).unwrap();
    });
}

#[test]
fn wal_open_reads_unsynced_segments_from_disk() {
    let Some(dir) = disk_dir("wal-unsynced") else {
        return;
    };
    write_wal(dir.path(), false);
    let files = segments(dir.path(), "binlog.");
    assert_open_reads_disk(&files, "WAL, unsynced", || {
        Wal::open(dir.path(), WalConfig::default()).unwrap();
    });
}

#[test]
fn toast_open_reads_synced_segments_from_disk() {
    let Some(dir) = disk_dir("toast-synced") else {
        return;
    };
    write_toast(dir.path(), true);
    let files = segments(dir.path(), "body.");
    assert_open_reads_disk(&files, "TOAST", || {
        BodyStore::open(dir.path(), TOAST_SEGMENT_SIZE).unwrap();
    });
}

#[test]
fn toast_open_reads_unsynced_segments_from_disk() {
    let Some(dir) = disk_dir("toast-unsynced") else {
        return;
    };
    write_toast(dir.path(), false);
    let files = segments(dir.path(), "body.");
    assert_open_reads_disk(&files, "TOAST, unsynced", || {
        BodyStore::open(dir.path(), TOAST_SEGMENT_SIZE).unwrap();
    });
}
