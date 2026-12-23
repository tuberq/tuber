//! A start reads its segments from the disk, not from the page cache.
//!
//! After a failed writeback, Linux keeps the pages it couldn't write and
//! marks them clean. A process restarted without a reboot then reads data
//! that never reached the disk. A server that exits 74 after a failed fsync
//! is restarted in exactly that way, by its supervisor. Its start would
//! trust WAL records and TOAST bodies that aren't on the disk, append after
//! them, and leave a hole for the next reboot to find. In a TOAST segment
//! the hole comes before the recovery point. In the WAL it lands in what is
//! by then an older segment. Either way the start after the reboot refuses
//! to run, and starting past the hole loses everything written after it
//! (`docs/wal-format.md`, "Starting after a failed write"). So before a
//! start reads a segment, [`drop_cached`] makes the cache match the disk.

use crate::body_store::{fsync_dir, fsync_file};
use std::fs::{self, File};
use std::io;
use std::path::Path;

/// Write out, then drop from the page cache, every file in `dir` whose name
/// starts with `prefix` (`""` for every file), so the next read of them
/// comes from the disk.
///
/// - The fsync writes out pages still waiting for the disk.
///   `POSIX_FADV_DONTNEED` drops only pages already written, and for the
///   rest only starts the write. A sealed segment whose write then failed
///   would never be fsynced again, so nothing would report it. The fsync
///   also reports, once, a failed write that no one has been told about,
///   for example one the previous process died before syncing. That start
///   refuses. The next start, the error having been reported, reads what
///   the disk has.
/// - `POSIX_FADV_DONTNEED` then drops the file's pages, including those a
///   failed writeback left marked clean. A filesystem that refuses the
///   advice gets a warning, not a refusal. Only on Linux, which is where the
///   failed writeback has been seen; macOS has no `posix_fadvise`.
/// - The fsync of `dir` does for names what the first does for bytes. A
///   server killed just after it created a segment, or removed one, left a
///   folder that says so and a disk that may not. The next start appends to
///   that segment, and a power cut could then take the whole file.
///
/// A missing `dir` is fine: it's a first start. So is a read-only volume,
/// which `tuber check` may be given (`unless_read_only`).
pub fn drop_cached(dir: &Path, prefix: &str) -> io::Result<()> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_file() || !entry.file_name().to_string_lossy().starts_with(prefix)
        {
            continue;
        }
        let path = entry.path();
        let context = |what: &str, e: io::Error| {
            io::Error::new(e.kind(), format!("{what} {}: {e}", path.display()))
        };
        let file = File::open(&path).map_err(|e| context("opening", e))?;
        unless_read_only(fsync_file(&path, || file.sync_all())).map_err(|e| context("fsync", e))?;
        // The fsync, not this, is what says the disk is failing. A filesystem
        // that won't take the advice is read as before.
        if let Err(e) = forget(&file) {
            tracing::warn!(
                "{}; reading it through the page cache",
                context("dropping the cached pages of", e)
            );
        }
    }
    unless_read_only(fsync_dir(dir))
        .map_err(|e| io::Error::new(e.kind(), format!("fsync {}: {e}", dir.display())))
}

/// Drop what's cached of `file` and already on the disk, so the next read of it
/// comes from there. Does nothing but on Linux.
pub fn forget(file: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `file` is open for the duration of the call.
        let rc = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
    }
    let _ = file;
    Ok(())
}

/// An fsync's result, but fine if macOS refused it because the volume is
/// read-only: nothing there can be waiting for the disk. Linux answers such
/// an fsync with success, and gives this error when it has stopped writing to
/// a failing disk, so there it stays an error.
fn unless_read_only(fsync: io::Result<()>) -> io::Result<()> {
    match fsync {
        Err(e) if cfg!(target_os = "macos") && e.kind() == io::ErrorKind::ReadOnlyFilesystem => {
            Ok(())
        }
        result => result,
    }
}
