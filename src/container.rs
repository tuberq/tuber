//! The memory limit of the container tuber runs in: its cgroup's, where the
//! kernel kills it (#111).

use std::path::{Component, Path};

/// v1 says "no limit" as the largest number of whole pages an i64 holds,
/// which depends on the page size. No machine has this much.
const NO_LIMIT: u64 = 1 << 62;

/// The least memory limit, in bytes, of this process's cgroup and those it's
/// in. `None` if there's none, or no cgroups.
pub fn memory_limit() -> Option<u64> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    limit_under(Path::new("/sys/fs/cgroup"), &cgroups)
}

/// [`memory_limit`], of a process whose `/proc/self/cgroup` is `cgroups`, with
/// cgroups mounted at `root`. Each line is `<n>:<controllers>:<path>`, with no
/// controllers for v2.
fn limit_under(root: &Path, cgroups: &str) -> Option<u64> {
    cgroups
        .lines()
        .filter_map(|line| {
            let mut fields = line.splitn(3, ':').skip(1);
            let (controllers, path) = (fields.next()?, fields.next()?);
            let (mount, file) = if controllers.is_empty() {
                (root.to_path_buf(), "memory.max")
            } else if controllers.split(',').any(|c| c == "memory") {
                (root.join("memory"), "memory.limit_in_bytes")
            } else {
                return None;
            };
            least(&mount, Path::new(path), file)
        })
        .min()
}

/// The least number in `file` in `mount`, and in each folder from there down
/// `path`. In a container the path can be the host's, of which its mount has
/// nothing: its own cgroup is then the mount itself.
fn least(mount: &Path, path: &Path, file: &str) -> Option<u64> {
    let mut dir = mount.to_path_buf();
    let mut limit = read(&dir.join(file));
    for part in path.components() {
        match part {
            Component::RootDir => continue,
            Component::Normal(name) => dir.push(name),
            // `/../x` is a cgroup outside what's mounted.
            _ => break,
        }
        limit = limit.into_iter().chain(read(&dir.join(file))).min();
    }
    limit
}

/// `None` for v2's `max` too, which isn't a number.
fn read(file: &Path) -> Option<u64> {
    let limit = std::fs::read_to_string(file).ok()?.trim().parse().ok()?;
    (limit < NO_LIMIT).then_some(limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cgroup mount with these files, and what it gives for `cgroups`.
    fn limit(files: &[(&str, &str)], cgroups: &str) -> Option<u64> {
        let root = tempfile::tempdir().unwrap();
        for (file, content) in files {
            let file = root.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, format!("{content}\n")).unwrap();
        }
        limit_under(root.path(), cgroups)
    }

    #[test]
    fn a_v2_container_has_its_own_at_the_root() {
        let is = |max| limit(&[("memory.max", max)], "0::/\n");
        assert_eq!(is("314572800"), Some(314_572_800));
        assert_eq!(is("max"), None);
        assert_eq!(limit(&[], "0::/\n"), None);
    }

    /// systemd's `MemoryMax=`, on the service or a slice it's in.
    #[test]
    fn the_least_of_the_cgroups_it_is_in_counts() {
        let is = |slice, service| {
            let files = [
                ("a.slice/memory.max", slice),
                ("a.slice/tuber.service/memory.max", service),
                ("b.slice/memory.max", "1"),
            ];
            limit(&files, "0::/a.slice/tuber.service\n")
        };
        assert_eq!(is("max", "300"), Some(300));
        assert_eq!(is("200", "300"), Some(200));
        assert_eq!(is("200", "max"), Some(200));
        assert_eq!(is("max", "max"), None);
    }

    #[test]
    fn v1_has_it_under_the_memory_controller() {
        let cgroups = "5:cpu,cpuacct:/docker/ab\n4:memory:/docker/ab\n0::/\n";
        let is = |max| limit(&[("memory/memory.limit_in_bytes", max)], cgroups);
        // Mounted in the container, where the host's path isn't.
        assert_eq!(is("314572800"), Some(314_572_800));
        // 4 KiB pages, then 64 KiB.
        assert_eq!(is("9223372036854771712"), None);
        assert_eq!(is("9223372036854710272"), None);

        let files = [
            ("memory/memory.limit_in_bytes", "9223372036854771712"),
            ("memory/docker/ab/memory.limit_in_bytes", "500"),
        ];
        assert_eq!(limit(&files, cgroups), Some(500));
    }

    #[test]
    fn it_reads_nothing_outside_the_mount() {
        let files = [("in/memory.max", "9"), ("x/memory.max", "1")];
        let root = tempfile::tempdir().unwrap();
        for (file, content) in files {
            let file = root.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }
        let is = limit_under(&root.path().join("in"), "0::/../x\n");
        assert_eq!(is, Some(9));
    }

    #[test]
    fn what_it_cannot_read_is_no_limit() {
        for cgroups in ["", "\n", "nonsense", "4:memory", "1:cpu:/"] {
            assert_eq!(limit(&[("memory.max", "5")], cgroups), None, "{cgroups:?}");
        }
        assert_eq!(limit(&[("memory.max", "")], "0::/"), None);
    }
}
