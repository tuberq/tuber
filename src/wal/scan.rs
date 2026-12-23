//! A WAL segment's records, read one after another past damage, for `tuber
//! wal dump` (#100). Replay stops at the first record it can't read; this
//! goes on, to show what a cut segment's `.corrupt` copy holds past it, and
//! for replay to find the TOAST bodies a cut leaves no record naming
//! ([`bodies_named`]), which it keeps beside the copy.
//!
//! At a record it can't read, a [`Scan`] looks for the next one it can, a
//! byte at a time. A record's CRC covers all of it, its type, job id and
//! length too ([`Payload::frame`]), and a byte is tried only once its type
//! and length are sane, so a false match is about one in 4 billion a byte.

use super::*;

/// What a segment's header says.
#[derive(Debug)]
pub(crate) enum Header {
    /// Whole and good.
    Good { version: u32, generation: u32 },
    /// Shorter than a header, which a crash just after the segment was
    /// created leaves. It holds no records.
    Short,
    /// Written by a newer tuber, whose records this one can't read.
    Newer { version: u32 },
    /// Bad: the magic, or a version no tuber wrote.
    Bad(WalError),
}

/// Read a segment's header.
pub(crate) fn header(data: &[u8]) -> Header {
    match read_header(data) {
        Ok((version, generation)) => Header::Good {
            version,
            generation,
        },
        Err(WalError::Truncated) => Header::Short,
        Err(WalError::BadVersion(version))
            if written_by_a_newer_tuber(version, WAL_VERSION_MAX) =>
        {
            Header::Newer { version }
        }
        Err(e) => Header::Bad(e),
    }
}

/// The version to read a segment with a bad header in: the newest that
/// reads its first record, or the first that any reads if that one is
/// damaged too, or `None` if there's no such record in the first
/// [`GUESS_WITHIN`]. Up to v10 the framing is the same, so this picks v10 for
/// a v6 to v9 segment, which v10 reads as they do. One older can be misread,
/// as v5 and v6 each changed a job's body field: `--wal-version` says which to
/// read it in.
pub(crate) fn guess_version(data: &[u8]) -> Option<u32> {
    (HEADER_SIZE..data.len().min(GUESS_WITHIN)).find_map(|at| {
        (WAL_VERSION_MIN..=WAL_VERSION_MAX)
            .rev()
            .find(|&version| read_record(&data[at..], version).is_ok())
    })
}

/// How far into a segment to look for a record. In a whole one of random
/// bytes, many read in v11 as a record's type and a sane length, and summing
/// each would hold a start up for long.
const GUESS_WITHIN: usize = 1024 * 1024;

/// The highest job id given out by the end of the segment `data`, as far as
/// what's in it from `from` on can say, if `before` was the highest until
/// there: what a cut at `from` mustn't have given out again. Damage may hide
/// puts, so as many ids as it has room for count as given, unless a later
/// record shows more were. A record the end cuts short doesn't count: its put
/// was never on disk whole.
pub(crate) fn highest_id(data: &[u8], from: usize, version: u32, before: u64) -> u64 {
    Scan::starting_at(data, version, from).fold(before, |highest, found| match found {
        Scanned::Record { record, .. } => highest.max(record.highest_id()),
        Scanned::Damaged { at, len, .. } => {
            // Zeros at the end are room a strict-mode server hadn't used.
            let used = data[at..at + len].iter().rposition(|&b| b != 0);
            highest + ids_in(used.map_or(0, |last| last + 1))
        }
        Scanned::Unfinished { .. } | Scanned::Unused { .. } => highest,
    })
}

/// How many ids `bytes` of records that can't be read may have given out, at
/// most.
pub(crate) fn ids_in(bytes: usize) -> u64 {
    (bytes / SMALLEST_PUT) as u64
}

/// No put's record is smaller, in any version.
const SMALLEST_PUT: usize = 16;

/// The TOAST bodies of the jobs whose records in the segment `data` start
/// at `from` or later, past damage too: what a cut at `from` leaves no
/// record naming (#100). Each job's is its last `FullJob`'s, with the CRC
/// that holds for it, if any; none if a later record there deletes it. In
/// body id order.
pub(crate) fn bodies_named(data: &[u8], from: usize, version: u32) -> Vec<(BodyId, Option<u32>)> {
    let mut jobs: HashMap<u64, (BodyId, Option<u32>)> = HashMap::new();
    for found in Scan::starting_at(data, version, from) {
        match found {
            Scanned::Record {
                record: WalRecord::FullJob(job),
                ..
            } => match job.body {
                BodyRef::External(id, crc) => {
                    jobs.insert(job.id, (id, crc));
                }
                _ => {
                    jobs.remove(&job.id);
                }
            },
            Scanned::Record {
                record:
                    WalRecord::StateChange(StateChange {
                        job_id,
                        new_state: None,
                        ..
                    }),
                ..
            } => {
                jobs.remove(&job_id);
            }
            _ => {}
        }
    }
    let mut bodies: Vec<_> = jobs.into_values().collect();
    bodies.sort_unstable_by_key(|(id, _)| id.0);
    bodies
}

/// What a [`Scan`] finds, in the order it's in the segment. Offsets are from
/// the start of the file, its header included.
#[derive(Debug)]
pub(crate) enum Scanned {
    Record {
        at: usize,
        record: WalRecord,
        /// A `FullJob`'s state as its record has it ([`read_record`]).
        written_state: Option<JobState>,
        /// Whether damage comes before it in the segment, so replay cut
        /// the segment before it.
        recovered: bool,
    },
    /// Bytes that don't read as a record: from one that couldn't be read to
    /// the next that can, or the end. `error` is why the first couldn't.
    Damaged {
        at: usize,
        len: usize,
        error: WalError,
    },
    /// The end of the segment cuts a record short, and nothing past its
    /// start reads as one: the record the server was writing, in the newest
    /// segment, or after a crash.
    Unfinished { at: usize, len: usize },
    /// The segment ends in zeros: what a strict-mode server has written
    /// ahead of its records and not used. The newest segment of one that's
    /// running, or was killed.
    Unused { at: usize, len: usize },
}

/// A segment's records, from the first, and the damage between them.
pub(crate) struct Scan<'a> {
    data: &'a [u8],
    version: u32,
    at: usize,
    past_damage: bool,
}

impl<'a> Scan<'a> {
    /// Scan the segment `data`, its header included, reading its records
    /// in `version`.
    pub(crate) fn new(data: &'a [u8], version: u32) -> Self {
        Self::starting_at(data, version, HEADER_SIZE)
    }

    /// [`Scan::new`], from the record or damage at `at`.
    pub(crate) fn starting_at(data: &'a [u8], version: u32, at: usize) -> Self {
        Scan {
            data,
            version,
            at: at.max(HEADER_SIZE).min(data.len()),
            past_damage: false,
        }
    }

    /// Where the next record that reads starts, from `from` on.
    fn next_readable(&self, from: usize) -> Option<usize> {
        (from..self.data.len()).find(|&at| read_record(&self.data[at..], self.version).is_ok())
    }
}

impl Iterator for Scan<'_> {
    type Item = Scanned;

    fn next(&mut self) -> Option<Scanned> {
        let at = self.at;
        if at >= self.data.len() {
            return None;
        }
        match read_record(&self.data[at..], self.version) {
            Ok((record, len, written_state)) => {
                self.at += len;
                Some(Scanned::Record {
                    at,
                    record,
                    written_state,
                    recovered: self.past_damage,
                })
            }
            Err(_) if super::all_zeros(&self.data[at..]) => {
                self.at = self.data.len();
                Some(Scanned::Unused {
                    at,
                    len: self.at - at,
                })
            }
            Err(error) => {
                let next = self.next_readable(at + 1);
                self.at = next.unwrap_or(self.data.len());
                let len = self.at - at;
                if next.is_none() && matches!(error, WalError::Truncated) {
                    return Some(Scanned::Unfinished { at, len });
                }
                self.past_damage = true;
                Some(Scanned::Damaged { at, len, error })
            }
        }
    }
}

/// Of a segment that's all zeros from `at`, where it should have records.
pub(crate) fn only_zeros(at: usize, len: usize) -> String {
    format!("holds only zeros from offset {at} of {len} bytes")
}

/// What's wrong with the WAL segment at `path`, all of which was fsynced, so
/// that none of it is a record a crash cut short: the first such thing. One a
/// newer tuber wrote is for the start to refuse.
pub(crate) fn damage_in(path: &Path) -> io::Result<Option<String>> {
    use std::io::Read;
    let mut file = File::open(path)?;
    let _ = crate::page_cache::forget(&file);
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let version = match header(&data) {
        Header::Good { version, .. } => version,
        Header::Newer { .. } => return Ok(None),
        Header::Short => {
            let len = data.len();
            return Ok(Some(format!("is {len} bytes, shorter than its header")));
        }
        Header::Bad(e) => return Ok(Some(format!("has a bad header ({e})"))),
    };
    let len = data.len();
    Ok(Scan::new(&data, version).find_map(|found| match found {
        Scanned::Record { .. } => None,
        Scanned::Damaged { at, error, .. } => Some(format!(
            "has a corrupt record at offset {at} of {len} bytes ({error})"
        )),
        Scanned::Unfinished { at, .. } => Some(format!(
            "ends partway through a record, at offset {at} of {len}"
        )),
        Scanned::Unused { at, .. } => Some(only_zeros(at, len)),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A segment of `records`, in `version`.
    fn segment(version: u32, records: &[Vec<u8>]) -> Vec<u8> {
        let mut data = Vec::new();
        write_header(&mut data, version, 0).unwrap();
        for record in records {
            data.extend_from_slice(record);
        }
        data
    }

    fn put(id: u64, version: u32) -> Vec<u8> {
        let mut job = Job::new(
            id,
            100,
            Duration::ZERO,
            Duration::from_secs(60),
            b"body".to_vec(),
            "tube".to_string(),
        );
        job.created_at_epoch = 1_700_000_000;
        serialize_full_job(&job, version)
    }

    fn delete(id: u64, version: u32) -> Vec<u8> {
        serialize_state_change(
            &StateChange {
                job_id: id,
                new_state: None,
                change_epoch_secs: 1_700_000_001,
                ..Default::default()
            },
            version,
        )
    }

    /// What a scan finds, in brief: `R<id>` for a job's record (`r` once
    /// recovered), `D<id>` for a delete, `M` an id mark, `X<len>` damage,
    /// `U<len>` an unfinished record.
    fn brief(data: &[u8], version: u32) -> Vec<String> {
        Scan::new(data, version)
            .map(|found| match found {
                Scanned::Record {
                    record, recovered, ..
                } => {
                    let (tag, id) = match record {
                        WalRecord::FullJob(job) => ('R', job.id),
                        WalRecord::StateChange(change) => ('D', change.job_id),
                        WalRecord::IdMark { high_water } => ('M', high_water),
                        other => panic!("{other:?}"),
                    };
                    let tag = if recovered {
                        tag.to_ascii_lowercase()
                    } else {
                        tag
                    };
                    format!("{tag}{id}")
                }
                Scanned::Damaged { len, .. } => format!("X{len}"),
                Scanned::Unfinished { len, .. } => format!("U{len}"),
                Scanned::Unused { len, .. } => format!("Z{len}"),
            })
            .collect()
    }

    #[test]
    fn a_whole_segment_reads_record_by_record_in_each_version() {
        for version in [10, WAL_VERSION_MAX] {
            let data = segment(
                version,
                &[
                    serialize_id_mark(7, version),
                    put(8, version),
                    delete(8, version),
                ],
            );
            assert_eq!(brief(&data, version), ["M7", "R8", "D8"], "v{version}");
        }
    }

    #[test]
    fn damage_is_skipped_and_what_follows_is_recovered() {
        for version in [10, WAL_VERSION_MAX] {
            let bad = put(2, version);
            let mut data = segment(version, &[put(1, version)]);
            let at = data.len();
            data.extend_from_slice(&bad);
            data.extend_from_slice(&put(3, version));
            data.extend_from_slice(&delete(1, version));
            // A bit flipped in job 2's payload: its CRC fails.
            data[at + bad.len() / 2] ^= 0x10;
            assert_eq!(
                brief(&data, version),
                [
                    "R1".to_string(),
                    format!("X{}", bad.len()),
                    "r3".into(),
                    "d1".into()
                ],
                "v{version}"
            );
            let damage = Scan::new(&data, version)
                .find_map(|found| match found {
                    Scanned::Damaged { at, error, .. } => Some((at, error)),
                    _ => None,
                })
                .unwrap();
            assert_eq!(damage.0, at);
            assert!(matches!(damage.1, WalError::BadCrc), "{:?}", damage.1);
        }
    }

    /// A length that runs past the end isn't the end when records follow.
    #[test]
    fn a_damaged_length_with_records_after_it_is_damage() {
        let mut data = segment(10, &[put(1, 10)]);
        let at = data.len();
        data.extend_from_slice(&put(2, 10));
        data.extend_from_slice(&put(3, 10));
        // Job 2's length, the 4 bytes after its type and id.
        data[at + 9..at + 13].copy_from_slice(&u32::MAX.to_le_bytes());
        let found: Vec<_> = Scan::new(&data, 10).collect();
        assert!(
            matches!(found[1], Scanned::Damaged { at: a, error: WalError::Truncated, .. } if a == at),
            "{found:?}"
        );
        assert_eq!(brief(&data, 10)[2], "r3");
    }

    #[test]
    fn a_record_cut_short_at_the_end_is_unfinished_not_damage() {
        for version in [10, WAL_VERSION_MAX] {
            let last = put(2, version);
            for keep in [1, 5, last.len() - 1] {
                let mut data = segment(version, &[put(1, version)]);
                data.extend_from_slice(&last[..keep]);
                assert_eq!(
                    brief(&data, version),
                    ["R1".to_string(), format!("U{keep}")],
                    "v{version}, {keep} bytes"
                );
            }
        }
    }

    #[test]
    fn bytes_at_the_end_that_are_no_record_are_damage() {
        let mut data = segment(10, &[put(1, 10)]);
        data.extend_from_slice(&[0; 40]);
        *data.last_mut().unwrap() = 1;
        assert_eq!(brief(&data, 10), ["R1", "X40"]);
    }

    /// What a strict-mode server has written ahead of its records, however
    /// little of it is left. After damage it's part of that.
    #[test]
    fn zeros_at_the_end_are_not_used_yet() {
        for version in [10, 11] {
            for zeros in [1, 40, 5000] {
                let mut data = segment(version, &[put(1, version)]);
                data.resize(data.len() + zeros, 0);
                assert_eq!(
                    brief(&data, version),
                    ["R1".to_string(), format!("Z{zeros}")]
                );
            }
        }
        let mut data = segment(10, &[put(1, 10)]);
        data.push(0xEE);
        data.resize(data.len() + 40, 0);
        assert_eq!(brief(&data, 10), ["R1", "X41"]);
    }

    #[test]
    fn a_reserved_job_keeps_its_written_state() {
        let mut job = Job::new(
            1,
            0,
            Duration::ZERO,
            Duration::from_secs(1),
            b"x".to_vec(),
            "t".to_string(),
        );
        job.state = JobState::Reserved;
        let data = segment(10, &[serialize_full_job(&job, 10)]);
        let Some(Scanned::Record {
            record: WalRecord::FullJob(replayed),
            written_state,
            ..
        }) = Scan::new(&data, 10).next()
        else {
            panic!()
        };
        // Replay puts it back; the record says reserved.
        assert_eq!(replayed.state, JobState::Ready);
        assert_eq!(written_state, Some(JobState::Reserved));
    }

    #[test]
    fn headers() {
        let data = segment(10, &[]);
        assert!(matches!(
            header(&data),
            Header::Good {
                version: 10,
                generation: 0
            }
        ));
        assert!(matches!(header(&data[..5]), Header::Short));
        let mut newer = data.clone();
        newer[4..8].copy_from_slice(&(WAL_VERSION_MAX + 1).to_le_bytes());
        assert!(
            matches!(header(&newer), Header::Newer { version } if version == WAL_VERSION_MAX + 1)
        );
        let mut bad = data.clone();
        bad[0] = b'X';
        assert!(matches!(header(&bad), Header::Bad(WalError::BadMagic)));
    }

    #[test]
    fn a_bad_header_is_read_in_the_version_its_first_readable_record_reads_in() {
        for version in [10, WAL_VERSION_MAX] {
            let mut data = segment(version, &[serialize_id_mark(5, version), put(6, version)]);
            data[..4].copy_from_slice(b"XXXX");
            assert_eq!(guess_version(&data), Some(version));
            // The damage goes on into the first record.
            data[HEADER_SIZE] = 0xEE;
            assert_eq!(guess_version(&data), Some(version));
        }
        let mut nothing = segment(10, &[]);
        nothing.extend_from_slice(&[0xEE; 30]);
        assert_eq!(guess_version(&nothing), None);
        assert_eq!(guess_version(&nothing[..5]), None);
    }

    #[test]
    fn no_put_is_smaller_than_the_smallest() {
        for version in [10, WAL_VERSION_MAX] {
            let mut job = Job::new(
                0,
                0,
                Duration::ZERO,
                Duration::ZERO,
                Vec::new(),
                "t".to_string(),
            );
            job.created_at_epoch = 0;
            let len = serialize_full_job(&job, version).len();
            assert!(len >= SMALLEST_PUT, "v{version}: {len}");
        }
    }

    /// Of puts 1 to 9, with one or more records damaged.
    #[test]
    fn the_ids_given_out_past_damage_are_counted() {
        for version in [10, WAL_VERSION_MAX] {
            let puts: Vec<_> = (1..=9).map(|id| put(id, version)).collect();
            let len = puts[0].len();
            let at = |id: usize| HEADER_SIZE + (id - 1) * len;
            let whole = segment(version, &puts);
            let damaged = |ids: &[usize]| {
                let mut data = whole.clone();
                ids.iter().for_each(|&id| data[at(id) + len / 2] ^= 0x10);
                data
            };
            // The records past it say.
            assert_eq!(highest_id(&damaged(&[2]), at(2), version, 1), 9);
            // Nothing does. Its room is that of job 9, and perhaps of more.
            let room = ids_in(len);
            assert!((1..10).contains(&room), "v{version}: {room}");
            assert_eq!(highest_id(&damaged(&[9]), at(9), version, 8), 8 + room);
            assert!(highest_id(&damaged(&[7, 8, 9]), at(7), version, 6) >= 9);
            // An older job's record past it, as compaction writes, doesn't.
            let mut data = damaged(&[9]);
            data.extend_from_slice(&puts[2]);
            assert_eq!(highest_id(&data, at(9), version, 8), 8 + room);

            // Zeros at the end never held a record, nor did a crash leave a
            // whole one where the end cuts it short.
            let mut data = damaged(&[9]);
            data.resize(data.len() + 100_000, 0);
            assert_eq!(highest_id(&data, at(9), version, 8), 8 + room);
            let torn = &whole[..whole.len() - 1];
            assert_eq!(highest_id(torn, at(9), version, 8), 8);
        }
    }

    /// A job's record naming TOAST body `body`, with a CRC.
    fn put_toast(id: u64, body: u64) -> Vec<u8> {
        let mut job = Job::new(
            id,
            100,
            Duration::ZERO,
            Duration::from_secs(60),
            Vec::new(),
            "tube".to_string(),
        );
        job.body = BodyRef::External(BodyId(body), Some(body as u32 * 7));
        serialize_full_job(&job, 10)
    }

    #[test]
    fn a_cut_strands_the_bodies_of_the_jobs_it_drops_that_it_doesnt_delete() {
        // Job 1 is before the cut. Past it, job 2's record is damaged, so
        // its body is unknown; job 3's body is replaced (a new record, a new
        // body); job 4 is put and deleted; job 5 is in TOAST and job 6
        // inline; job 7's delete is all there is of it.
        let records = [
            put_toast(1, 10),
            put_toast(2, 20),
            put_toast(3, 30),
            put_toast(4, 40),
            put_toast(3, 31),
            put_toast(5, 50),
            put(6, 10),
            delete(4, 10),
            delete(7, 10),
        ];
        let mut data = segment(10, &records);
        let cut = HEADER_SIZE + records[0].len();
        data[cut + 20] ^= 0xFF;
        assert_eq!(
            bodies_named(&data, cut, 10),
            [(BodyId(31), Some(217)), (BodyId(50), Some(350))]
        );
        assert_eq!(bodies_named(&data, data.len(), 10), []);
        assert_eq!(
            bodies_named(&data, 0, 10).first(),
            Some(&(BodyId(10), Some(70))),
            "from the header is from the first record"
        );
    }
}
