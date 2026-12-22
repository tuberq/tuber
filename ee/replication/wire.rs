//! What the two ends of the mirror's link say to each other, once the HTTP
//! upgrade that opened it is done (`ee/docs/replication.md`).
//!
//! A frame is its kind, its payload's length, the payload, and a CRC32 of all
//! that, integers little-endian:
//!
//! ```text
//! [kind u8][len u32][payload][crc32 u32]
//! ```
//!
//! The CRC is there because nothing reads the standby's copy until it's
//! promoted, and TCP's own checksum lets damage through now and then.
//!
//! The standby speaks first, saying what it holds ([`Hello`]). The primary
//! answers [`Frame::Welcome`] or [`Frame::Refused`], then sends segments'
//! bytes ([`Frame::Data`]) and, once the standby has all that a manifest
//! names, the manifest ([`Frame::Manifest`]). The standby makes its copy that,
//! and says so ([`Frame::Holds`]).

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tuber::mirror::{Durable, Manifest, Store};
use tuber::standby::DirId;

/// The version of all this. Each end refuses another.
pub const LINK_VERSION: u32 = 2;

/// The most of a segment that goes in one frame. Small enough that a frame a
/// second gets through a slow link, so its other end knows it's alive.
pub const CHUNK: usize = 256 * 1024;

/// The longest payload taken: a manifest of a million segments fits.
const MAX_PAYLOAD: u32 = 32 * 1024 * 1024;

const HELLO: u8 = 1;
const WELCOME: u8 = 2;
const REFUSED: u8 = 3;
const DATA: u8 = 4;
const MANIFEST: u8 = 5;
const HOLDS: u8 = 6;
const LATEST: u8 = 7;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Frame {
    /// The standby's first.
    Hello(Hello),
    /// The primary has checked what the standby holds, and will send the rest.
    /// With its directory's id, for one that has none yet.
    Welcome(DirId),
    /// It won't. `resync` is whether copying everything again would do.
    Refused { resync: bool, why: String },
    /// `bytes` of a segment, from `offset`: where the standby's copy of it
    /// ends, 0 for one it doesn't have.
    Data {
        store: Store,
        seq: u64,
        offset: u64,
        bytes: Vec<u8>,
    },
    /// The standby has been sent all this names.
    Manifest(Manifest),
    /// The standby's copy is the manifest of this number. Sent when that
    /// changes, and once a second, so the primary knows it's alive.
    Holds(u64),
    /// The number of the newest manifest published, once a second, so the
    /// standby can tell an idle primary from a dead link.
    Latest(u64),
}

/// What a standby says of itself and its copy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hello {
    pub link: u32,
    /// The newest WAL and TOAST versions its tuber reads.
    pub wal_version: u32,
    pub toast_version: u32,
    /// Of what's in its directory, even if that's to be emptied.
    pub generation: u32,
    /// Its directory's id, unless it's one that has never had a primary.
    pub id: Option<DirId>,
    pub segments: Vec<HeldSegment>,
}

/// A segment a standby holds the start of, and enough of its end to tell it
/// from another of the same number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeldSegment {
    pub store: Store,
    pub seq: u64,
    pub len: u64,
    /// The CRC32 of its last [`TAIL`] bytes, or of all of them if fewer.
    pub tail_crc: u32,
}

/// How much of a segment's end its [`HeldSegment::tail_crc`] covers.
pub const TAIL: u64 = 4096;

fn store_byte(store: Store) -> u8 {
    match store {
        Store::Wal => 0,
        Store::Toast => 1,
    }
}

/// An error for a frame that can't be read: the ends disagree, or the bytes
/// were damaged on the way. Either way the connection can't go on.
fn bad(why: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.into())
}

/// Send `frame`.
pub async fn write_frame<W>(writer: &mut W, frame: &Frame) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(&encode(frame)).await
}

fn encode(frame: &Frame) -> Vec<u8> {
    let kind = match frame {
        Frame::Hello(_) => HELLO,
        Frame::Welcome(_) => WELCOME,
        Frame::Refused { .. } => REFUSED,
        Frame::Data { .. } => DATA,
        Frame::Manifest(_) => MANIFEST,
        Frame::Holds(_) => HOLDS,
        Frame::Latest(_) => LATEST,
    };
    let mut out = vec![kind, 0, 0, 0, 0];
    let put32 = |out: &mut Vec<u8>, n: u32| out.extend_from_slice(&n.to_le_bytes());
    let put64 = |out: &mut Vec<u8>, n: u64| out.extend_from_slice(&n.to_le_bytes());
    match frame {
        Frame::Hello(hello) => {
            // First, whatever else a later version changes.
            put32(&mut out, hello.link);
            put32(&mut out, hello.wal_version);
            put32(&mut out, hello.toast_version);
            put32(&mut out, hello.generation);
            // Random, so never all zeros.
            out.extend_from_slice(&hello.id.map_or([0; 16], |id| id.0));
            for s in &hello.segments {
                out.push(store_byte(s.store));
                put64(&mut out, s.seq);
                put64(&mut out, s.len);
                put32(&mut out, s.tail_crc);
            }
        }
        Frame::Welcome(id) => out.extend_from_slice(&id.0),
        Frame::Refused { resync, why } => {
            out.push(*resync as u8);
            out.extend_from_slice(why.as_bytes());
        }
        Frame::Data {
            store,
            seq,
            offset,
            bytes,
        } => {
            out.reserve(bytes.len() + 21);
            out.push(store_byte(*store));
            put64(&mut out, *seq);
            put64(&mut out, *offset);
            out.extend_from_slice(bytes);
        }
        Frame::Manifest(m) => {
            put64(&mut out, m.number);
            put32(&mut out, m.generation);
            put32(&mut out, m.wal.len() as u32);
            for s in m.wal.iter().chain(&m.toast) {
                put64(&mut out, s.seq);
                put64(&mut out, s.len);
            }
        }
        Frame::Holds(number) | Frame::Latest(number) => put64(&mut out, *number),
    }
    let len = (out.len() - 5) as u32;
    out[1..5].copy_from_slice(&len.to_le_bytes());
    let crc = crc32fast::hash(&out);
    put32(&mut out, crc);
    out
}

/// Read a frame. An error, `InvalidData` if it's the frame's own, ends the
/// connection. Not to be given up partway and called again: what it had read
/// would be lost.
pub async fn read_frame<R>(reader: &mut R) -> io::Result<Frame>
where
    R: AsyncRead + Unpin,
{
    let mut head = [0u8; 5];
    reader.read_exact(&mut head).await?;
    let len = u32::from_le_bytes(head[1..5].try_into().expect("4 bytes"));
    if len > MAX_PAYLOAD {
        return Err(bad(format!("a frame of {len} bytes")));
    }
    let mut payload = vec![0u8; len as usize + 4];
    reader.read_exact(&mut payload).await?;
    let crc = payload.split_off(len as usize);
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&head);
    hasher.update(&payload);
    if hasher.finalize().to_le_bytes() != crc[..] {
        return Err(bad("a frame was damaged on the way: its CRC is wrong"));
    }
    decode(head[0], payload)
        .ok_or_else(|| bad(format!("a frame of kind {} can't be read", head[0])))
}

fn decode(kind: u8, mut payload: Vec<u8>) -> Option<Frame> {
    let mut rest = Rest(&payload);
    let frame = match kind {
        HELLO => {
            let link = rest.u32()?;
            let mut hello = Hello {
                link,
                ..Hello::default()
            };
            // What follows in another version isn't known.
            if link != LINK_VERSION {
                return Some(Frame::Hello(hello));
            }
            hello.wal_version = rest.u32()?;
            hello.toast_version = rest.u32()?;
            hello.generation = rest.u32()?;
            hello.id = Some(rest.id()?).filter(|id| id.0 != [0; 16]);
            while !rest.0.is_empty() {
                hello.segments.push(HeldSegment {
                    store: rest.store()?,
                    seq: rest.u64()?,
                    len: rest.u64()?,
                    tail_crc: rest.u32()?,
                });
            }
            Frame::Hello(hello)
        }
        WELCOME => Frame::Welcome(rest.id()?),
        REFUSED => {
            let resync = rest.u8()? != 0;
            let why = String::from_utf8_lossy(std::mem::take(&mut rest.0)).into_owned();
            Frame::Refused { resync, why }
        }
        DATA => {
            let (store, seq, offset) = (rest.store()?, rest.u64()?, rest.u64()?);
            // The payload itself, not a copy of it.
            let head = payload.len() - rest.0.len();
            payload.drain(..head);
            return Some(Frame::Data {
                store,
                seq,
                offset,
                bytes: payload,
            });
        }
        MANIFEST => {
            let mut m = Manifest {
                number: rest.u64()?,
                generation: rest.u32()?,
                ..Manifest::default()
            };
            let wal = rest.u32()? as usize;
            while !rest.0.is_empty() {
                let segment = Durable {
                    seq: rest.u64()?,
                    len: rest.u64()?,
                };
                match m.wal.len() < wal {
                    true => m.wal.push(segment),
                    false => m.toast.push(segment),
                }
            }
            if m.wal.len() != wal {
                return None;
            }
            Frame::Manifest(m)
        }
        HOLDS => Frame::Holds(rest.u64()?),
        LATEST => Frame::Latest(rest.u64()?),
        _ => return None,
    };
    rest.0.is_empty().then_some(frame)
}

/// What's left of a payload to read.
struct Rest<'a>(&'a [u8]);

impl Rest<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (taken, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*taken)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|[b]| b)
    }

    fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    fn id(&mut self) -> Option<DirId> {
        self.take().map(DirId)
    }

    fn store(&mut self) -> Option<Store> {
        match self.u8()? {
            0 => Some(Store::Wal),
            1 => Some(Store::Toast),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_kind() -> Vec<Frame> {
        let segment = |seq, len| Durable { seq, len };
        vec![
            Frame::Hello(Hello {
                link: LINK_VERSION,
                wal_version: 11,
                toast_version: 2,
                generation: 3,
                id: Some(DirId([7; 16])),
                segments: vec![
                    HeldSegment {
                        store: Store::Wal,
                        seq: 7,
                        len: 4096,
                        tail_crc: 0xdead_beef,
                    },
                    HeldSegment {
                        store: Store::Toast,
                        seq: 0,
                        len: u64::MAX,
                        tail_crc: 0,
                    },
                ],
            }),
            Frame::Hello(Hello {
                link: LINK_VERSION,
                ..Hello::default()
            }),
            Frame::Welcome(DirId([7; 16])),
            Frame::Refused {
                resync: true,
                why: "WAL segment 7 isn't this primary’s".into(),
            },
            Frame::Data {
                store: Store::Toast,
                seq: 12,
                offset: 1 << 40,
                bytes: vec![9; 1000],
            },
            Frame::Manifest(Manifest {
                number: 42,
                generation: 1,
                wal: vec![segment(7, 4096), segment(8, 12)],
                toast: vec![segment(0, 16)],
            }),
            Frame::Manifest(Manifest::default()),
            Frame::Holds(41),
            Frame::Latest(42),
        ]
    }

    #[tokio::test]
    async fn frames_read_back_as_sent() {
        let mut wire = Vec::new();
        for frame in every_kind() {
            write_frame(&mut wire, &frame).await.unwrap();
        }
        let mut reader = &wire[..];
        for frame in every_kind() {
            assert_eq!(read_frame(&mut reader).await.unwrap(), frame);
        }
        assert!(reader.is_empty());
    }

    /// Any bit changed on the way is seen, whichever field it's in.
    #[tokio::test]
    async fn a_damaged_frame_is_refused() {
        for frame in every_kind() {
            let whole = encode(&frame);
            for i in (0..whole.len()).step_by(whole.len().div_ceil(64)) {
                let mut damaged = whole.clone();
                damaged[i] ^= 0x10;
                let read = read_frame(&mut &damaged[..]).await;
                assert!(read.is_err(), "byte {i} of {frame:?}");
            }
            let short = read_frame(&mut &whole[..whole.len() - 1]).await;
            assert_eq!(short.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    /// A length is only trusted so far, as the CRC comes after it.
    #[tokio::test]
    async fn an_absurd_length_is_refused_before_it_is_allocated() {
        let head = [DATA, 0xff, 0xff, 0xff, 0xff];
        let refused = read_frame(&mut &head[..]).await.unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
    }

    /// Whole by its CRC, but not what its kind holds: another version's.
    #[test]
    fn a_payload_that_does_not_fit_its_kind_is_refused() {
        assert_eq!(decode(HOLDS, vec![0; 7]), None);
        assert_eq!(decode(HOLDS, vec![0; 9]), None);
        assert_eq!(decode(WELCOME, vec![0]), None);
        assert_eq!(decode(DATA, vec![2; 17]), None);
        assert_eq!(decode(99, vec![]), None);
    }

    /// The version comes first, so a hello of another one can be answered.
    #[test]
    fn a_hello_of_another_version_still_says_which() {
        let mut payload = 9u32.to_le_bytes().to_vec();
        payload.extend_from_slice(b"whatever version 9 has here");
        let Some(Frame::Hello(hello)) = decode(HELLO, payload) else {
            panic!("not a hello")
        };
        assert_eq!(hello.link, 9);
    }
}
