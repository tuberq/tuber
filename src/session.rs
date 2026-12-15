//! A session's ID (#53): what a client sends in `session <id>`, so that its
//! reservations outlast its connection. `server::sessions` has what a session
//! does, and [`crate::wal`] keeps the ID with each job reserved in one.

/// The longest ID: a UUID with its dashes.
pub const MAX_SESSION_ID_LEN: usize = 36;

/// A session's ID, made by the client: 1 to 36 characters, of those a tube
/// name can have. Whoever has one can take its worker's jobs, so it's a
/// secret: it has no `Display`, its `Debug` doesn't show it, and no reply or
/// log line carries it.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionId {
    len: u8,
    /// Zero past `len`, so the derived comparisons are right.
    bytes: [u8; MAX_SESSION_ID_LEN],
}

impl SessionId {
    /// `None` if `id` is empty, too long, or has a character a tube name
    /// can't. Unlike a tube name it can start with `-`, as one in 64 random
    /// URL-safe base64 strings does.
    pub fn new(id: &[u8]) -> Option<SessionId> {
        if id.is_empty()
            || id.len() > MAX_SESSION_ID_LEN
            || !id.iter().all(|b| crate::protocol::is_valid_name_byte(*b))
        {
            return None;
        }
        let mut bytes = [0; MAX_SESSION_ID_LEN];
        bytes[..id.len()].copy_from_slice(id);
        Some(SessionId {
            len: id.len() as u8,
            bytes,
        })
    }

    /// For the WAL.
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len as usize]
    }
}

impl std::fmt::Debug for SessionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SessionId(secret)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_id_is_1_to_36_characters_of_a_name() {
        for id in [
            "a",
            "worker-1",
            "-starts-with-a-dash",
            "0192d3a4-5b6c-7d8e-9f00-112233445566",
            "0192d3a45b6c7d8e9f00112233445566",
        ] {
            let parsed = SessionId::new(id.as_bytes()).unwrap();
            assert_eq!(parsed.as_bytes(), id.as_bytes());
        }
        for id in ["", "a b", "a=b", "a:b", "caf\u{e9}", &"x".repeat(37)] {
            assert!(SessionId::new(id.as_bytes()).is_none(), "{id:?}");
        }
        assert_ne!(SessionId::new(b"a"), SessionId::new(b"aa"));
    }

    #[test]
    fn debug_does_not_show_it() {
        let cmd = crate::protocol::parse_line(b"session sesame").unwrap();
        assert!(!format!("{cmd:?}").contains("sesame"), "{cmd:?}");
    }
}
