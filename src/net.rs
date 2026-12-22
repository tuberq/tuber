//! What the server listens on and clients dial: a TCP address, or a Unix
//! socket named `unix:<path>`, as beanstalkd's `-l` takes it.

use std::fmt;
use std::fs::File;
use std::io;
use std::net::SocketAddr;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

/// The path in a `unix:<path>` address, or `None` for a TCP one.
pub fn unix_path(addr: &str) -> Option<&Path> {
    addr.strip_prefix("unix:").map(Path::new)
}

/// Dial the Unix socket at `path`. The error names it: "No such file or
/// directory" alone doesn't say which file.
pub async fn connect_unix(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(path).await.map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("couldn't connect to unix:{}: {e}", path.display()),
        )
    })
}

/// Dial `addr`, a `host:port`. The error names it, with `note` after it.
async fn dial(addr: &str, note: &str) -> io::Result<TcpStream> {
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|e| io::Error::new(e.kind(), format!("couldn't connect to {addr}{note}: {e}")))?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// Dial a server's queue, at `host:port`. The error names it.
pub async fn connect_tcp(addr: &str) -> io::Result<TcpStream> {
    dial(addr, "").await
}

/// An `http://` address a client dials: a server's `--http-port`, or a proxy
/// in front of one.
#[derive(Debug, PartialEq, Eq)]
pub struct HttpAddr {
    /// The `host:port` to connect to: port 80 if the address has none.
    pub connect: String,
    /// The host, and port if any, as given, for the `Host` header.
    pub host: String,
    /// Where to ask for the upgrade: [`crate::http::TUBER_PATH`], unless the
    /// address has a path.
    pub path: String,
}

impl HttpAddr {
    /// Dial it. The error names the port, and says so if it's the default:
    /// `http://host` for a tuber on 8080 is an easy slip.
    pub async fn connect(&self) -> io::Result<TcpStream> {
        let note = match self.connect == self.host {
            true => "",
            false => " (the default port for http://)",
        };
        dial(&self.connect, note).await
    }
}

/// The `http://` address in `addr`, or `None` if it isn't one. `https://` is
/// refused for now: the client has no TLS. So is anything that can't be sent
/// as it's written, before anything is: a user (`http://user@host`), a
/// fragment (`#top`), a space or control byte in the path, a port that isn't
/// 1 to 65535, or an IPv6 host outside its brackets, where it can't be told
/// which colon starts the port.
pub fn http_addr(addr: &str) -> Option<io::Result<HttpAddr>> {
    http_addr_at(addr, crate::http::TUBER_PATH)
}

/// [`http_addr`], for what's asked for at `default_path` where the address
/// gives no path.
pub fn http_addr_at(addr: &str, default_path: &str) -> Option<io::Result<HttpAddr>> {
    if addr.starts_with("https://") {
        return Some(Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{addr}: tuber's client can't speak TLS yet, so use http://"),
        )));
    }
    let rest = addr.strip_prefix("http://")?;
    let refused = |why: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{addr:?}: {why}; expected http://host[:port][/path]"),
        )
    };
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    if authority.contains('@') {
        return Some(Err(refused("a user or password can't be sent")));
    }
    // A port follows the host, after the brackets of an IPv6 one.
    let (host, port) = match authority.strip_prefix('[') {
        Some(bracketed) => match bracketed.split_once(']') {
            Some((host, "")) => (host, None),
            Some((host, after)) => match after.strip_prefix(':') {
                Some(port) => (host, Some(port)),
                None => return Some(Err(refused("a port goes after a colon"))),
            },
            None => return Some(Err(refused("an IPv6 host's [ has no ]"))),
        },
        None if authority.matches(':').count() > 1 => {
            return Some(Err(refused("an IPv6 host goes in brackets, as [::1]")));
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        },
    };
    let bracketed = authority.starts_with('[');
    let host_ok = !host.is_empty()
        && host.bytes().all(|b| match bracketed {
            true => b.is_ascii_hexdigit() || b == b':' || b == b'.',
            false => b.is_ascii_alphanumeric() || b == b'-' || b == b'.' || b == b'_',
        });
    if !host_ok {
        return Some(Err(refused("no host, or one that isn't a name or address")));
    }
    let port = match port {
        None => 80,
        Some(port) => match port.parse::<u16>() {
            Ok(n) if n > 0 && port.bytes().all(|b| b.is_ascii_digit()) => n,
            _ => return Some(Err(refused("a port is a number from 1 to 65535"))),
        },
    };
    if path.contains('#') {
        return Some(Err(refused("a fragment (#) isn't sent")));
    }
    if path.bytes().any(|b| b <= b' ' || b == 0x7f) {
        return Some(Err(refused(
            "a path can't hold a space or control character",
        )));
    }
    let path = match path {
        "" | "/" => default_path,
        path => path,
    };
    let host = match bracketed {
        true => format!("[{host}]"),
        false => host.to_string(),
    };
    Some(Ok(HttpAddr {
        connect: format!("{host}:{port}"),
        host: authority.to_string(),
        path: path.to_string(),
    }))
}

/// Where `path` is on the `--replication-listen` address of the server that
/// `peer` names (`--peer`): `host:port`, or `http://host[:port][/base]` for a
/// proxy that has it under a path.
pub fn peer_addr(peer: &str, path: &str) -> io::Result<HttpAddr> {
    let expected = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected host:port, or an http:// address",
        )
    };
    let url = match peer.contains("://") {
        true => peer.to_string(),
        false if unix_path(peer).is_none() && peer.contains(':') => format!("http://{peer}"),
        false => return Err(expected()),
    };
    let mut addr = http_addr_at(&url, "").unwrap_or_else(|| Err(expected()))?;
    addr.path = format!("{}{path}", addr.path.trim_end_matches('/'));
    Ok(addr)
}

/// What the server accepts connections on.
pub enum Listener {
    Tcp(TcpListener),
    Unix(UnixSocket),
}

impl Listener {
    /// Listen on `addr`: a `unix:<path>`, or a TCP host at `port`.
    pub async fn bind(addr: &str, port: u16) -> io::Result<Self> {
        match unix_path(addr) {
            Some(path) => UnixSocket::bind(path).await.map(Self::Unix),
            None => TcpListener::bind((addr, port)).await.map(Self::Tcp),
        }
    }

    pub async fn accept(&self) -> io::Result<Conn> {
        match self {
            Self::Tcp(listener) => {
                let (socket, peer) = listener.accept().await?;
                Ok(Conn::Tcp(socket, peer))
            }
            Self::Unix(socket) => {
                let (socket, _) = socket.listener.accept().await?;
                Ok(Conn::Unix(socket))
            }
        }
    }
}

impl From<TcpListener> for Listener {
    fn from(listener: TcpListener) -> Self {
        Self::Tcp(listener)
    }
}

/// An accepted connection. Displays as where it came from: a TCP peer's
/// address, or `unix`, since a Unix socket's peer has no address.
pub enum Conn {
    Tcp(TcpStream, SocketAddr),
    Unix(UnixStream),
}

impl fmt::Display for Conn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(_, peer) => peer.fmt(f),
            Self::Unix(_) => f.write_str("unix"),
        }
    }
}

/// A listening Unix socket. Dropping it removes its file.
pub struct UnixSocket {
    listener: UnixListener,
    path: PathBuf,
    /// The file [`bind`](Self::bind) made, so that dropping this doesn't
    /// remove one another server has since put at the path.
    file: Option<FileId>,
}

impl UnixSocket {
    /// Listen at `path`, first removing a socket file that a server which
    /// was killed left there. Refuses if a server is listening on it, or if
    /// the file isn't a socket.
    async fn bind(path: &Path) -> io::Result<Self> {
        // Linux takes an empty path to mean "pick a name for me".
        if path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a unix: listen address needs a path, as in unix:/run/tuber.sock",
            ));
        }
        // Held until this is listening, so that servers starting at once take
        // turns. Otherwise one could find the old socket file stale, and
        // another replace it, before the first removes it. Best effort: a
        // directory that can't be opened isn't worth refusing to start for.
        let _turn = lock_dir_of(path).ok();
        let mut bound = UnixListener::bind(path);
        if bound
            .as_ref()
            .is_err_and(|e| e.kind() == io::ErrorKind::AddrInUse)
        {
            bound = match remove_stale_socket(path).await {
                Ok(()) => UnixListener::bind(path),
                Err(e) => Err(e),
            };
        }
        let listener = bound.map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("can't listen on unix:{}: {e}", path.display()),
            )
        })?;
        Ok(UnixSocket {
            listener,
            path: path.to_path_buf(),
            file: file_id(path),
        })
    }
}

impl Drop for UnixSocket {
    fn drop(&mut self) {
        // The listener is still open here, so a tuber starting at this path
        // meanwhile finds it in use, rather than binding a file for this to
        // remove.
        if self.file.is_some() && file_id(&self.path) == self.file {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Lock the directory `path` is in, until the file returned is dropped.
fn lock_dir_of(path: &Path) -> io::Result<File> {
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let dir = File::open(dir)?;
    dir.lock()?;
    Ok(dir)
}

/// Remove the socket file at `path` if no server is listening on it. Only a
/// refused connection says so: any other failure to connect, such as no
/// permission to, could be a live server's socket, so it's left alone.
///
/// beanstalkd removes it unasked, which takes the path from a live server: it
/// carries on, but no client can reach it.
async fn remove_stale_socket(path: &Path) -> io::Result<()> {
    if !std::fs::symlink_metadata(path)?.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "there's a file there that isn't a socket",
        ));
    }
    match UnixStream::connect(path).await {
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AddrInUse,
            "a server is already listening there",
        )),
        Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => std::fs::remove_file(path),
        Err(e) => Err(e),
    }
}

/// A file's device and inode.
type FileId = (u64, u64);

/// The file at `path`, not followed if it's a symlink; `None` if it can't be
/// read.
fn file_id(path: &Path) -> Option<FileId> {
    let meta = std::fs::symlink_metadata(path).ok()?;
    Some((meta.dev(), meta.ino()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn http(addr: &str) -> HttpAddr {
        http_addr(addr).unwrap().unwrap()
    }

    #[test]
    fn an_http_address_names_where_to_connect_and_what_to_ask_for() {
        let addr = http("http://q.example.com:8080");
        assert_eq!(addr.connect, "q.example.com:8080");
        assert_eq!(addr.host, "q.example.com:8080");
        assert_eq!(addr.path, "/tuber");

        let addr = http("http://q.example.com/");
        assert_eq!(addr.connect, "q.example.com:80");
        assert_eq!(addr.host, "q.example.com");
        assert_eq!(addr.path, "/tuber");

        assert_eq!(
            http("http://q.example.com/queue/tuber").path,
            "/queue/tuber"
        );
        assert_eq!(http("http://[::1]").connect, "[::1]:80");
        assert_eq!(http("http://[::1]:11301").connect, "[::1]:11301");
    }

    #[test]
    fn other_addresses_are_not_http_ones() {
        for addr in ["localhost:11300", "unix:/run/tuber.sock", "q.example.com"] {
            assert!(http_addr(addr).is_none(), "{addr}");
        }
        for addr in [
            "https://q.example.com",
            "http://",
            "http:///tuber",
            "http://u@q",
            // Sent, it would end the request line, and the rest would be a
            // header of its own.
            "http://q/tuber\r\nX-Injected: yes",
            "http://[::1",
            "http://[::1]8080",
            "http://[q.example.com]",
        ] {
            let refused = http_addr(addr).unwrap().unwrap_err();
            assert_eq!(refused.kind(), io::ErrorKind::InvalidInput, "{addr:?}");
        }
    }

    /// The suite's `vectors/http-addresses.json`, which `tests/conformance.rs`
    /// reads where the suite is checked out: here too, as CI has no copy.
    #[test]
    fn http_addresses_are_read_as_the_conformance_vectors_say() {
        for (addr, connect, path) in [
            ("http://q.example.com", "q.example.com:80", "/tuber"),
            ("http://q.example.com:8080", "q.example.com:8080", "/tuber"),
            ("http://q.example.com/", "q.example.com:80", "/tuber"),
            (
                "http://q.example.com:8080/client1/tuber",
                "q.example.com:8080",
                "/client1/tuber",
            ),
            ("http://10.0.0.5:11301", "10.0.0.5:11301", "/tuber"),
            ("http://[::1]:8080", "[::1]:8080", "/tuber"),
            ("http://[::1]", "[::1]:80", "/tuber"),
            (
                "http://q.example.com/a@b/tuber",
                "q.example.com:80",
                "/a@b/tuber",
            ),
            (
                "http://q.example.com/tuber?x=1",
                "q.example.com:80",
                "/tuber?x=1",
            ),
        ] {
            let read = http(addr);
            assert_eq!(
                (read.connect.as_str(), read.path.as_str()),
                (connect, path),
                "{addr}"
            );
        }
        for addr in [
            "http://user:secret@q.example.com",
            "http://@q.example.com",
            "http://",
            "http://:8080",
            "http://q.example.com:0",
            "http://q.example.com:65536",
            "http://q.example.com:http",
            "http://q.example.com/tuber#top",
            "http://q.example.com/a b",
            "http://q.example.com\r\n/tuber",
            "http://::1:8080",
        ] {
            let refused = http_addr(addr).unwrap().unwrap_err();
            assert_eq!(refused.kind(), io::ErrorKind::InvalidInput, "{addr:?}");
        }
    }

    /// A failed connection names where it tried, and says when the port is
    /// one the address didn't give.
    #[tokio::test]
    async fn a_failed_connection_names_the_address() {
        // Port 1 is tcpmux's, which nothing runs, and no test is given it.
        let addr = "127.0.0.1:1";
        let plain = connect_tcp(addr).await.unwrap_err();
        assert_eq!(plain.kind(), io::ErrorKind::ConnectionRefused);
        let tried = format!("couldn't connect to {addr}: ");
        assert!(plain.to_string().starts_with(&tried), "{plain}");

        let mut http = http_addr(&format!("http://{addr}")).unwrap().unwrap();
        let given = http.connect().await.unwrap_err();
        assert!(given.to_string().starts_with(&tried), "{given}");

        // As if it were the default, since something may listen on port 80.
        http.host = "127.0.0.1".to_string();
        let default = http.connect().await.unwrap_err();
        assert_eq!(default.kind(), io::ErrorKind::ConnectionRefused);
        let tried = format!("couldn't connect to {addr} (the default port for http://): ");
        assert!(default.to_string().starts_with(&tried), "{default}");
    }

    /// Of several servers started at once on the socket file a killed one
    /// left, one gets it. Two could: one removed the file the other had just
    /// made.
    #[test]
    fn one_of_several_servers_started_at_once_replaces_a_stale_socket() {
        const SERVERS: usize = 8;
        let dir = tempfile::tempdir().unwrap();
        for round in 0..50 {
            let path = dir.path().join(format!("{round}.sock"));
            drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
            let together = Barrier::new(SERVERS);
            let serve = || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                together.wait();
                let bound = runtime.block_on(UnixSocket::bind(&path));
                // Keep it open until they've all tried, as a server would.
                together.wait();
                bound.is_ok()
            };
            let bound = std::thread::scope(|s| {
                let servers: Vec<_> = (0..SERVERS).map(|_| s.spawn(serve)).collect();
                let bound = servers.into_iter().map(|s| s.join().unwrap());
                bound.filter(|&ok| ok).count()
            });
            assert_eq!(bound, 1, "round {round}");
        }
    }
}
