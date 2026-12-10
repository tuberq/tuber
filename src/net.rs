//! What the server listens on and clients dial: a TCP address, or a Unix
//! socket named `unix:<path>`, as beanstalkd's `-l` takes it.

use std::fmt;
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
    UnixStream::connect(path)
        .await
        .map_err(|e| io::Error::new(e.kind(), format!("unix:{}: {e}", path.display())))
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
