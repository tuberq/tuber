//! tuber's HTTP front (`docs/auth.md`, phase one). A client sends
//!
//! ```text
//! GET /tuber HTTP/1.1
//! Host: queue.example.com
//! Connection: Upgrade
//! Upgrade: tuber
//! ```
//!
//! the server answers `101 Switching Protocols`, and from then on the
//! connection carries the ordinary protocol, as a plain one does. It's there
//! for what a proxy in front can add: TLS, and later authentication.
//!
//! The front also answers `/status`, `/live` and `/metrics`, as
//! `--metrics-port` does (`server.rs` hands them to [`crate::metrics`]), so a
//! proxy in front can decide who reaches each path.
//!
//! This has both sides: [`accept`] for the server, [`request_upgrade`] for the
//! client. Each reads the other's head through the reader the
//! protocol then goes on with, so bytes sent hard behind the head, such as a
//! client's first command, stay in its buffer for the protocol to read.

use std::io;
use std::time::Duration;

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// The path a client upgrades on.
pub const TUBER_PATH: &str = "/tuber";
/// The protocol it upgrades to, in `Upgrade`.
pub const TUBER_PROTOCOL: &str = "tuber";

/// Longest line in a head, the first line and each header alike.
const MAX_LINE: u64 = 8 * 1024;
/// Most header lines in a head.
const MAX_HEADERS: usize = 100;
/// Time allowed for a whole head to arrive.
pub const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// A request or response head: its first line, and its headers.
#[derive(Debug, PartialEq, Eq)]
pub struct Head {
    /// The request line or status line, without its line ending.
    pub start: String,
    headers: Vec<(String, String)>,
}

impl Head {
    /// The first `name` header's value, case ignored in the name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// The path a request asks for, without its query.
    pub fn path(&self) -> &str {
        path_of(&self.start)
    }

    /// Whether any `name` header lists `token`, as in `Connection: keep-alive,
    /// Upgrade`. Case is ignored in both.
    pub fn lists(&self, name: &str, token: &str) -> bool {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .flat_map(|(_, v)| v.split(','))
            .any(|t| t.trim().eq_ignore_ascii_case(token))
    }
}

/// Why a head couldn't be read.
#[derive(Debug)]
pub enum HeadError {
    /// It didn't all arrive in time.
    Timeout,
    /// A line, or the number of headers, went past the limits.
    TooLarge,
    /// Not HTTP: a first line that isn't one, a header without a colon, or
    /// bytes that aren't UTF-8.
    Malformed,
    /// The connection closed or failed first.
    Closed(io::Error),
}

/// Read a head, giving up after `timeout`. `first_line_ok` checks the first
/// line as soon as it's in, so that something that isn't HTTP, such as a
/// beanstalkd command, is refused then rather than waited on for headers
/// that won't come.
pub async fn read_head<R>(
    reader: &mut R,
    timeout: Duration,
    first_line_ok: fn(&str) -> bool,
) -> Result<Head, HeadError>
where
    R: AsyncBufRead + Unpin,
{
    let read = async {
        let mut buf = Vec::new();
        let start = read_line(reader, &mut buf).await?;
        if !first_line_ok(&start) {
            return Err(HeadError::Malformed);
        }
        let mut headers = Vec::new();
        loop {
            let line = read_line(reader, &mut buf).await?;
            if line.is_empty() {
                return Ok(Head { start, headers });
            }
            if headers.len() == MAX_HEADERS {
                return Err(HeadError::TooLarge);
            }
            // A line starting with whitespace continues the last one, which
            // RFC 9112 says to refuse.
            if line.starts_with([' ', '\t']) {
                return Err(HeadError::Malformed);
            }
            let (name, value) = line.split_once(':').ok_or(HeadError::Malformed)?;
            if name.is_empty() || name.contains(|c: char| c.is_ascii_whitespace()) {
                return Err(HeadError::Malformed);
            }
            headers.push((name.to_string(), value.trim().to_string()));
        }
    };
    tokio::time::timeout(timeout, read)
        .await
        .unwrap_or(Err(HeadError::Timeout))
}

/// One line of a head, without its line ending.
async fn read_line<R>(reader: &mut R, buf: &mut Vec<u8>) -> Result<String, HeadError>
where
    R: AsyncBufRead + Unpin,
{
    buf.clear();
    let n = (&mut *reader)
        .take(MAX_LINE)
        .read_until(b'\n', buf)
        .await
        .map_err(HeadError::Closed)?;
    if !buf.ends_with(b"\n") {
        return Err(if n as u64 == MAX_LINE {
            HeadError::TooLarge
        } else {
            HeadError::Closed(io::ErrorKind::UnexpectedEof.into())
        });
    }
    buf.pop();
    if buf.ends_with(b"\r") {
        buf.pop();
    }
    String::from_utf8(std::mem::take(buf)).map_err(|_| HeadError::Malformed)
}

/// Whether `line` is a request line: a method, a target and an HTTP version.
fn is_request_line(line: &str) -> bool {
    let mut words = line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        return false;
    };
    !method.is_empty() && target.starts_with('/') && version.starts_with("HTTP/")
}

/// Whether `line` is a status line: an HTTP version and a three-digit code.
fn is_status_line(line: &str) -> bool {
    status_code(line).is_some()
}

/// The code in a status line, as in `HTTP/1.1 101 Switching Protocols`.
fn status_code(line: &str) -> Option<u16> {
    let mut words = line.splitn(3, ' ');
    let version = words.next()?;
    let code = words.next()?;
    if !version.starts_with("HTTP/") || code.len() != 3 {
        return None;
    }
    code.parse().ok()
}

/// A short response that closes the connection: an error, with its reason as
/// the body. `extra` is headers, each with its line ending.
pub fn refusal(status: &str, extra: &str) -> String {
    let body = format!("{status}\n");
    format!(
        "HTTP/1.1 {status}\r\n\
         {extra}\
         Content-Type: text/plain\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    )
}

/// What a request on the HTTP front came to.
#[derive(Debug, PartialEq, Eq)]
///
/// Both requests the caller answers come with their head, headers and all:
/// what `ee/`'s `/mirror` needs to check its own upgrade, and both paths the
/// identity a proxy passes in `Remote-User` and `Remote-Groups`
/// (`docs/auth.md`, phase two).
pub enum Request {
    /// A good upgrade to tuber on [`TUBER_PATH`], not yet answered: the
    /// caller answers it with [`switch`], or [`unavailable`] if it can't serve.
    Tuber(Head),
    /// A request for another path, such as `/status`, for the caller to
    /// answer.
    Other(Head),
    /// Refused, or gone. Answered if it could be; close the connection.
    Done,
}

/// The server's side: read a request from a client on the HTTP port.
/// Anything wrong with it, or with an upgrade to tuber, is answered here; a
/// good upgrade, or a request for another path, is left to the caller.
pub async fn accept<R, W>(reader: &mut R, writer: &mut W) -> Request
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let refused = match read_head(reader, READ_TIMEOUT, is_request_line).await {
        Ok(head) if head.path() != TUBER_PATH => return Request::Other(head),
        Ok(head) => match check_upgrade(&head, TUBER_PROTOCOL) {
            Ok(()) => return Request::Tuber(head),
            Err(refused) => refused,
        },
        Err(HeadError::Timeout) => refusal("408 Request Timeout", ""),
        Err(HeadError::TooLarge) => refusal("431 Request Header Fields Too Large", ""),
        Err(HeadError::Malformed) => refusal("400 Bad Request", ""),
        Err(HeadError::Closed(e)) => {
            tracing::debug!("HTTP client went away before its request was in: {e}");
            return Request::Done;
        }
    };
    let _ = writer.write_all(refused.as_bytes()).await;
    Request::Done
}

/// Answer an upgrade to `protocol` with `101`: from then on, that's what the
/// connection speaks.
pub async fn switch<W: AsyncWrite + Unpin>(writer: &mut W, protocol: &str) -> io::Result<()> {
    let switched = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Connection: Upgrade\r\n\
         Upgrade: {protocol}\r\n\
         \r\n"
    );
    writer.write_all(switched.as_bytes()).await
}

/// What an upgrade to tuber is answered with while the server can't serve:
/// it's starting, reading its WAL, or stopping. `/status` says which.
pub fn unavailable() -> String {
    refusal("503 Service Unavailable", "Retry-After: 1\r\n")
}

/// The path in a request line, without its query.
fn path_of(request_line: &str) -> &str {
    let target = request_line.split(' ').nth(1).unwrap_or("");
    target.split('?').next().unwrap_or(target)
}

/// Whether a request is an upgrade to `protocol`, on a path where it can be,
/// or else what to answer it with.
pub fn check_upgrade(head: &Head, protocol: &str) -> Result<(), String> {
    let mut words = head.start.split(' ');
    let (method, version) = (words.next().unwrap_or(""), words.nth(1).unwrap_or(""));
    // An upgrade is HTTP/1.1's: 1.0 has none, and 2 does it differently.
    if version != "HTTP/1.1" {
        return Err(refusal("505 HTTP Version Not Supported", ""));
    }
    if method != "GET" {
        return Err(refusal("405 Method Not Allowed", "Allow: GET\r\n"));
    }
    // A request for anything else, a websocket say, is told what it can have,
    // as RFC 9110 has a 426 do.
    if !head.lists("Connection", "upgrade") || !head.lists("Upgrade", protocol) {
        return Err(refusal(
            "426 Upgrade Required",
            &format!("Connection: Upgrade\r\nUpgrade: {protocol}\r\n"),
        ));
    }
    Ok(())
}

/// The client's side: ask the server to switch this connection to `protocol`,
/// and read its answer. `host` goes in `Host`, and `path` is where it's asked:
/// [`TUBER_PATH`] for tuber, unless a proxy in front puts it elsewhere.
///
/// A refusal is an error naming the status, as `401 Unauthorized`. A 401 or
/// 403 is `PermissionDenied`, which trying again won't change.
pub async fn request_upgrade<R, W>(
    reader: &mut R,
    writer: &mut W,
    host: &str,
    path: &str,
    protocol: &str,
) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let request = format!(
        "GET {path} HTTP/1.1\r\n\
         Host: {host}\r\n\
         Connection: Upgrade\r\n\
         Upgrade: {protocol}\r\n\
         User-Agent: tuber/{}\r\n\
         \r\n",
        env!("CARGO_PKG_VERSION")
    );
    writer.write_all(request.as_bytes()).await?;
    let head = match read_head(reader, READ_TIMEOUT, is_status_line).await {
        Ok(head) => head,
        Err(HeadError::Closed(e)) => return Err(e),
        Err(HeadError::Timeout) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("http://{host}{path} didn't answer the upgrade"),
            ));
        }
        // Most likely tuber's plain port, which answers the request's lines
        // as commands. Trying again won't change that, so it's the address
        // that's wrong.
        Err(HeadError::TooLarge | HeadError::Malformed) => {
            let answer = NotHttp(format!(
                "http://{host}{path} didn't answer in HTTP: if that's tuber's plain port, \
                 give it as {host}, without http://"
            ));
            return Err(io::Error::new(io::ErrorKind::InvalidInput, answer));
        }
    };
    let code = status_code(&head.start).unwrap_or(0);
    if code == 101 && head.lists("Upgrade", protocol) {
        return Ok(());
    }
    let status = head.start.split_once(' ').map_or("", |(_, status)| status);
    let kind = match code {
        401 | 403 => io::ErrorKind::PermissionDenied,
        _ => io::ErrorKind::ConnectionRefused,
    };
    let why = match code {
        101 => format!(
            "switched to {:?}, not {protocol}",
            head.header("Upgrade").unwrap_or("")
        ),
        _ => format!("answered {status}"),
    };
    let refused = NotUpgraded {
        code,
        message: format!("http://{host}{path} {why}"),
    };
    Err(io::Error::new(kind, refused))
}

/// Longest body [`get`] reads. `/status`'s is a few hundred bytes.
const MAX_BODY: u64 = 64 * 1024;

/// Ask for `path`, and return the answer's status, as `200 OK`, and its body.
/// An error says what's wrong with the answer, not whose it is.
pub async fn get<R, W>(
    reader: &mut R,
    writer: &mut W,
    host: &str,
    path: &str,
) -> io::Result<(String, String)>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    // 1.0, so that a proxy in front can't send the body in chunks.
    let request = format!(
        "GET {path} HTTP/1.0\r\n\
         Host: {host}\r\n\
         User-Agent: tuber/{}\r\n\
         \r\n",
        env!("CARGO_PKG_VERSION")
    );
    writer.write_all(request.as_bytes()).await?;
    let head = match read_head(reader, READ_TIMEOUT, is_status_line).await {
        Ok(head) => head,
        Err(HeadError::Closed(e)) => return Err(e),
        Err(HeadError::Timeout) => return Err(io::ErrorKind::TimedOut.into()),
        Err(HeadError::TooLarge | HeadError::Malformed) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "it didn't answer in HTTP",
            ));
        }
    };
    // Without a length, the body ends where the connection does.
    let length = head.header("Content-Length").and_then(|n| n.parse().ok());
    let mut body = Vec::new();
    reader
        .take(length.unwrap_or(MAX_BODY).min(MAX_BODY))
        .read_to_end(&mut body)
        .await?;
    let status = head.start.split_once(' ').map_or("", |(_, status)| status);
    Ok((
        status.to_string(),
        String::from_utf8_lossy(&body).into_owned(),
    ))
}

/// The error inside the `io::Error` [`request_upgrade`] gives for an answer
/// in HTTP that isn't the switch asked for: a `401` from a proxy that wants a
/// credential, a `503` from a tuber starting, a `101` to another protocol.
#[derive(Debug)]
pub struct NotUpgraded {
    /// The status code, 0 for a status line without one.
    pub code: u16,
    message: String,
}

impl NotUpgraded {
    /// The one in `e`, if it is one.
    pub fn of(e: &io::Error) -> Option<&NotUpgraded> {
        e.get_ref()?.downcast_ref()
    }
}

impl std::fmt::Display for NotUpgraded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for NotUpgraded {}

/// The error inside the `io::Error` [`request_upgrade`] gives when the other
/// end doesn't answer in HTTP: most likely tuber's plain port, given as an
/// `http://` address. The other way round is [`crate::client::AnsweredInHttp`].
#[derive(Debug)]
pub struct NotHttp(String);

impl NotHttp {
    pub fn is(e: &io::Error) -> bool {
        e.get_ref().is_some_and(|inner| inner.is::<NotHttp>())
    }
}

impl std::fmt::Display for NotHttp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for NotHttp {}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncWriteExt, BufReader, duplex};

    /// A body as long as its header says, whatever the connection does after,
    /// or as long as the connection is open.
    #[tokio::test]
    async fn get_reads_the_status_and_the_body() {
        async fn get_from(answer: &str) -> io::Result<(String, String)> {
            let (client, mut server) = duplex(1024);
            server.write_all(answer.as_bytes()).await.unwrap();
            // One with a length goes on being open to send more.
            if !answer.contains("Content-Length") {
                server.shutdown().await.unwrap();
            }
            let (read, mut write) = tokio::io::split(client);
            get(&mut BufReader::new(read), &mut write, "t", "/status").await
        }
        let expected = ("503 Service Unavailable".to_string(), "{}\n".to_string());
        for headers in ["Content-Length: 3\r\n", ""] {
            let answer = format!("HTTP/1.1 503 Service Unavailable\r\n{headers}\r\n{{}}\n");
            assert_eq!(get_from(&answer).await.unwrap(), expected);
        }
        // tuber's plain port.
        let e = get_from("UNKNOWN_COMMAND\r\n").await.unwrap_err();
        assert_eq!(e.to_string(), "it didn't answer in HTTP");
    }

    /// Run `accept` on `request`, and return what it answered and what it
    /// came to.
    async fn answer(request: &[u8]) -> (String, Request) {
        let (mut client, server) = duplex(64 * 1024);
        client.write_all(request).await.unwrap();
        client.shutdown().await.unwrap();
        let (server_read, mut server_write) = tokio::io::split(server);
        let mut reader = BufReader::new(server_read);
        let came_to = accept(&mut reader, &mut server_write).await;
        drop(server_write);
        drop(reader);
        let mut reply = String::new();
        client.read_to_string(&mut reply).await.unwrap();
        (reply, came_to)
    }

    const UPGRADE: &[u8] =
        b"GET /tuber HTTP/1.1\r\nHost: q\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n";

    /// A good upgrade is left for the server to answer, as it may not be
    /// serving yet.
    #[tokio::test]
    async fn an_upgrade_to_tuber_is_left_to_the_server() {
        let (reply, came_to) = answer(UPGRADE).await;
        let Request::Tuber(head) = came_to else {
            panic!("{came_to:?}")
        };
        assert_eq!(head.header("host"), Some("q"));
        assert_eq!(reply, "");
    }

    #[tokio::test]
    async fn the_switch_and_the_refusal_while_not_serving() {
        let mut switched = Vec::new();
        switch(&mut switched, TUBER_PROTOCOL).await.unwrap();
        assert_eq!(
            String::from_utf8(switched).unwrap(),
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n"
        );
        let refused = unavailable();
        assert!(
            refused.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{refused}"
        );
        assert!(refused.contains("\r\nRetry-After: 1\r\n"), "{refused}");
    }

    /// What a client sends hard behind its head is the protocol's: reading
    /// the head mustn't swallow it.
    #[tokio::test]
    async fn bytes_after_the_head_stay_for_the_protocol() {
        let mut request = UPGRADE.to_vec();
        request.extend_from_slice(b"use orders\r\n");
        let (client, server) = duplex(64 * 1024);
        let (mut client_read, mut client_write) = tokio::io::split(client);
        client_write.write_all(&request).await.unwrap();
        let (server_read, mut server_write) = tokio::io::split(server);
        let mut reader = BufReader::new(server_read);
        let came_to = accept(&mut reader, &mut server_write).await;
        assert!(matches!(came_to, Request::Tuber(_)), "{came_to:?}");
        switch(&mut server_write, TUBER_PROTOCOL).await.unwrap();
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(line, "use orders\r\n");
        drop(server_write);
        drop(reader);
        let mut reply = String::new();
        client_read.read_to_string(&mut reply).await.unwrap();
        assert!(reply.starts_with("HTTP/1.1 101 "), "{reply}");
    }

    #[tokio::test]
    async fn tokens_are_matched_in_lists_and_whatever_their_case() {
        let (_, came_to) = answer(
            b"GET /tuber?x=1 HTTP/1.1\r\nconnection: keep-alive, UPGRADE\r\nupgrade: tuber/2, Tuber\r\n\r\n",
        )
        .await;
        assert!(matches!(came_to, Request::Tuber(_)), "{came_to:?}");
    }

    #[tokio::test]
    async fn a_request_for_another_protocol_is_told_to_upgrade_to_tuber() {
        for request in [
            &b"GET /tuber HTTP/1.1\r\nHost: q\r\n\r\n"[..],
            b"GET /tuber HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n",
            b"GET /tuber HTTP/1.1\r\nUpgrade: tuber\r\n\r\n",
        ] {
            let (reply, came_to) = answer(request).await;
            assert_eq!(came_to, Request::Done);
            assert!(
                reply.starts_with("HTTP/1.1 426 Upgrade Required\r\n"),
                "{reply}"
            );
            assert!(reply.contains("\r\nUpgrade: tuber\r\n"), "{reply}");
        }
    }

    /// `/status` and `/metrics` are the server's to answer, over HTTP/1.0 too,
    /// as a load balancer's check may be; so is a path it doesn't know.
    #[tokio::test]
    async fn a_request_for_another_path_is_left_to_the_caller() {
        for request in [
            "GET /status HTTP/1.0",
            "HEAD /status?verbose HTTP/1.1",
            "GET /metrics HTTP/1.1",
            "GET /mirror HTTP/1.1",
        ] {
            let (reply, came_to) = answer(format!("{request}\r\nHost: q\r\n\r\n").as_bytes()).await;
            assert_eq!(reply, "", "{request}");
            let Request::Other(head) = came_to else {
                panic!("{request}: {came_to:?}")
            };
            assert_eq!(head.start, request);
            assert_eq!(head.header("Host"), Some("q"), "{request}");
        }
    }

    #[tokio::test]
    async fn other_requests_are_refused() {
        for (request, status) in [
            (
                &b"POST /tuber HTTP/1.1\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n"[..],
                "405",
            ),
            (
                b"GET /tuber HTTP/1.0\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n",
                "505",
            ),
            (b"GET /tuber HTTP/1.1\r\nUpgrade tuber\r\n\r\n", "400"),
            (b"GET /tuber HTTP/1.1\r\n folded\r\n\r\n", "400"),
        ] {
            let (reply, came_to) = answer(request).await;
            assert_eq!(came_to, Request::Done);
            assert!(reply.starts_with(&format!("HTTP/1.1 {status} ")), "{reply}");
            assert!(reply.contains("Connection: close\r\n"), "{reply}");
        }
    }

    /// A beanstalkd client pointed at the HTTP port is answered at once,
    /// rather than left waiting for headers it won't send.
    #[tokio::test]
    async fn a_beanstalkd_command_is_refused_at_once() {
        let (mut client, server) = duplex(1024);
        client.write_all(b"stats\r\n").await.unwrap();
        let (server_read, mut server_write) = tokio::io::split(server);
        let mut reader = BufReader::new(server_read);
        let came_to = tokio::time::timeout(
            Duration::from_secs(1),
            accept(&mut reader, &mut server_write),
        )
        .await
        .expect("refused without waiting");
        assert_eq!(came_to, Request::Done);
    }

    #[tokio::test]
    async fn a_head_too_large_is_refused() {
        let mut long_line = b"GET /tuber HTTP/1.1\r\nX: ".to_vec();
        long_line.extend(std::iter::repeat_n(b'a', MAX_LINE as usize));
        long_line.extend_from_slice(b"\r\n\r\n");
        let (reply, _) = answer(&long_line).await;
        assert!(reply.starts_with("HTTP/1.1 431 "), "{reply}");

        let mut many = b"GET /tuber HTTP/1.1\r\n".to_vec();
        for i in 0..=MAX_HEADERS {
            many.extend_from_slice(format!("X-{i}: y\r\n").as_bytes());
        }
        many.extend_from_slice(b"\r\n");
        let (reply, _) = answer(&many).await;
        assert!(reply.starts_with("HTTP/1.1 431 "), "{reply}");
    }

    #[tokio::test]
    async fn a_head_that_never_ends_times_out() {
        let (mut client, server) = duplex(1024);
        client.write_all(b"GET /tuber HTTP/1.1\r\n").await.unwrap();
        let mut reader = BufReader::new(server);
        let read = read_head(&mut reader, Duration::from_millis(50), is_request_line).await;
        assert!(matches!(read, Err(HeadError::Timeout)), "{read:?}");
    }

    /// Run `request_upgrade` against a server that answers `reply`.
    async fn ask(reply: &'static [u8]) -> (io::Result<()>, String) {
        let (client, server) = duplex(64 * 1024);
        let (client_read, mut client_write) = tokio::io::split(client);
        let (server_read, mut server_write) = tokio::io::split(server);
        let server = tokio::spawn(async move {
            let mut reader = BufReader::new(server_read);
            let head = read_head(&mut reader, READ_TIMEOUT, is_request_line)
                .await
                .unwrap();
            server_write.write_all(reply).await.unwrap();
            head
        });
        let mut reader = BufReader::new(client_read);
        let asked = request_upgrade(
            &mut reader,
            &mut client_write,
            "q:80",
            "/tuber",
            TUBER_PROTOCOL,
        )
        .await;
        let head = server.await.unwrap();
        let sent = format!(
            "{} | {} | {}",
            head.start,
            head.header("Connection").unwrap_or(""),
            head.header("Upgrade").unwrap_or("")
        );
        (asked, sent)
    }

    #[tokio::test]
    async fn the_client_asks_for_tuber_and_takes_the_switch() {
        let (asked, sent) = ask(
            b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tuber\r\n\r\n",
        )
        .await;
        asked.unwrap();
        assert_eq!(sent, "GET /tuber HTTP/1.1 | Upgrade | tuber");
    }

    #[tokio::test]
    async fn the_client_reports_a_refusal_by_its_status() {
        let (asked, _) = ask(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n").await;
        let e = asked.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(e.to_string(), "http://q:80/tuber answered 401 Unauthorized");

        let (asked, _) = ask(b"HTTP/1.1 404 Not Found\r\n\r\n").await;
        let e = asked.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::ConnectionRefused);
        assert_eq!(e.to_string(), "http://q:80/tuber answered 404 Not Found");

        let (asked, _) =
            ask(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n").await;
        assert!(asked.unwrap_err().to_string().contains("not tuber"));
    }
}
