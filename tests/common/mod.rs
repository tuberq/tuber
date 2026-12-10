//! A server in this process and a connection to it, for the tests that need no
//! more.
#![allow(dead_code)] // each test target uses some of it

use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;

pub struct TestServer {
    pub port: u16,
    handle: JoinHandle<()>,
}

impl TestServer {
    pub async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = tokio::spawn(async move {
            tuber::server::run_with_listener(listener, 65535, None, None)
                .await
                .ok();
        });
        TestServer { port, handle }
    }

    pub async fn connect(&self) -> TestConn {
        let stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (reader, writer) = stream.into_split();
        TestConn {
            reader: BufReader::new(reader),
            writer,
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub struct TestConn {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
}

impl TestConn {
    pub async fn send(&mut self, s: &str) {
        self.writer.write_all(s.as_bytes()).await.unwrap();
    }

    pub async fn readline(&mut self) -> String {
        let mut buf = String::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                self.reader.read_line(&mut buf).await.unwrap();
                if buf.ends_with("\r\n") || buf.is_empty() {
                    break;
                }
            }
        })
        .await
        .expect("readline timed out after 5s");
        buf.trim_end().to_string()
    }

    /// Send `line` and assert the reply.
    pub async fn ck(&mut self, line: &str, expected: &str) {
        self.send(&format!("{line}\r\n")).await;
        let got = self.readline().await;
        assert_eq!(got, expected, "reply to {line:?}");
    }

    /// Put a one-byte job with `tags` into the used tube; its id.
    pub async fn put(&mut self, pri: u32, tags: &str) -> u64 {
        let line = if tags.is_empty() {
            format!("put {pri} 0 60 1\r\nx\r\n")
        } else {
            format!("put {pri} 0 60 1 {tags}\r\nx\r\n")
        };
        self.send(&line).await;
        let reply = self.readline().await;
        reply
            .strip_prefix("INSERTED ")
            .unwrap_or_else(|| panic!("expected INSERTED, got {reply:?}"))
            .parse()
            .unwrap()
    }

    /// Read a `RESERVED <id> <bytes> [meta]` reply and its body; the id and
    /// the whole line.
    pub async fn read_reserved(&mut self) -> (u64, String) {
        let line = self.readline().await;
        let id = line
            .strip_prefix("RESERVED ")
            .unwrap_or_else(|| panic!("expected RESERVED, got {line:?}"))
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        self.readline().await;
        (id, line)
    }

    /// `reserve-with-timeout 0`: the job reserved, or None on TIMED_OUT.
    pub async fn reserve_now(&mut self) -> Option<u64> {
        self.send("reserve-with-timeout 0\r\n").await;
        let line = self.readline().await;
        if line == "TIMED_OUT" {
            return None;
        }
        let id = line
            .strip_prefix("RESERVED ")
            .unwrap_or_else(|| panic!("expected RESERVED or TIMED_OUT, got {line:?}"))
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        self.readline().await;
        Some(id)
    }

    /// Read an `OK <len>` reply's body.
    pub async fn read_ok_body(&mut self) -> String {
        let header = self.readline().await;
        let len: usize = header
            .strip_prefix("OK ")
            .unwrap_or_else(|| panic!("expected OK, got {header:?}"))
            .parse()
            .unwrap();
        let mut body = vec![0u8; len + 2];
        tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut body))
            .await
            .expect("read_ok_body timed out")
            .unwrap();
        String::from_utf8(body[..len].to_vec()).unwrap()
    }

    /// Send `cmd` and read its `OK` reply's body.
    pub async fn stats(&mut self, cmd: &str) -> String {
        self.send(&format!("{cmd}\r\n")).await;
        self.read_ok_body().await
    }
}

/// The value of `field` in a flat YAML stats body.
pub fn field<'a>(body: &'a str, field: &str) -> &'a str {
    let prefix = format!("{field}: ");
    body.lines()
        .find_map(|l| l.strip_prefix(prefix.as_str()))
        .unwrap_or_else(|| panic!("no {field} in {body}"))
}

/// The metrics of the server on `port`.
pub async fn scrape(port: u16) -> String {
    let ml = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mport = ml.local_addr().unwrap().port();
    tokio::spawn(tuber::metrics::serve_with_listener(
        ml,
        format!("127.0.0.1:{port}"),
    ));
    let mut s = TcpStream::connect(("127.0.0.1", mport)).await.unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: t\r\n\r\n")
        .await
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).await.unwrap();
    let resp = String::from_utf8(resp).unwrap();
    resp.split_once("\r\n\r\n").unwrap().1.to_string()
}
