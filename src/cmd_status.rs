//! `tuber status`: what a server's `/status` says, for a person, and for the
//! Docker image's `HEALTHCHECK`, which has no `curl` to ask with and goes by
//! the exit code.
//!
//! It asks the metrics port, not the queue's, which is closed on a standby and
//! while a server starts.

use std::io;
use std::net::IpAddr;
use std::time::Duration;

use tokio::io::BufReader;

use crate::net::{self, HttpAddr};
use crate::server::{DEFAULT_LISTEN_ADDR, metrics_host};
use crate::standby::DirId;

const PATH: &str = "/status";
/// How long to wait for an answer, which can take a second from a server whose
/// engine is stuck. Under the image's `HEALTHCHECK` timeout, so that Docker
/// keeps what this says rather than that it was killed.
const TIMEOUT: Duration = Duration::from_secs(3);

/// Print what the server says, and return what to exit with: 0 if all's well,
/// 1 if it isn't or there's no telling.
pub async fn run(addr: Option<&str>) -> i32 {
    let asked = async {
        let addr = resolve(addr, |var| std::env::var(var).ok())?;
        let answer = ask(&addr).await?;
        crate::cli_output::out(format_args!("{}", answer.json))?;
        Ok::<_, io::Error>(is_well(&answer.state))
    };
    match asked.await {
        Ok(true) => 0,
        Ok(false) => 1,
        Err(e) => {
            crate::errln!("error: {e}");
            1
        }
    }
}

/// Whether a server in `state` is doing what it's there for. One that's
/// draining is, though it takes no new jobs: it was told to, its workers need
/// it, and a restart would end the drain. `/status` answers 503 for that and
/// for a standby, as neither is where to send a client. One that's `replaced`,
/// or `waiting` for a primary to copy, needs somebody to do something.
fn is_well(state: &str) -> bool {
    matches!(state, "primary" | "standby" | "draining")
}

/// What a server's `/status` says.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Answer {
    /// All of it, as it came.
    pub json: String,
    pub state: String,
    /// Its WAL's generation. Not there without `-b`, or if it has none yet.
    pub generation: Option<u32>,
    /// Its directory's id, if it can have a standby.
    pub id: Option<DirId>,
}

/// What `/status` at `addr` says. An error if nothing answers in [`TIMEOUT`], or
/// something that isn't tuber does.
pub async fn ask(addr: &HttpAddr) -> io::Result<Answer> {
    let asking = async {
        let (reader, mut writer) = addr.connect().await?.into_split();
        let mut reader = BufReader::new(reader);
        crate::http::get(&mut reader, &mut writer, &addr.host, &addr.path)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", url(addr))))
    };
    let (status, body) = tokio::time::timeout(TIMEOUT, asking).await.map_err(|_| {
        let secs = TIMEOUT.as_secs();
        let why = format!("{} didn't answer in {secs} seconds", url(addr));
        io::Error::new(io::ErrorKind::TimedOut, why)
    })??;
    Answer::read(&body).ok_or_else(|| {
        io::Error::other(format!(
            "{} answered {status}, and not as tuber's /status does",
            url(addr)
        ))
    })
}

fn url(addr: &HttpAddr) -> String {
    format!("http://{}{}", addr.host, addr.path)
}

impl Answer {
    /// `None` if it isn't one tuber's `/status` gives (`server::Report`), which
    /// always starts with the state.
    fn read(json: &str) -> Option<Answer> {
        let mut answer = Answer {
            json: json.to_string(),
            ..Answer::default()
        };
        for (i, (key, value)) in members(json)?.into_iter().enumerate() {
            let text = value.strip_prefix('"').and_then(|v| v.strip_suffix('"'));
            match (i, key) {
                (0, "state") => answer.state = text?.to_string(),
                (0, _) => return None,
                (_, "generation") => answer.generation = value.parse().ok(),
                (_, "id") => answer.id = text.and_then(|id| id.parse().ok()),
                _ => {}
            }
        }
        (!answer.state.is_empty()).then_some(answer)
    }

    /// Whether the server `peer`, which gave this answer, leaves another free to
    /// be promoted: not while it's there, unless its directory is empty and it's
    /// waiting for a primary itself. Whatever else it says it is, it could be
    /// serving in a moment. If it doesn't, why.
    pub fn lets_another_be_promoted(&self, peer: &str) -> Result<(), String> {
        match self.state.as_str() {
            "waiting" => Ok(()),
            state => Err(format!(
                "{peer} still answers, and says it's `{state}`: stop it first, and keep it \
                 stopped"
            )),
        }
    }
}

/// The keys of a JSON object as tuber writes one, and their values, each as it's
/// written there: what's inside another object, or a string, is passed over.
fn members(json: &str) -> Option<Vec<(&str, &str)>> {
    let inside = json.trim().strip_prefix('{')?.strip_suffix('}')?;
    let (mut depth, mut in_string, mut escaped) = (0, false, false);
    let parts = inside.split(|c| {
        match (in_string, c) {
            (true, _) if escaped => escaped = false,
            (true, '\\') => escaped = true,
            (_, '"') => in_string = !in_string,
            (false, '{' | '[') => depth += 1,
            (false, '}' | ']') => depth -= 1,
            (false, ',') => return depth == 0,
            _ => {}
        }
        false
    });
    // No key of tuber's holds a quote.
    (parts.map(|part| part.strip_prefix('"')?.split_once("\":"))).collect()
}

/// Where to ask: `flag`, or else where the server's own env vars put its
/// metrics port, so that inside its container there's nothing to give.
fn resolve(flag: Option<&str>, env: impl Fn(&str) -> Option<String>) -> io::Result<HttpAddr> {
    let refused = |why: String| Err(io::Error::new(io::ErrorKind::InvalidInput, why));
    let env = |var| env(var).filter(|v| !v.trim().is_empty());
    let given = match flag.map(str::trim) {
        Some(url) if url.contains("://") => url.to_string(),
        Some(addr) if !addr.contains(':') || net::unix_path(addr).is_some() => {
            return refused(format!(
                "{addr:?}: expected host:port, where the server's --metrics-port is"
            ));
        }
        Some(addr) if addr.starts_with(':') => format!("http://localhost{addr}"),
        Some(addr) => format!("http://{addr}"),
        None => {
            let Some(port) = env("TUBER_METRICS_PORT") else {
                return refused(
                    "no address: give the server's --metrics-port as -a host:port, \
                     or set TUBER_METRICS_PORT"
                        .into(),
                );
            };
            let listen = env("TUBER_LISTEN").unwrap_or(DEFAULT_LISTEN_ADDR.into());
            let host = env("TUBER_METRICS_LISTEN");
            let host = dialled(metrics_host(host.as_deref(), &listen));
            format!("http://{host}:{port}")
        }
    };
    net::http_addr_at(&given, PATH).unwrap_or_else(|| {
        refused(format!(
            "{given:?}: expected host:port or http://host[:port][/path]"
        ))
    })
}

/// How to dial a host the server listens on: loopback for one that's every
/// address, and an IPv6 address in brackets.
fn dialled(host: &str) -> String {
    match host.parse() {
        Ok(IpAddr::V4(ip)) if ip.is_unspecified() => "127.0.0.1".into(),
        Ok(IpAddr::V6(ip)) if ip.is_unspecified() => "[::1]".into(),
        Ok(IpAddr::V6(ip)) => format!("[{ip}]"),
        _ => host.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where it asks, given `-a` and the environment, or why it can't.
    fn asks(flag: Option<&str>, env: &[(&str, &str)]) -> String {
        let env = |var: &str| {
            let (_, value) = env.iter().find(|(name, _)| *name == var)?;
            Some(value.to_string())
        };
        match resolve(flag, env) {
            Ok(addr) => format!("{} {}", addr.connect, url(&addr)),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn it_asks_where_it_is_told() {
        for (flag, connect, url) in [
            ("db1:9100", "db1:9100", "http://db1:9100/status"),
            (":9100", "localhost:9100", "http://localhost:9100/status"),
            ("[::1]:9100", "[::1]:9100", "http://[::1]:9100/status"),
            ("http://db1:9100", "db1:9100", "http://db1:9100/status"),
            // Behind a proxy that has tuber's HTTP port under a path.
            ("http://q/one/status", "q:80", "http://q/one/status"),
        ] {
            // The flag wins over the environment.
            let env = [("TUBER_METRICS_PORT", "1")];
            assert_eq!(asks(Some(flag), &env), format!("{connect} {url}"));
        }
        for flag in ["db1", "", "unix:/run/tuber.sock"] {
            let said = asks(Some(flag), &[]);
            assert!(said.contains("expected host:port"), "{flag:?}: {said}");
        }
        assert!(asks(Some("https://db1:9100"), &[]).contains("TLS"));
        assert!(asks(Some("ftp://db1:9100"), &[]).contains("expected"));
    }

    /// As the server works out where to listen from the same variables.
    #[test]
    fn it_asks_where_the_servers_environment_puts_it() {
        let port = ("TUBER_METRICS_PORT", "9100");
        for (env, connect) in [
            (vec![port], "127.0.0.1:9100"),
            (vec![port, ("TUBER_LISTEN", "10.0.0.5")], "10.0.0.5:9100"),
            (vec![port, ("TUBER_LISTEN", "::")], "[::1]:9100"),
            (vec![port, ("TUBER_LISTEN", "fd00::5")], "[fd00::5]:9100"),
            (vec![port, ("TUBER_LISTEN", "unix:/s")], "127.0.0.1:9100"),
            (
                vec![
                    port,
                    ("TUBER_LISTEN", "10.0.0.5"),
                    ("TUBER_METRICS_LISTEN", "10.0.0.6"),
                ],
                "10.0.0.6:9100",
            ),
        ] {
            let expected = format!("{connect} http://{connect}/status");
            assert_eq!(asks(None, &env), expected, "{env:?}");
        }
        for env in [vec![], vec![("TUBER_METRICS_PORT", "")]] {
            assert!(asks(None, &env).contains("set TUBER_METRICS_PORT"));
        }
    }

    #[test]
    fn a_standby_and_a_draining_server_are_well() {
        let well = |json: &str| is_well(&Answer::read(json).unwrap().state);
        assert!(well(r#"{"state":"primary","refused_15m":0}"#));
        assert!(well(r#"{"state":"standby","generation":1}"#));
        assert!(well(r#"{"state":"draining"}"#));
        for state in [
            "starting",
            "stopping",
            "stuck",
            "waiting",
            "replaced",
            "something new",
        ] {
            assert!(!well(&format!(r#"{{"state":"{state}"}}"#)), "{state}");
        }
    }

    /// Only from its own fields: not from another object's, nor out of a string
    /// that quotes some.
    #[test]
    fn an_answer_is_read_for_what_tells_two_servers_apart() {
        let id = "00112233445566778899aabbccddeeff";
        let json = format!(
            r#"{{"state":"standby","generation":7,"id":"{id}","mirror":{{"generation":8,"trouble":"a \"generation\":9, {{ \\","list":[1,2]}}}}"#
        );
        let answer = Answer::read(&format!("{json}\n")).unwrap();
        assert_eq!(answer.state, "standby");
        assert_eq!(answer.generation, Some(7));
        assert_eq!(answer.id.unwrap().to_string(), id);

        let nested = r#"{"state":"standby","mirror":{"generation":8,"id":"x"}}"#;
        let answer = Answer::read(nested).unwrap();
        assert_eq!((answer.generation, answer.id), (None, None));
        for other in ["404 Not Found\n", "{}", r#"{"ok":true}"#, r#"{"state":3}"#] {
            assert_eq!(Answer::read(other), None, "{other}");
        }
    }
}
