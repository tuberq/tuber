//! The tuber-client-conformance suite, run against the client in the
//! `tuber` binary (`tuber::client`, behind `tuber put` and `tuber work`):
//! every case in its `cases/` against a fake server on a real socket, and its
//! `vectors/http-addresses.json`. The suite is `../tuber-client-conformance`
//! from this checkout, or `$TUBER_CLIENT_CONFORMANCE`; without it these pass
//! with a message. Its README has the rules this follows.
//!
//!     cargo test --test conformance

// conformance-rules: 2

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tuber::client::{
    AnsweredInHttp, MalformedReply, PutBatchReply, PutTags, ReserveResult, TuberClient,
};
use tuber::http::{NotHttp, NotUpgraded};

/// This client's repository in `clients.json`, and its column in
/// `clients.md`.
const NAME: &str = "tuber";
const COLUMN: &str = "tuber CLI";

/// Rule 8.
const BOUND: Duration = Duration::from_secs(10);

/// The README's Operations that this harness has a call for. The client
/// has no `peek-ready`.
const OPS: [&str; 10] = [
    "use",
    "watch",
    "ignore",
    "put",
    "put_batch",
    "reserve_with_timeout",
    "delete",
    "release",
    "bury",
    "touch",
];

/// The tuber checkout.
fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn suite_dir() -> Option<PathBuf> {
    let dir = match std::env::var_os("TUBER_CLIENT_CONFORMANCE") {
        Some(dir) => PathBuf::from(dir),
        None => repo().parent().unwrap().join("tuber-client-conformance"),
    };
    if dir.join("suite.json").exists() {
        return Some(dir);
    }
    eprintln!(
        "no tuber-client-conformance at {}: set TUBER_CLIENT_CONFORMANCE",
        dir.display()
    );
    None
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(path).unwrap())
        .unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

fn str_of<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or("")
}

// conformance: http-address-read-as-the-vectors-say
#[test]
fn http_addresses_are_read_as_the_vectors_say() {
    let Some(suite) = suite_dir() else { return };
    let vectors = read_json(&suite.join("vectors/http-addresses.json"));
    let https = features(&suite).get("https").is_some_and(|c| c == "in");
    let mut wrong = Vec::new();
    for v in vectors["valid"].as_array().unwrap() {
        let address = str_of(v, "address");
        let read = tuber::net::http_addr(address).expect("an http:// or https:// address");
        // No TLS: refused, with nothing sent, until clients.md says it's in.
        if v["tls"] == true && !https {
            if read.is_ok() {
                wrong.push(format!("{address:?} taken, with no TLS to dial it"));
            }
            continue;
        }
        let want =
            json!({ "tls": v["tls"], "host": v["host"], "port": v["port"], "path": v["path"] });
        let got = read.map(|http| {
            let (host, port) = http.connect.rsplit_once(':').unwrap();
            // Dialled without the brackets an IPv6 host is written in.
            let host = host.trim_start_matches('[').trim_end_matches(']');
            json!({ "tls": false, "host": host, "port": port.parse::<u16>().unwrap(), "path": http.path })
        });
        match got {
            Ok(got) if got == want => {}
            Ok(got) => wrong.push(format!("{address:?} read as {got}, not {want}")),
            Err(e) => wrong.push(format!("{address:?} refused ({e}), not read as {want}")),
        }
    }
    for v in vectors["invalid"].as_array().unwrap() {
        let address = str_of(v, "address");
        if let Some(Ok(read)) = tuber::net::http_addr(address) {
            wrong.push(format!(
                "{address:?} read as {read:?}, not refused: {}",
                str_of(v, "note")
            ));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cases() {
    let Some(suite) = suite_dir() else { return };
    let started = SystemTime::now();
    let meta = read_json(&suite.join("suite.json"));
    let needs = needs(&suite);
    let features = features(&suite);
    let mut paths: Vec<PathBuf> = std::fs::read_dir(suite.join("cases"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "json"))
        .collect();
    paths.sort();

    let mut results = BTreeMap::new();
    let mut failed = Vec::new();
    let mut skipped = Vec::new();
    for path in paths {
        let bytes = std::fs::read(&path).unwrap();
        let sha = hex(&Sha256::digest(&bytes));
        let case: Value = serde_json::from_slice(&bytes).unwrap();
        let id = str_of(&case, "id").to_string();
        let outcome = match skip_reason(&case, &needs, &features) {
            Some(why) => {
                skipped.push(format!("{id}: {why}"));
                "skip"
            }
            None => {
                let profile = read_json(
                    &suite
                        .join("servers")
                        .join(format!("{}.json", str_of(&case, "server"))),
                );
                let failures = judge(&case, &meta, profile).await;
                if failures.is_empty() {
                    "pass"
                } else {
                    failed.push(format!(
                        "{id}: {}\n  {}",
                        str_of(&case, "summary"),
                        failures.join("\n  ")
                    ));
                    "fail"
                }
            }
        };
        results.insert(id, json!({ "outcome": outcome, "sha256": sha }));
    }
    write_results(&suite, &meta, started, results);
    for s in &skipped {
        eprintln!("skipped {s}");
    }
    assert!(
        failed.is_empty(),
        "{} failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// What each requirement needs, by id.
fn needs(suite: &Path) -> BTreeMap<String, Value> {
    let mut needs = BTreeMap::new();
    for entry in std::fs::read_dir(suite.join("manifests")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        for req in read_json(&path)["requirements"].as_array().unwrap() {
            needs.insert(
                str_of(req, "id").to_string(),
                req.get("needs").cloned().unwrap_or(Value::Null),
            );
        }
    }
    needs
}

/// This client's cell for each row of `clients.md`'s tables (rule 10).
fn features(suite: &Path) -> BTreeMap<String, String> {
    let text = std::fs::read_to_string(suite.join("clients.md")).unwrap();
    let cells = |line: &str| -> Vec<String> {
        line.trim()
            .trim_matches('|')
            .split('|')
            .map(|c| c.trim().to_string())
            .collect()
    };
    let mut features = BTreeMap::new();
    for table in ["commands", "features"] {
        let begin = format!("<!-- {table}:begin -->");
        let end = format!("<!-- {table}:end -->");
        let Some(body) = text
            .split_once(&begin)
            .and_then(|(_, rest)| rest.split_once(&end))
            .map(|(b, _)| b)
        else {
            continue;
        };
        let mut lines = body.lines().filter(|l| l.trim_start().starts_with('|'));
        let Some(column) = lines
            .next()
            .and_then(|head| cells(head).iter().position(|c| c == COLUMN))
        else {
            continue;
        };
        for line in lines.skip(1) {
            let row = cells(line);
            let cell = row
                .get(column)
                .and_then(|c| c.split_whitespace().next())
                .unwrap_or("");
            features.insert(row[0].trim_matches('`').to_string(), cell.to_string());
        }
    }
    features
}

/// Why this client can't be held to `case`, or `None`.
fn skip_reason(
    case: &Value,
    needs: &BTreeMap<String, Value>,
    features: &BTreeMap<String, String>,
) -> Option<String> {
    let calls = case["calls"].as_array().unwrap();
    let missing: Vec<&str> = calls
        .iter()
        .map(|c| str_of(c, "op"))
        .filter(|op| !OPS.contains(op))
        .collect();
    if !missing.is_empty() {
        return Some(format!("no call for {}", missing.join(", ")));
    }
    let gate = needs.get(str_of(case, "requirement"))?.get("feature")?;
    let wanted: Vec<&str> = match gate {
        Value::Array(names) => names.iter().filter_map(Value::as_str).collect(),
        other => other.as_str().into_iter().collect(),
    };
    if wanted
        .iter()
        .any(|f| features.get(*f).is_some_and(|c| c == "in"))
    {
        return None;
    }
    Some(format!(
        "needs {}, which clients.md doesn't have as in for {COLUMN}",
        wanted.join(" or ")
    ))
}

/// Rule 11.
fn write_results(
    suite: &Path,
    meta: &Value,
    started: SystemTime,
    results: BTreeMap<String, Value>,
) {
    let path = match std::env::var_os("TUBER_CLIENT_RESULTS") {
        Some(path) => PathBuf::from(path),
        None => suite.join("results").join(format!("{NAME}.json")),
    };
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(repo())
            .args(args)
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default()
    };
    let dirty = !git(&["status", "--porcelain", "--untracked-files=no"]).is_empty();
    let commit = format!(
        "{}{}",
        git(&["rev-parse", "--short", "HEAD"]),
        if dirty { "+" } else { "" }
    );
    let file = json!({ "rules": meta["rules"], "commit": commit, "at": iso8601(started), "results": results });
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, serde_json::to_string_pretty(&file).unwrap() + "\n").unwrap();
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `2026-12-18T09:36:06Z`, from the days since 1970 (Howard Hinnant's
/// civil_from_days).
fn iso8601(t: SystemTime) -> String {
    let secs = t.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60
    )
}

/// How a call came out: `ok`, or the error kind and what narrows it.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Ok,
    Error(String, Option<Value>),
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ok => f.write_str("ok"),
            Self::Error(kind, None) => f.write_str(kind),
            Self::Error(kind, Some(Value::String(s))) => write!(f, "{kind} {s}"),
            Self::Error(kind, Some(v)) => write!(f, "{kind} {v}"),
        }
    }
}

/// Runs `case` (rules 2, 7 to 9), and says what went wrong.
async fn judge(case: &Value, meta: &Value, profile: Value) -> Vec<String> {
    let fake = Fake::start(case, meta, profile).await;
    let address = case
        .get("address")
        .and_then(Value::as_str)
        .unwrap_or("{host}:{port}")
        .replace("{host}", "127.0.0.1")
        .replace("{port}", &fake.port.to_string());
    let calls = case["calls"].as_array().unwrap();
    let mut failures = Vec::new();
    let mut client = None;
    let run = async {
        let mut outcome = Outcome::Ok;
        for (i, call) in calls.iter().enumerate() {
            outcome = perform(&mut client, &address, call).await;
            if i + 1 < calls.len() && outcome != Outcome::Ok {
                let op = str_of(call, "op");
                return Err(format!(
                    "call {i} ({op}) reported {outcome}, where every call but the last must be ok"
                ));
            }
        }
        Ok(outcome)
    };
    let outcome = match tokio::time::timeout(BOUND, run).await {
        Ok(Ok(outcome)) => Some(outcome),
        Ok(Err(why)) => {
            failures.push(why);
            None
        }
        Err(_) => {
            failures.push(format!("ran out the {}-second bound", BOUND.as_secs()));
            None
        }
    };
    failures.extend(fake.stop_judging().await);
    drop(client);
    fake.close();
    if let Some(outcome) = outcome {
        failures.extend(expect(&case["expect"], &outcome));
    }
    failures
}

/// Rule 9.
fn expect(want: &Value, outcome: &Outcome) -> Option<String> {
    match (str_of(want, "outcome"), outcome) {
        ("ok", Outcome::Ok) => None,
        ("ok", got) => Some(format!("reported {got}, where the case expects ok")),
        (_, Outcome::Ok) => Some(format!(
            "reported ok, where the case expects {}",
            want["error"]
        )),
        (_, Outcome::Error(kind, detail)) => {
            let wanted = want.get("error").and_then(Value::as_str)?;
            let narrow = want.get("reply").or_else(|| want.get("status"));
            if kind == wanted && (narrow.is_none() || narrow == detail.as_ref()) {
                return None;
            }
            let wanted = Outcome::Error(wanted.to_string(), narrow.cloned());
            Some(format!(
                "reported {outcome}, where the case expects {wanted}"
            ))
        }
    }
}

/// One call (README § Operations), on the client made by the first, wired
/// as `tuber put` and `tuber work` use it.
async fn perform(client: &mut Option<TuberClient>, address: &str, call: &Value) -> Outcome {
    if client.is_none() {
        match TuberClient::connect(address).await {
            Ok(c) => *client = Some(c),
            Err(e) => return classify(e),
        }
    }
    let client = client.as_mut().unwrap();
    let number = |key: &str| str_of(call, key).parse::<u32>().unwrap();
    let id = || str_of(call, "id").parse::<u64>().unwrap();
    let tube = str_of(call, "tube");
    let done = match str_of(call, "op") {
        "use" => client.use_tube(tube).await.map(|r| answered(r, "USING ")),
        "watch" => client.watch(tube).await.map(|r| answered(r, "WATCHING ")),
        "ignore" => client.ignore(tube).await.map(|r| answered(r, "WATCHING ")),
        "put" => client
            .put(
                number("pri"),
                number("delay"),
                number("ttr"),
                str_of(call, "body").as_bytes(),
                None,
                None,
                None,
                None,
            )
            .await
            .map(|r| answered(r, "INSERTED ")),
        "put_batch" => put_batch(client, call).await,
        "reserve_with_timeout" => match client.reserve_with_timeout(number("timeout")).await {
            Ok(ReserveResult::Reserved { .. }) => Ok(Outcome::Ok),
            Ok(ReserveResult::TimedOut) => Ok(refusal("TIMED_OUT")),
            Ok(ReserveResult::Error(line)) => Ok(refusal(&line)),
            Err(e) => Err(e),
        },
        "delete" => client.delete(id()).await.map(|r| answered(r, "DELETED")),
        "release" => client
            .release(id(), number("pri"), number("delay"))
            .await
            .map(|r| answered(r, "RELEASED")),
        "bury" => match call.get("reason").and_then(Value::as_str) {
            Some(reason) => client.bury_for(id(), number("pri"), reason).await,
            None => client.bury(id(), number("pri")).await,
        }
        .map(|r| answered(r, "BURIED")),
        "touch" => client.touch(id()).await.map(|r| answered(r, "TOUCHED")),
        op => panic!("no call for {op}"),
    };
    done.unwrap_or_else(classify)
}

/// A reply the client handed back: ok if it's `success`, which `tuber put`
/// and `tuber work` look for, and otherwise the refusal it is, which they
/// print and fail on. The client has made sure it's one or the other.
fn answered(reply: String, success: &str) -> Outcome {
    match reply.starts_with(success) {
        true => Outcome::Ok,
        false => refusal(&reply),
    }
}

fn refusal(reply: &str) -> Outcome {
    Outcome::Error(
        "reply".into(),
        Some(json!(reply.split(' ').next().unwrap())),
    )
}

/// `put_batch` as `tuber put` sends stdin's lines (`cmd_put::put_batch`):
/// `put-batch` where `stats` has `max-put-batch`, and a put each where it
/// hasn't. A batch refused whole goes as a put each, and the jobs after one
/// refused partway go again as a batch. Like `tuber put`, it carries on past
/// a refusal, and fails on the first.
async fn put_batch(client: &mut TuberClient, call: &Value) -> io::Result<Outcome> {
    let number = |key: &str| str_of(call, key).parse::<u32>().unwrap();
    let (pri, delay, ttr) = (number("pri"), number("delay"), number("ttr"));
    let bodies: Vec<&[u8]> = str_of(call, "bodies")
        .split(',')
        .map(str::as_bytes)
        .collect();
    let tags = PutTags::default();
    let mut outcome = Outcome::Ok;
    let mut note = |reply: &str| {
        if outcome == Outcome::Ok {
            outcome = answered(reply.to_string(), "INSERTED ");
        }
    };
    let mut rest = &bodies[..];
    if client.put_batch_limits().await?.is_some() {
        while !rest.is_empty() {
            match client.put_batch(pri, delay, ttr, rest, &tags).await? {
                PutBatchReply::Tried(replies) => {
                    replies.iter().for_each(|r| note(r));
                    rest = &rest[replies.len()..];
                }
                PutBatchReply::Refused(_) => break,
            }
        }
    }
    for body in rest {
        note(&client.put_tagged(pri, delay, ttr, body, &tags).await?);
    }
    Ok(outcome)
}

/// The error kind (README § A case), and the status where there is one.
fn classify(e: io::Error) -> Outcome {
    let kind = |k: &str| Outcome::Error(k.to_string(), None);
    if MalformedReply::is(&e) {
        return kind("malformed");
    }
    if AnsweredInHttp::is(&e) || NotHttp::is(&e) {
        return kind("wrong-port");
    }
    if let Some(refused) = NotUpgraded::of(&e) {
        return Outcome::Error("not-upgraded".into(), Some(json!(refused.code)));
    }
    match e.kind() {
        io::ErrorKind::UnexpectedEof
        | io::ErrorKind::ConnectionReset
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::BrokenPipe => kind("connection-lost"),
        // A tube name, or a tag, that would break the line: nothing sent.
        io::ErrorKind::InvalidInput => kind("refused-locally"),
        other => Outcome::Error(format!("{other:?}: {e}"), None),
    }
}

/// What the fake server plays: a case's exchanges, and its profile.
struct Script {
    exchanges: Vec<Value>,
    /// Which connection each exchange is on: the next one after a close.
    conn_of: Vec<usize>,
    probes: Vec<String>,
    bodies: Value,
    profile: Value,
}

#[derive(Default)]
struct State {
    next: usize,
    /// The ID of each session, by the name the case gives it.
    session_ids: BTreeMap<String, String>,
    failures: Vec<String>,
    judging: bool,
    tasks: Vec<JoinHandle<()>>,
}

/// The fake server: a real socket on localhost that plays a case's exchanges
/// (rules 1 and 3 to 6).
struct Fake {
    port: u16,
    script: Arc<Script>,
    state: Arc<Mutex<State>>,
    acceptor: JoinHandle<()>,
}

impl Fake {
    async fn start(case: &Value, meta: &Value, profile: Value) -> Self {
        let exchanges = case["exchanges"].as_array().unwrap().clone();
        let mut on = 0;
        let conn_of = exchanges
            .iter()
            .map(|e| {
                let this = on;
                on += usize::from(e.get("close").and_then(Value::as_bool).unwrap_or(false));
                this
            })
            .collect();
        let named: Vec<&str> = exchanges
            .iter()
            .filter_map(|e| e.get("send")?.as_str()?.split([' ', '\r']).next())
            .collect();
        let probes = meta["probes"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .filter(|p| !named.contains(p))
            .map(String::from)
            .collect();
        let script = Arc::new(Script {
            exchanges,
            conn_of,
            probes,
            bodies: meta["bodies"].clone(),
            profile,
        });
        let state = Arc::new(Mutex::new(State {
            judging: true,
            ..State::default()
        }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = tokio::spawn({
            let (script, state) = (script.clone(), state.clone());
            async move {
                for conn in 0.. {
                    let Ok((stream, _)) = listener.accept().await else {
                        return;
                    };
                    let task = tokio::spawn(serve(stream, conn, script.clone(), state.clone()));
                    state.lock().unwrap().tasks.push(task);
                }
            }
        });
        Self {
            port,
            script,
            state,
            acceptor,
        }
    }

    /// Rule 7: what the client sends once the last call has returned isn't
    /// judged. A command it sent before then may not have been read yet, so
    /// this waits for the exchanges to be used, briefly.
    async fn stop_judging(&self) -> Vec<String> {
        let total = self.script.exchanges.len();
        for _ in 0..100 {
            if self.state.lock().unwrap().next == total {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut state = self.state.lock().unwrap();
        state.judging = false;
        let mut failures = std::mem::take(&mut state.failures);
        for (i, e) in self.script.exchanges.iter().enumerate().skip(state.next) {
            let what = e
                .get("send")
                .or_else(|| e.get("upgrade"))
                .cloned()
                .unwrap_or_default();
            failures.push(format!("exchange {i} was never used: {what}"));
        }
        failures
    }

    fn close(self) {
        self.acceptor.abort();
        for task in self.state.lock().unwrap().tasks.drain(..) {
            task.abort();
        }
    }
}

fn fail(state: &Mutex<State>, why: String) {
    let mut state = state.lock().unwrap();
    if state.judging {
        state.failures.push(why);
    }
}

/// The next exchange, if it is on connection `conn`.
fn exchange_for(script: &Script, state: &Mutex<State>, conn: usize) -> Option<Value> {
    let next = state.lock().unwrap().next;
    (next < script.exchanges.len() && script.conn_of[next] == conn)
        .then(|| script.exchanges[next].clone())
}

async fn serve(stream: TcpStream, conn: usize, script: Arc<Script>, state: Arc<Mutex<State>>) {
    let (read, mut write) = stream.into_split();
    let mut read = BufReader::new(read);
    let mut used = "default".to_string();
    // Rule 5: a command that doesn't match fails the case, and the
    // connection is closed without an answer, by returning.
    let refuse = |why: String| fail(&state, format!("connection {conn}: {why}"));
    loop {
        let ex = exchange_for(&script, &state, conn);
        let next = state.lock().unwrap().next;
        if let Some(ex) = ex.as_ref().filter(|e| e.get("upgrade").is_some()) {
            if let Err(why) = read_upgrade(&mut read, ex).await {
                return refuse(why);
            }
        } else {
            let mut line = Vec::new();
            match (&mut read).take(65_536).read_until(b'\n', &mut line).await {
                Ok(0) | Err(_) => {
                    if ex.is_some() {
                        fail(
                            &state,
                            format!("connection {conn} was closed with exchange {next} left on it"),
                        );
                    }
                    return;
                }
                Ok(_) => {}
            }
            if !line.ends_with(b"\r\n") {
                return refuse(format!(
                    "a line without its CRLF: {:?}",
                    String::from_utf8_lossy(&line)
                ));
            }
            line.truncate(line.len() - 2);
            let line = String::from_utf8_lossy(&line).into_owned();
            let verb = line.split(' ').next().unwrap_or("").to_string();
            let Ok(body) = read_body(&mut read, &script.bodies, &verb, &line).await else {
                return refuse(format!("{line:?} has no body of the length it says"));
            };
            if script.probes.contains(&verb) {
                let reply = script.profile["replies"][verb.as_str()].as_str().unwrap();
                if write.write_all(reply.as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
            let Some(ex) = ex.as_ref() else {
                return refuse(format!(
                    "{line:?} was sent where no exchange is left for it"
                ));
            };
            let want = str_of(ex, "send");
            let (want_line, want_rest) = want.split_once("\r\n").unwrap_or((want, ""));
            let want_verb = want_line.split(' ').next().unwrap_or("");
            let put_tube = script.profile["put_tube"].as_bool().unwrap_or(false);
            let got = canonical(&verb, &line, &body, &used, put_tube);
            let wanted = name_session(&state, want_line, &line)
                .and_then(|w| canonical(want_verb, w, want_rest.as_bytes(), &used, put_tube));
            if got.is_none() || got != wanted {
                let sent = format!("{line}\r\n{}", String::from_utf8_lossy(&body));
                return refuse(format!(
                    "sent {sent:?}, where exchange {next} sends {want:?}"
                ));
            }
            if verb == "use" {
                used = line
                    .split_once(' ')
                    .map_or("", |(_, tube)| tube)
                    .to_string();
            }
        }
        let ex = ex.unwrap();
        state.lock().unwrap().next += 1;
        if let Some(reply) = ex.get("reply").and_then(Value::as_str)
            && write.write_all(reply.as_bytes()).await.is_err()
        {
            return;
        }
        if ex.get("close").and_then(Value::as_bool).unwrap_or(false) {
            return;
        }
    }
}

/// The head of an upgrade request, matched against `ex`.
async fn read_upgrade(read: &mut (impl AsyncBufRead + Unpin), ex: &Value) -> Result<(), String> {
    async fn line(read: &mut (impl AsyncBufRead + Unpin)) -> Option<String> {
        let mut line = Vec::new();
        read.take(8192)
            .read_until(b'\n', &mut line)
            .await
            .ok()
            .filter(|n| *n > 0)?;
        let line = String::from_utf8_lossy(&line).into_owned();
        Some(line.strip_suffix("\r\n").unwrap_or(&line).to_string())
    }
    let request = line(read).await.ok_or("closed before its request")?;
    let want = str_of(ex, "upgrade");
    if request != want {
        return Err(format!("asked {request:?}, where the upgrade is {want:?}"));
    }
    let mut headers = BTreeMap::new();
    loop {
        let header = line(read)
            .await
            .ok_or("closed in the middle of its request")?;
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').unwrap_or((&header, ""));
        headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
    }
    for (name, value) in ex
        .get("headers")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let got = headers.get(&name.to_ascii_lowercase());
        if got.map(String::as_str) != value.as_str() {
            return Err(format!(
                "sent {name}: {got:?}, where the upgrade has {value}"
            ));
        }
    }
    Ok(())
}

/// A command's body, as `suite.json`'s `bodies` says: empty when it has none,
/// `Err` when it isn't there.
async fn read_body(
    read: &mut (impl AsyncBufRead + Unpin),
    bodies: &Value,
    verb: &str,
    line: &str,
) -> Result<Vec<u8>, ()> {
    let Some(spec) = bodies.get(verb) else {
        return Ok(Vec::new());
    };
    let at = spec["bytes"].as_u64().unwrap() as usize;
    let n: usize = line
        .split(' ')
        .nth(at)
        .and_then(|n| n.parse().ok())
        .ok_or(())?;
    let crlf = spec["crlf"].as_bool().unwrap_or(false);
    let mut body = vec![0; n + if crlf { 2 } else { 0 }];
    read.read_exact(&mut body).await.map_err(drop)?;
    if crlf && !body.ends_with(b"\r\n") {
        return Err(());
    }
    Ok(body)
}

/// `want`, a case's line, with any session it names in braces as the ID that
/// `line` sends. `None` when that can't be the one, which is the ID the name
/// had before, or for a new name one that no other has.
fn name_session<'a>(state: &Mutex<State>, want: &'a str, line: &'a str) -> Option<&'a str> {
    let name = want
        .strip_prefix("session {")
        .and_then(|w| w.strip_suffix('}'));
    let Some(name) = name else {
        return Some(want);
    };
    let id = line.strip_prefix("session ")?;
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"-+/;.$_()".contains(&b);
    if !(1..=36).contains(&id.len()) || !id.bytes().all(allowed) {
        return None;
    }
    let ids = &mut state.lock().unwrap().session_ids;
    if !ids.contains_key(name) && !ids.values().any(|other| other == id) {
        ids.insert(name.to_string(), id.to_string());
    }
    (ids.get(name)? == id).then_some(line)
}

/// The README's Matching: `None` when it can't be read.
fn canonical(verb: &str, line: &str, rest: &[u8], used: &str, put_tube: bool) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    match verb {
        "put" => {
            let words: Vec<&str> = line.split(' ').collect();
            let (head, tags) = words.split_at(words.len().min(5));
            let tube = format!("tube:{used}");
            let mut tags: Vec<&str> = tags
                .iter()
                .copied()
                .filter(|t| !put_tube || *t != tube)
                .collect();
            tags.sort_unstable();
            out.extend(
                head.iter()
                    .chain(&tags)
                    .copied()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .as_bytes(),
            );
            out.extend(b"\r\n");
            out.extend(rest);
        }
        "put-batch" => {
            let count: usize = line.split(' ').nth(1)?.parse().ok()?;
            out.extend(format!("put-batch {count}\r\n").as_bytes());
            for (job, body) in frame(rest, count)? {
                out.extend(&canonical("put", &format!("put {job}"), body, used, put_tube)?[4..]);
            }
        }
        _ => {
            out.extend(line.as_bytes());
            out.extend(b"\r\n");
            out.extend(rest);
        }
    }
    Some(out)
}

/// A put-batch's frame as its jobs, each its line and its body with the
/// body's CRLF: `None` when it isn't `count` of them exactly.
fn frame(data: &[u8], count: usize) -> Option<Vec<(String, &[u8])>> {
    let mut jobs = Vec::with_capacity(count);
    let mut at = 0;
    for _ in 0..count {
        let eol = at + data.get(at..)?.windows(2).position(|w| w == b"\r\n")?;
        let job = String::from_utf8_lossy(&data[at..eol]).into_owned();
        at = eol + 2;
        let n: usize = job.split(' ').nth(3)?.parse().ok()?;
        let body = data.get(at..at + n + 2).filter(|b| b.ends_with(b"\r\n"))?;
        at += n + 2;
        jobs.push((job, body));
    }
    (at == data.len()).then_some(jobs)
}
