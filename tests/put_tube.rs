//! `tube:<name>` on a put, or on a job line of a `put-batch`: the tube for
//! that job, whatever the connection uses.

mod common;

use common::{TestConn, TestServer, field};

/// Put `body` with `tags`; the reply.
async fn put(c: &mut TestConn, body: &str, tags: &str) -> String {
    let len = body.len();
    c.send(&format!("put 0 0 60 {len} {tags}\r\n{body}\r\n"))
        .await;
    c.readline().await
}

/// `put-batch` of one-byte jobs, one for each of `tags`; the replies.
async fn put_batch(c: &mut TestConn, tags: &[&str]) -> Vec<String> {
    let frame: String = tags
        .iter()
        .map(|t| format!("0 0 60 1 {t}\r\nx\r\n"))
        .collect();
    let (count, bytes) = (tags.len(), frame.len());
    c.send(&format!("put-batch {count} {bytes}\r\n{frame}"))
        .await;
    let head = c.readline().await;
    let n: usize = head
        .strip_prefix("INSERTED_BATCH ")
        .unwrap_or_else(|| panic!("expected INSERTED_BATCH, got {head:?}"))
        .parse()
        .unwrap();
    let mut replies = Vec::new();
    for _ in 0..n {
        replies.push(c.readline().await);
    }
    replies
}

async fn tube_of(c: &mut TestConn, id: u64) -> String {
    let stats = c.stats(&format!("stats-job {id}")).await;
    field(&stats, "tube").trim_matches('"').to_string()
}

#[tokio::test]
async fn a_put_goes_into_the_tube_it_names_and_leaves_the_used_one() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("use work", "USING work").await;
    // A tube nobody has used or watched before.
    assert_eq!(put(&mut c, "a", "tube:emails").await, "INSERTED 1");
    c.ck("list-tube-used", "USING work").await;
    assert_eq!(c.put(0, "").await, 2);
    assert_eq!(put(&mut c, "a", "con:k tube:emails").await, "INSERTED 3");
    let mut tubes = Vec::new();
    for id in 1..=3 {
        tubes.push(tube_of(&mut c, id).await);
    }
    assert_eq!(tubes, ["emails", "work", "emails"]);
}

#[tokio::test]
async fn a_batch_can_go_into_several_tubes() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    c.ck("use work", "USING work").await;
    let replies = put_batch(&mut c, &["tube:a", "grp:g", "tube:b", "tube:a"]).await;
    assert_eq!(
        replies,
        ["INSERTED 1", "INSERTED 2", "INSERTED 3", "INSERTED 4"]
    );
    let mut tubes = Vec::new();
    for id in 1..=4 {
        tubes.push(tube_of(&mut c, id).await);
    }
    assert_eq!(tubes, ["a", "work", "b", "a"]);
    c.ck("list-tube-used", "USING work").await;
}

#[tokio::test]
async fn an_idp_key_dedups_in_the_tube_the_put_names() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    assert_eq!(put(&mut c, "a", "tube:emails idp:k").await, "INSERTED 1");
    // Not the used tube's key, and not another's.
    assert_eq!(put(&mut c, "a", "idp:k").await, "INSERTED 2");
    let replies = put_batch(&mut c, &["tube:emails idp:k", "tube:work idp:k", "idp:k"]).await;
    assert_eq!(
        replies,
        ["INSERTED 1 READY", "INSERTED 3", "INSERTED 2 READY"]
    );
}

#[tokio::test]
async fn a_worker_waiting_on_the_tube_gets_the_job() {
    let srv = TestServer::start().await;
    let (mut c, mut w) = (srv.connect().await, srv.connect().await);
    w.ck("watch emails", "WATCHING 2").await;
    w.ck("ignore default", "WATCHING 1").await;
    w.send("reserve-with-timeout 5\r\n").await;
    while field(&c.stats("stats").await, "current-waiting") != "1" {}
    assert_eq!(put(&mut c, "a", "").await, "INSERTED 1");
    assert_eq!(put(&mut c, "a", "tube:emails").await, "INSERTED 2");
    assert_eq!(w.read_reserved().await.0, 2);
}

#[tokio::test]
async fn a_bad_tube_is_refused_and_the_body_is_not_read_as_commands() {
    let srv = TestServer::start().await;
    let mut c = srv.connect().await;
    for tags in ["tube:", "tube:-a", "tube:a:b", "tube:a tube:a"] {
        let reply = put(&mut c, "use from-the-body", tags).await;
        assert_eq!(reply, "BAD_FORMAT", "{tags}");
        c.ck("list-tube-used", "USING default").await;
    }
    // A batch with one is refused whole.
    let frame = "0 0 60 1 tube:a\r\nx\r\n0 0 60 1 tube:-b\r\nx\r\n";
    c.send(&format!("put-batch 2 {}\r\n{frame}", frame.len()))
        .await;
    assert_eq!(c.readline().await, "BAD_FORMAT");
    c.ck("list-tube-used", "USING default").await;
    assert_eq!(field(&c.stats("stats").await, "total-jobs"), "0");
    assert_eq!(c.stats("list-tubes").await, "---\n- default\n");
}
