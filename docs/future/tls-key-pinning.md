# TLS with pinned keys

> **Status: deferred.** Tailscale covers this today. Build it when tuber has
> to face an untrusted network with no proxy in front. The mirror's link no
> longer needs it: it opens with an HTTP upgrade, as clients will, so a proxy
> gives it TLS (`ee/docs/replication.md`).

TLS 1.3 over TCP with rustls, in the SSH model: clients pin the server's key,
as `known_hosts` does, and the server lists the clients it allows, as
`authorized_keys` does. It gives encryption and authorization, not
reachability: the server still needs an address clients can reach.

`docs/auth.md` is the plan for clients, people and workers alike: forward
auth through a proxy that holds a real certificate. This one is for a link
with no proxy in front. Both put identity on `ConnState.user` and
`ConnState.groups`, which `auth.md` plans and nothing has added yet.

## Keys

An identity is an Ed25519 public key, and its id is the 32 bytes in hex.
Other key types are refused. There are three kinds:

| Key | Held by | Checked by |
|---|---|---|
| **Service** | the primary only | clients and standbys, which pin its id |
| **Standby** | each server, its own | the primary, against `peers.txt` |
| **Client** | each client, its own | the server, against `clients.txt` |

- **A standby holds no service key.** It serves no clients until promoted,
  so the deploy that swaps `--follow` for `--promote` also mounts the
  service key. A lost standby then costs one line in `peers.txt`.
- **A certificate only carries the key.** Every TLS stack can send a
  self-signed certificate, and once the key is pinned nothing else in it
  counts. tuber makes its certificate in memory from the key at startup, so
  the key is the only file.
- **`tuber keygen <name>`** writes `<name>.key`, plus a self-signed
  `<name>.pem` for stunnel and the like, and prints the id. openssl does the
  same:

  ```
  openssl req -x509 -newkey ed25519 -days 36500 -nodes \
              -subj /CN=worker-1 -keyout worker.key -out worker.pem
  openssl pkey -in worker.key -pubout -outform DER | tail -c 32 | xxd -p -c 64
  ```

- **Keys live outside the data directory**, on a secret mount, so copies and
  backups of the data don't carry them.

## Running it

The primary:

```
tuber server -b /data -l unix:/run/tuber/tuber.sock \
             --tls-listen 0.0.0.0:11443 --tls-key /run/secrets/service.key \
             --tls-clients clients.txt \
             --replication-listen 0.0.0.0:11310 --replication-peers peers.txt
```

A standby:

```
tuber server -b /data --follow tls://primary:11310 \
             --tls-key /run/secrets/standby-b.key --server-id 5b02...9d
```

A client:

```
tuber stats --addr tls://tuber.example.com:11443 \
            --tls-key worker.key --server-id 5b02...9d
```

Clients also read `TUBER_TLS_KEY` and `TUBER_SERVER_ID`, and `TUBER_URL`
takes a `tls://` address. A bare `host:port` stays plain TCP, and
`unix:<path>` a Unix socket. `--server-id` takes a comma-separated list, for
rotation.

`clients.txt` holds an id, a name and optional groups. `peers.txt` holds
every server's standby id, and is the same file on each server, so whichever
one is primary accepts the others.

```
# clients.txt
3a7f...c1   worker-1
9e04...b2   dkam-laptop   admin

# peers.txt
c41d...07   tuber-a
77e2...3f   tuber-b
```

- **The name and groups go onto the connection.** A line without groups gets
  the producer and worker commands, and nothing a group gates, as `auth.md`
  requires.
- **Each listener has its own list.** No client key, not even an admin's,
  can open the replication stream, and a standby key can't open the queue.
- **The plain listener stays private.** A Unix socket is private by
  construction. A plain TCP listener must stay on loopback or a trusted
  network. Only the TLS listener faces out.
- **Handshakes come from anyone.** Each runs in its connection's own task,
  not in the accept loop, with a timeout and a limit on how many run at
  once. Failures are logged at debug level, since scanners never stop.
- **`/status` and `/metrics` stay plain HTTP**, on a trusted network. Off
  one, the later `replaced` check (`ee/docs/replication.md`) asks for the
  generation over the replication link, since a forged `/status` reply
  could stop a primary.

## Losing a key

If a key is lost but not leaked (a dead disk, say), redeploy it from the
secrets. Nothing changes. A leaked key:

- **Client:** delete its line in `clients.txt`. The server re-reads the file
  when it changes and closes that client's open connections. Its reserved
  jobs go back, as after any disconnect.
- **Standby:** delete its line in `peers.txt`. Nothing else changes.
- **Service:** rotate it. Clients and standbys trust a list of ids:
  - **Planned:** add the new id everywhere, restart the primary on the new
    key, then remove the old id.
  - **Leaked:** move the primary to a new key and replace the old id
    everywhere at once. A client not yet updated refuses the primary until
    its deploy lands, which is right: it can't tell the primary from the
    thief.

## Verifiers

The server implements `rustls::server::danger::ClientCertVerifier`:

- `verify_client_cert`: take the key from the certificate with
  rustls-webpki, which rustls already depends on (`EndEntityCert::try_from`,
  then `subject_public_key_info()`). Refuse anything but Ed25519, and look
  the key up in the list. Ignore `intermediates`.
- `verify_tls13_signature`: delegate to
  `rustls::crypto::verify_tls13_signature`. This proves the peer holds the
  private key; without it the pin is worthless.
- `client_auth_mandatory`: true. `root_hint_subjects`: empty.

The client's `ServerCertVerifier` accepts only a key in its service-id list.
TLS 1.3 only.

- **The lookup after the handshake is the one that counts.** The verifier
  can't pass anything to the connection, so the connection takes the key
  from `peer_certificates()` and looks it up again. That lookup gives the
  name and groups.
- **Resumption is off.** By default rustls 0.23 keeps 256 sessions for 24
  hours, and a resumed session reuses the stored certificate without calling
  the verifier (`src/server/tls13.rs`), so a removed client could get back in
  for a day. Set `session_storage` to `NoServerSessionStorage` and
  `send_tls13_tickets` to 0 on the server, and use `Resumption::disabled()`
  on clients. Connections are long-lived, so this costs nothing.

## Building it

- **Crates:** tokio-rustls 0.26 and rustls 0.23 with ring add 9 to the 50
  tuber has. ring needs a C toolchain, which jemalloc already does, so it
  doesn't need a Cargo feature.
- **Certificates:** rustls doesn't write them. A fixed DER template signed
  with ring is a few dozen lines, against rcgen's extra crates.
- **Listener:** TLS is a third variant of `net::Listener` and `net::Conn`,
  and `tls://` a third kind of address in `TuberClient::connect`. The Unix
  socket work already made both ends generic over the stream.
- **`ee/` boundary:** replication reaches tuber only through `pub` items, so
  the acceptor, connector and verifiers are `pub` in the MIT code.

## Clients

- **tuber-cli and tuber-rs** use rustls.
- **tuber-ruby** uses Ruby's OpenSSL. Put the key, and a certificate made
  from it, on the `SSLContext`. Set `verify_mode = VERIFY_NONE` and
  `verify_hostname = false`. Then, after `connect` and before sending
  anything, check `peer_cert.public_key.raw_public_key` against the service
  ids. OpenSSL still checks the handshake signature; it skips only the
  certificate chain, which a self-signed certificate fails.
- **Other beanstalkd clients** (beaneater, greenstalk, go-beanstalk) need a
  sidecar: stunnel in client mode, or `auth.md`'s `tuber proxy` with a
  `tls://` upstream. A sidecar needs one upstream connection per local
  connection, never multiplexed, because reserved jobs belong to a
  connection.

## Trying it first

stunnel on both ends gives the same model, allow or deny only, before tuber
has any of this code. It pins whole certificates, not keys. This is an
untested sketch.

```ini
; server: tuber stays on 127.0.0.1:11300
[tuber]
accept     = 0.0.0.0:11443
connect    = 127.0.0.1:11300
cert       = service.pem
key        = service.key
verifyPeer = yes
CAfile     = clients.pem   ; the allowed clients' certificates, concatenated

; client: beaneater connects to 127.0.0.1:11300 as before
client     = yes
[tuber]
accept     = 127.0.0.1:11300
connect    = tuber.example.com:11443
cert       = worker.pem
key        = worker.key
verifyPeer = yes
CAfile     = service.pem
```

## Enrolment

By hand: `tuber keygen` on the client prints its id line for `clients.txt`,
and the service id goes into the client's configuration. Both live in the
deploy, and the server only reads `clients.txt`.

**Later, if adding clients by hand gets slow: enrolment by ticket**, as
`kubeadm join` does it. A one-use token, plus the client pinning the service
id from its first connection. Three things hold it back:

- The token has to reach the running server through a file, written on the
  server's machine. A command on the plain listener would let anything on
  the trusted network enrol itself onto the public one.
- The server would write the ids it enrols into a second file of its own,
  because a deploy rewrites `clients.txt`.
- It's the only way an unknown key gets past the handshake.

## Open questions

- **Id encoding:** hex, which `xxd` prints, or base32 with a prefix for the
  role, as NATS's nkeys do (`N…` for a server, `U…` for a user).
- **Metrics:** count handshake failures by reason, and connections by name.
- **TLS on the HTTP port:** it would use the service key, with monitors
  pinning it. curl's `--pinnedpubkey` takes a SHA-256 of the key's DER, so
  `keygen` would print that too.
- **Raw public keys (RFC 7250)** instead of certificates. rustls supports
  them, but Ruby's openssl gem doesn't (4.0.2, checked 2026-12-09). One
  listener could take both: tokio-rustls's `LazyConfigAcceptor` shows what
  the client offered before a config is chosen, and the ids don't change.

## Prior art

- **Pinned keys:** SSH, WireGuard, and Syncthing (a self-signed certificate,
  with a hash of it as the device id).
- **A CA built in:** Docker Swarm (a root CA created at init, join tokens
  carrying its hash, certificates renewed every 90 days), Elasticsearch 8,
  kubeadm, Consul. Swarm keeps its root key on every manager, so one
  compromised manager compromises the cluster.
- **An offline CA:** CockroachDB's `cockroach cert`, which rotates the CA by
  trusting the old and new ones together, and SSH certificates.
- **Short-lived certificates from an issuer off the data hosts:**
  SPIFFE/SPIRE, step-ca. This is the only way to revoke a server without
  touching clients, and it's infrastructure, not a feature.
- **Phased rotation:** Teleport rotates its CA in phases: clients first, then
  servers, then the old CA is dropped.

**Why tuber doesn't issue certificates.** A promoted standby would have to
issue, so every server would hold the CA key. Losing a replica would then
lose a key that creates admin clients as well as servers. Revoking a server
without touching clients would need short-lived certificates, and their
renewal, the failure every built-in CA has had (kubeadm's one-year expiry).
Whatever key clients pin, losing it touches every client. This design keeps
that key on one machine.

## Alternatives considered

Crates added to tuber's 50, measured with `cargo tree -e normal`:

| Option | Crates | Why not |
|---|---|---|
| Iroh (QUIC, keys as addresses) | +215 | Its size. It isn't hostname TLS, needs a relay you run, and has no Ruby or Go bindings. |
| QUIC (quinn) | +23 | It runs over UDP, which more firewalls block, and nothing standard can sit in front of it. Multiplexing and migration don't help queue workers. |
| A shared password | +9 | Clients have to pin the server anyway, it needs an `auth` command and an unauthenticated state, and gives no identity per client. |
| **TLS over TCP, pinned keys** | **+9** | Chosen. |

## History

- **2026-10-11:** written and deferred, because Tailscale covers it.
- **2026-12-09:** the identity became the public key, with a certificate only
  carrying it. tuber's own clients need no sidecar. Replication became the
  likeliest reason to build it. Enrolment added.
- **2026-12-13:** checked against the failover design. Only the primary
  holds the service key, standbys have their own keys, and lists of ids
  make rotation possible. Resumption is off, the certificate is made from
  the key, enrolment is by hand first, and prior art was added. Rewritten
  shorter. Later that day the mirror's link became an HTTP upgrade, so a
  proxy gives it TLS and `docs/auth.md` its authentication, which took away
  this plan's likeliest use. The standby keys stay as written, for a link
  with no proxy in front.
