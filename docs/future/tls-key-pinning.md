# TLS with pinned keys — reaching tuber without a VPN

> **Status: deferred (YAGNI), 2026-10-11.** Tailscale already covers this:
> tuber listens on a trusted network and the VPN supplies both encryption and
> reachability. Captured so the evaluation of Iroh, QUIC and shared passwords
> isn't redone if tuber ever has to face an untrusted network directly.
>
> **Revisited 2026-12-09: still deferred, with three changes.** The identity
> is now the public key itself, as an Iroh endpoint id is, and a certificate
> only carries it (Keys, below). tuber's own clients, including the Ruby gem,
> need no sidecar (Existing clients). And replication is the likeliest reason
> to build this (Replication). Added the same day: how a client gets onto the
> allowlist (Enrolling a client), and that one listener can take raw keys and
> certificates both.

## Context

Today tuber speaks plain TCP and trusts whoever can reach the port. That is
fine behind Tailscale. Without a VPN, three things are needed:

1. **Encryption** on the wire.
2. **Authorization**: only known clients get in.
3. **Reachability** across NAT, which Tailscale also does today.

Pinned-key TLS solves 1 and 2. It does nothing for 3: the server needs a
reachable address and port, as any public service does.

The keys don't encrypt the traffic themselves. Each side's long-term key signs
its part of the TLS 1.3 handshake, which proves who it is. The traffic is
encrypted with keys agreed afresh for each connection, so a key stolen later
can't decrypt traffic recorded earlier. Iroh works the same way, since QUIC
uses TLS 1.3.

### Replication

The `ee/` replication link (`ee/docs/replication.md`) is machine to machine
too. Once a primary and its replica don't share a trusted network, the stream
needs encryption, and each end has to know the other: the primary's allowlist
holds the replica's id, and the replica pins the primary's. That's the
likeliest reason to build this.

### Relationship to `docs/auth.md`

`auth.md` is forward-auth: Caddy terminates TLS, clinch validates a bearer
token, and identity arrives as `Remote-User`/`Remote-Groups` headers. That is
the right shape for **humans** — groups, central revocation, device flow.

This note is the shape for **machines**: no proxy, no identity provider, and
nothing running beyond tuber and its clients. It reverses `auth.md`'s "tuber
does no cryptography", but rustls does the cryptography, and it costs 9 crates
rather than the ~100 that in-server OIDC would have cost. The two can coexist,
and both put identity in the same place (`ConnState.user`).

## Options considered

Crate counts are unique crates in the normal dependency tree (`cargo tree -e
normal`). They were measured in a scratch crate holding tuber's own
dependencies (baseline **50**), with each candidate added in turn.

| Option | Version | Crates added | Verdict |
|---|---|---|---|
| Iroh (QUIC peer-to-peer, keys as addresses) | iroh 1.3.0 | **+215** | no |
| QUIC (`quinn`, minimal features, ring) | quinn 0.11.12 | +23 (+31 default) | no |
| Shared password over TLS or QUIC | — | +9 or +23, plus a protocol change | no |
| **TLS over TCP, mutually pinned keys** | tokio-rustls 0.26.6, rustls 0.23.45 | **+9** | if ever needed |

### Why not Iroh

- **Size:** +215 crates, against the ~100 that ruled out both Sentry and
  in-server OIDC. The added crates include `reqwest`, `portmapper` and
  `netwatch`.
- **Not hostname TLS:** endpoints are raw Ed25519 keys inside QUIC, so a
  standard TLS client cannot talk to it.
- **Still needs a relay:** relays and discovery default to n0's public
  servers. Production means self-hosting `iroh-relay`, which descends from
  Tailscale's DERP. "No VPN" becomes "run a relay".
- **Client reach:** official bindings exist for Python, Node, Swift and
  Kotlin. There are none for Ruby or Go, so beaneater, greenstalk and
  go-beanstalk would need a sidecar regardless.
- **Zero-code trial if it ever matters:** `dumbpipe` in front of an
  unmodified tuber (`listen-tcp` on the server, `connect-tcp` on the client).
  Note that dumbpipe admits anyone holding the ticket.

### Why not QUIC

QUIC's encryption is TLS 1.3, which runs equally well over TCP. What QUIC adds
on top doesn't help tuber:

- **Stream multiplexing:** tuber sessions are already cheap TCP connections.
- **Connection migration and 0-RTT:** these matter for phones changing
  networks, not for queue workers.

What it costs:

- **UDP:** more firewalls block it.
- **Nothing can sit in front of it:** Caddy's `reverse_proxy`, stunnel,
  HAProxy and socat all front TLS over TCP. Over TCP, existing beanstalkd
  clients can be wrapped by off-the-shelf tools.

### Why not a shared password

It looks simpler but isn't.

- **The server still has to prove itself.** A password is only safe if the
  client knows who it is talking to. A self-signed server with verification
  skipped lets anything in the middle collect the password. So clients must
  pin the server's key anyway, which is half of key auth already done.
- **It changes the protocol.** It needs an `auth` command, plus a
  not-yet-authenticated state that every command in `protocol.rs` checks.
  Keys are checked in the TLS handshake, so a client without an allowed key
  never reaches `protocol.rs`.
- **No identity.** You can't revoke one worker or tell who did what, and
  changing the password touches every client.
- **No easier for existing clients.** beaneater et al. speak neither TLS nor
  `auth`, so they need a sidecar either way. A sidecar holding a key file is
  no harder than one holding a password.

## The design

This is the SSH model. Clients pin the server's key the way `known_hosts`
does, and the server lists allowed clients the way `authorized_keys` does.

### Server

```
tuber server -l 127.0.0.1 -p 11300 \
             --tls-listen 0.0.0.0:11443 \
             --tls-cert server.pem --tls-key server.key \
             --tls-clients clients.txt
```

`clients.txt` holds one line per allowed client: its id, then a name.

```
# id (Ed25519 public key, hex)                                            name
3a7f...c1                                                                 worker-splat-1
9e04...b2                                                                 dkam-laptop
```

- **Ids come from `tuber keygen`**, or from the openssl command under Keys.
- **Name goes onto the connection.** After the handshake, the matched name
  goes onto `ConnState.user` (`src/conn.rs:27`), the same seam `auth.md`
  plans. Permission levels then work identically for both paths.
- **Plain listener stays private.** The plain `-l/-p` listener must stay on
  loopback or a trusted network, the same invariant as `auth.md`'s upgrade
  listener. The TLS listener is the only one facing out.

### Client

```
tuber stats --addr tls://tuber.example.com:11443 \
            --tls-cert worker.pem --tls-key worker.key \
            --server-id 5b02...9d
```

Also read `TUBER_TLS_CERT`, `TUBER_TLS_KEY` and `TUBER_SERVER_ID`,
matching how `TUBER_URL` is read today. A bare `host:port` keeps its current
plain-TCP meaning.

### Keys: the identity is the public key

A raw public key (RFC 7250) and a self-signed certificate pinned by its key
have the same security model. Identity is the key, and nothing vouches for it
but the pin. A certificate's name, dates and self-signature mean nothing once
you pin it. So:

- **The id is the public key.** Keys are Ed25519, and a peer's id is its
  32-byte public key in hex, as an Iroh endpoint id is its key. Other key
  types are refused.
- **A certificate only carries the key.** On the wire both sides send a
  self-signed certificate holding it, because every TLS stack can send one:
  rustls, Ruby's OpenSSL, stunnel, Go. Re-issuing a certificate for the same
  key keeps the id.
- **`tuber keygen <name>`** writes `<name>.key` and a 100-year self-signed
  `<name>.pem` holding it, and prints the id. Nobody manages the certificate.

openssl makes an equivalent pair:

```
openssl req -x509 -newkey ed25519 -days 36500 -nodes \
            -subj /CN=worker-splat-1 -keyout worker.key -out worker.pem
```

and gives the id, since an Ed25519 public key's DER is a fixed 12-byte prefix
and then the key:

```
openssl pkey -in worker.key -pubout -outform DER | tail -c 32 | xxd -p -c 64
```

**Why not raw keys on the wire, for now.** They add no security: pinned, a
certificate only wraps the key. What they save is small: parsing a
certificate from a peer not yet authenticated, some handshake bytes, and a
certificate nobody reads. Certificates work with everything that speaks TLS
today. rustls 0.23.45 supports RFC 7250 on both sides
(`AlwaysResolvesServerRawPublicKeys`, `AlwaysResolvesClientRawPublicKeys`),
and OpenSSL has since 3.2. But Ruby's openssl gem doesn't expose them: 4.0.2,
on OpenSSL 4.1.1, has no raw-key method on `SSLContext` or `SSLSocket`
(checked 2026-12-09). tuber-gem is the main client, so it would need a sidecar
or a patched gem. Neither stunnel nor Caddy speaks them either.

**Both on one listener, later.** One rustls `ServerConfig` takes one or the
other: the client verifier's `requires_raw_public_keys()` and the certificate
resolver's `only_raw_public_keys()` are booleans. A config with them set
refuses certificates, and one without refuses a client offering only raw keys
(`process_cert_type_extension` in rustls 0.23.46, `src/server/hs.rs`). But
tokio-rustls's `LazyConfigAcceptor` reads the ClientHello before a config is
chosen, and its `client_cert_types()` and `server_cert_types()` show what the
client offered. So the listener can hold two configs and pick per connection:
raw keys when the client offers them for both certificates, certificates
otherwise. Both hold the same key and allowlist. In raw-key mode the verifier
is handed the key itself (its DER `SubjectPublicKeyInfo`) rather than a
certificate to take it from, and checks the signature with
`verify_tls13_signature_with_raw_key`. Raw keys can be added once a released
openssl gem has them, with no id changing, and clients can move over one at a
time.

### Verifiers

Both sides replace the WebPKI verifier with a pinning one. The server side
implements `rustls::server::danger::ClientCertVerifier`:

- `verify_client_cert`: take the key out of the end-entity certificate with
  rustls-webpki, which rustls already depends on (`EndEntityCert::try_from`,
  then `subject_public_key_info()`, in rustls-webpki 0.103), so no extra
  crate. Refuse anything that isn't an Ed25519 key, and look the key up in
  the allowlist. Ignore `intermediates`, since there is no chain.
- `verify_tls13_signature`: delegate to `rustls::crypto::verify_tls13_signature`
  with the provider's supported schemes. This proves the peer holds the
  private key; skipping it would make the pin worthless.
- `client_auth_mandatory`: `true`.
- `root_hint_subjects`: empty.

The client side implements the matching `ServerCertVerifier`. Use TLS 1.3
only, which removes the `tls12` feature and the TLS 1.2 signature path.

### Enrolling a client

Enrolling puts the client's id in the server's `clients.txt` and gives the
client the server's id, which is all trust needs in both directions. The
server issues nothing, since each certificate is self-signed. Three ways, best
first:

- **By ticket.** On the server, `tuber enroll-token worker-splat-1`, given the
  server's certificate and the address clients reach it at, prints a command
  for the client holding that address, the server's id and a fresh token:

  ```
  tuber enroll tls://tuber.example.com:11443 --server-id 5b02...9d --token 7f3c...e1
  ```

  On the client, it makes the key pair, connects pinning the server's id, and
  presents the new certificate. The server checks the handshake signature as
  always, but while a token is pending an id not in `clients.txt` goes to an
  enrolment handler, not `protocol.rs`. The handler reads one line,
  `enroll <token>`. On a good token it adds the id the handshake proved to
  `clients.txt` under the token's name, replies `ENROLLED <name>` and closes.
  Anything else closes the connection. The client then saves its key, its
  certificate and the server's id, and reconnects as itself. With no token
  pending, an unknown id is refused in the handshake as before.

  No private key leaves the machine that made it, and the client pins the
  server from its first connection, so nothing is trusted on first use. A
  token is used once and expires (an hour, say), and the server keeps only a
  hash of it. A thief who uses one first makes the real client's enrolment
  fail, so the theft shows. The name comes from the token, not the client.
  `protocol.rs` never sees an unknown id, so this doesn't bring back the
  unauthenticated state that ruled out a shared password. `kubeadm join` works
  the same way: a token, plus a hash of the control plane's key.
- **By bundle.** On the server, one command makes the client's key pair, adds
  its id to `clients.txt`, and writes a bundle of the key, the certificate and
  the server's id. There's no network step, but the private key is made on
  the server and has to travel, so it needs a safe channel (a deploy's
  secrets), and the server could pose as the client.
- **By hand.** `tuber keygen <name>` on the client prints its id line, pasted
  into the server's `clients.txt`, and the server's id is copied to the
  client, as with SSH's `authorized_keys` and `known_hosts`.

The id is the key in all three, so `clients.txt` doesn't record how a line got
there.

### Enabling refactor

This is the same one `auth.md` needs. `handle_connection`
(`src/server.rs:5071`) takes a concrete `TcpStream` and calls `.into_split()`.
`TuberClient` (`src/client.rs:6-7`) stores `OwnedReadHalf` and
`OwnedWriteHalf`. Both need to become generic over the stream, or boxed.
Whichever feature lands first pays for it, and the other gets it free.

### Existing clients

- **tuber's own clients need no sidecar.** tuber-cli and tuber-rs use
  rustls. tuber-gem can use Ruby's standard OpenSSL: put the client's
  certificate and key on the `SSLContext`, and check the server's key against
  its id in a `verify_callback`, since a self-signed certificate fails
  ordinary verification.
- **Each can enrol itself.** `tuber enroll` belongs in tuber-cli too, and
  tuber-gem can make the key and certificate with the same OpenSSL
  (`OpenSSL::PKey.generate_key("ED25519")`, and a certificate signed with no
  digest, as Ed25519 needs).
- **Other beanstalkd clients** (beaneater, greenstalk, go-beanstalk) need a
  sidecar: `tuber proxy` from `auth.md`, extended with a `tls://` upstream, or
  plain stunnel in client mode.
- **One upstream per local connection:** reserved-job ownership is
  per-connection, so a sidecar must never multiplex.

## Trying it without changing tuber

stunnel on both ends gives this exact model, allow/deny only, with names not
reaching tuber. It shows whether pinned keys are pleasant to operate before
tuber grows any of it. This is an untested sketch; check the stunnel docs.
stunnel pins whole certificates (`CAfile`), not keys, so a re-issued
certificate has to be listed again there; tuber itself would pin the key.

```ini
; server — tuber stays on 127.0.0.1:11300
[tuber]
accept     = 0.0.0.0:11443
connect    = 127.0.0.1:11300
cert       = server.pem
key        = server.key
verifyPeer = yes
CAfile     = clients.pem      ; every allowed client's self-signed cert, concatenated
```

```ini
; client — beaneater connects to localhost:11300 as before
client = yes
[tuber]
accept     = 127.0.0.1:11300
connect    = tuber.example.com:11443
cert       = worker.pem
key        = worker.key
verifyPeer = yes
CAfile     = server.pem
```

## Open questions

- **Revocation timing.** The options are to re-read `clients.txt` on every
  handshake (it's a tiny file, and needs no reload signal) or to load it on
  `SIGHUP`. Either way, should removing a line drop that client's
  connections that are already open? Doing so releases their reserved jobs.
  Leaving them open means a revoked worker keeps working until it
  reconnects.
- **Cargo feature?** At 9 crates this is borderline. `ring` needs a C
  toolchain at build time, which is the stronger argument for gating it.
- **Metrics.** Possible additions are handshake failures by reason (unknown
  id, wrong key type, bad signature, protocol error) and connections by
  identity name.
- **Id encoding.** Hex, which is what `xxd` prints, or a shorter base32 like
  Iroh's.
- **Who writes `clients.txt`.** Enrolment has the server append to a file
  people edit too. A second file the server owns, read alongside it, would
  keep the two apart.
