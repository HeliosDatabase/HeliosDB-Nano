# Authentication

HeliosDB Nano exposes four authentication modes on the PG-wire listener
(and the HTTP API, which shares its credentials): `trust` (default for
same-host development), `password` (cleartext, suitable only with TLS), `md5`
(PG legacy), and `scram-sha-256` (PG 10+ default, standards-compliant). The
MySQL-wire listener authenticates against the same accounts and roles with
`caching_sha2_password` whenever the method is not `trust` (see "MySQL
logins" below).

```bash
# Production default — SCRAM-SHA-256 over TLS, password from a file
heliosdb-nano start --data-dir ./mydata \
  --auth scram-sha-256 --password-file /run/secrets/heliosdb_password \
  --tls-cert cert.pem --tls-key key.pem
```

## Auth-mode summary

| Mode | When to use | Wire shape | Notes |
|------|-------------|-----------|-------|
| `trust` | Local dev, same-host embedded | No challenge | Same-host-only; see below |
| `password` | Behind TLS only | Cleartext over the socket | TLS strongly recommended |
| `md5` | Legacy PG clients only | MD5(password+salt) | Use SCRAM unless your client is < PG 9.5 |
| `scram-sha-256` | **Default for production** | RFC 5802 + PG SCRAM profile | Compatible with libpq / asyncpg / pgx / JDBC clients |

## SCRAM-SHA-256

The SCRAM parser handles the GS2 header that every conformant
libpq-family driver sends. The client-first message format is:

```
n,,n=,r=<24-char-nonce>
^^^                          GS2 channel-binding flag (no cbind = "n")
   ^                         GS2 authzid (empty per the Postgres SCRAM profile)
     ^^                      SCRAM client-first-message bare:
       ^^                       n=  → empty per RFC 5802 + PG SCRAM profile
                                       (the real username comes from
                                        the StartupMessage `user` param)
                                r=  → 24-char base64 nonce
```

The real username comes from the StartupMessage `user` parameter, not
the empty SCRAM `n=` slot. Drivers do not need special handling for
Nano.

## Same-host-only `trust`

The `trust` mode disables password verification entirely and is
intended for local development. The engine rejects trust-mode
connections from non-loopback addresses — a connection from `127.0.0.1`
(or `::1`, or the Unix socket) is accepted, anything else gets the
standard authentication error path.

```bash
# Loopback only — accepted
psql -h 127.0.0.1 -U postgres
psql -h /tmp     -U postgres    # Unix socket

# Network interface — rejected even though the engine is in trust mode
psql -h 192.168.1.10 -U postgres
# → FATAL:  authentication failed: trust mode requires a loopback connection
```

To allow non-loopback connections without a password, run the engine
in an embedded container with the listener bound to a Unix socket only
(see "Embedded mode" in [README.md](../../README.md#start-the-server)),
or move to `scram-sha-256` for any network-exposed listener.

## StartupMessage `database` validation

When a PG-wire client connects, the StartupMessage carries a
`database` parameter (set by `psql -d <name>` or the driver's `dbname`
option). The engine validates that name against the catalog and rejects
unknown databases at handshake time, which prevents typos from silently
falling back to the default database.

See [`database_management.md`](database_management.md) for the
`CREATE DATABASE` / `DROP DATABASE` SQL surface that backs this.

## Password sources

`--auth password`, `--auth md5` and `--auth scram-sha-256` require a
password for the built-in `postgres` and `helios` users. Nano resolves it
from the first source below that is present:

| # | Source | Notes |
|---|--------|-------|
| 1 | `--password <value>` | **Deprecated.** The value is briefly visible in the process table (`ps`, `/proc/<pid>/cmdline`) at launch; on Linux Nano re-executes with it moved off argv before serving (see below). Nano prints a warning when it is used. |
| 2 | `--password-file <path>` | The first line of the file; a trailing newline is ignored. Only the (non-secret) path appears on the command line. |
| 3 | `$HELIOSDB_PASSWORD_FILE` | Same file format. Docker/Kubernetes-secret friendly. |
| 4 | `$HELIOSDB_PASSWORD` | The value in the environment; `/proc/<pid>/environ` is owner-readable only. |

`--password` and `--password-file` are **mutually exclusive**: passing both is a
command-line error. So a literal `--password` can outrank only the inherited
`HELIOSDB_PASSWORD_FILE` / `HELIOSDB_PASSWORD` environment sources, not an
explicit file flag. When the literal is moved off argv (below), Nano also removes
an inherited `HELIOSDB_PASSWORD_FILE` from the child environment so that source
cannot outrank the value the operator selected.

An empty password file is a **startup error** (fail closed), and when a
non-`trust` method is selected with none of the sources set, startup fails with
a message naming them. An explicitly configured but **empty** `--password`
(or an empty `--password-file` path) is likewise a startup error: an empty
credential is never silently dropped, which would otherwise leave a server the
operator believes is authenticated running in `trust`. An empty
`HELIOSDB_PASSWORD` / `HELIOSDB_PASSWORD_FILE` is treated as unset.

The MCP-over-HTTP bearer token uses the same shape: `--mcp-token` outranks
`HELIOSDB_MCP_TOKEN`, an empty `--mcp-token` is a startup error, and an empty
`HELIOSDB_MCP_TOKEN` is treated as unset. A configured token must not be
dropped by omission — that would unmount MCP authentication without saying so.

The file holds a **single** password (its first line); it is not a TOML
multi-user catalog. Every source above seeds the same `postgres` and `helios`
accounts. The stored credentials include a SHA-256-derived `StoredKey` +
`ServerKey` per user, and SCRAM-SHA-256 verifies the client proof against
`StoredKey` without ever transmitting the password.

```bash
# Preferred: the password never appears on the command line.
printf '%s' "$DB_PASSWORD" > /run/secrets/heliosdb_password
chmod 600 /run/secrets/heliosdb_password
heliosdb-nano start --data-dir ./mydata \
  --auth scram-sha-256 --password-file /run/secrets/heliosdb_password

# Or via the environment / Docker secret indirection:
HELIOSDB_PASSWORD_FILE=/run/secrets/heliosdb_password \
  heliosdb-nano start --data-dir ./mydata --auth scram-sha-256
```

### Keeping secrets off the process table

On Linux, `heliosdb-nano start` with a literal `--password` or `--mcp-token`
re-executes itself from `/proc/self/exe` **before** opening the database or any
listener, replacing its argv with the same arguments minus the parsed secret
option (both `--flag value` and `--flag=value` work). The value is moved into the
child's environment (`HELIOSDB_PASSWORD` / `HELIOSDB_MCP_TOKEN`) and the process
keeps its PID, stdio, argv[0], and every unrelated argument. An empty or invalid
selected credential is rejected before the re-exec, and a failure to re-exec is a
fail-closed error that opens no listener. Environment/file-only invocations do
not re-exec at all.

`heliosdb-nano start --daemon` then spawns the detached worker, which **never**
receives the password on its command line either: a file source forwards only
`--password-file <path>`, and an argv/env source is handed to the worker through
its environment. The MCP-over-HTTP bearer token is handled the same way.

What this does **not** change: the re-exec is a process-image replacement, not an
in-place argv rewrite. The initial invocation was still visible to `ps`, shell
history, and any parent process for the moment before the re-exec; `ps` inside
the container or the launching shell can have already recorded it. The
environment alternative is owner-readable via `/proc/<pid>/environ` (not secret
from the same uid), and on non-Linux platforms the literal secret still remains
in `/proc/<pid>/cmdline` for the whole process lifetime. For the strongest
posture, use `--password-file` / `HELIOSDB_PASSWORD_FILE`, or
`HELIOSDB_PASSWORD` in the environment. The Docker Compose example in
`deployment/docker/docker-compose.yml` mounts the password as a Docker secret
and sets `HELIOSDB_PASSWORD_FILE`, so `docker inspect` shows only the file path.

### HTTP listener

The HTTP API (port 8080: `/health`, REST, branches, vector stores, BaaS) shares
the PostgreSQL wire credential, so the wire and HTTP can never disagree about
which users/credentials are valid. With any wire credential configured — `--auth
password|md5|scram-sha-256`, or `--auth trust --password …`, which protects HTTP
while leaving the wire open — every route except the fixed status-only `/health`
and CORS preflight requires HTTP Basic against the same `AuthManager`; the
username is significant and unknown users fail closed. BaaS requests that also
carry an application JWT pass the outer check with `X-HeliosDB-Authorization:
Basic <base64(user:password)>` and keep `Authorization: Bearer <app-jwt>` for the
BaaS handler; the MCP bearer token (`HELIOSDB_MCP_TOKEN`, `--mcp-token`) remains
scoped to `/mcp`.

`--http-listen` defaults to `127.0.0.1` and never inherits `--listen`, so binding
the database on `0.0.0.0` does not publish the HTTP surface. A non-loopback
plaintext bind is refused at startup: always when HTTP authentication is required
(Basic credentials must not cross the network in the clear — `--allow-insecure-http`
does not cover them), and in trust mode unless `--allow-insecure-http` is passed.
The HTTP listener does not terminate TLS, so a wire `--tls-cert` does not make it
HTTPS; front it with a TLS terminator to expose it. Passing `--require-tls` (`--tls-require`) sets `SslMode::Require` on the
PostgreSQL TCP listener and **fails closed at startup** (`http_require_tls_check`)
if the HTTP listener is bound to any non-loopback address without native HTTPS
termination (even with `--allow-insecure-http`). Keep HTTP on loopback behind a
TLS-terminating reverse proxy or pass `--http-port 0` (see
[`security-and-rls.md`](security-and-rls.md)).

The per-peer failure limiter (default 10 failures per 60 s, bounded simultaneous
verifications, bounded tracked peers) is configured through the `[api]`
`http_auth_*` keys. See the README's "HTTP API authentication and exposure".

### MySQL logins

With `--auth password`, `md5` or `scram-sha-256` the MySQL listeners (`--mysql`,
`--mysql-socket`) ask for the password of the account the client names: the
server's own accounts (`postgres`, `helios`) and every role with `LOGIN` and a
password (not under `md5`, where only the server's own accounts exist, as on
the PostgreSQL wire). With `--auth trust` they ask for nothing.

The plugin is `caching_sha2_password`. The server keeps no MySQL-specific
verifier: a login is checked against the SCRAM verifier the PostgreSQL wire
uses, so the client has to send the password itself once ("full
authentication"), and how it may travel depends on the connection:

| Connection | The password travels | Typical client setting |
|---|---|---|
| TLS (`--mysql-tls-cert`, `--mysql-tls-key`) | as it is, encrypted by TLS | `mysql --ssl-mode=REQUIRED` |
| Unix socket (`--mysql-socket`) | as it is | `mysql --socket=/tmp/heliosdb-mysql.sock` |
| plain TCP | RSA-OAEP encrypted with the server's public key | `mysql --get-server-public-key`, JDBC `allowPublicKeyRetrieval=true` |

- The RSA key pair is generated at start and lives in memory only. Pass
  `--mysql-rsa-private-key <pkcs8.pem>` (2048 bits or more) to keep one key
  across restarts. A client that fetches the key over plain TCP trusts the
  network not to substitute it, exactly as with MySQL; use TLS when it cannot.
- After one full authentication the server accepts the plugin's scramble for
  that account from memory, until the account's password changes or the
  account is dropped (or the server restarts).
- Refused: the password in the clear on a connection without TLS (never
  checked), `mysql_native_password` (the client is switched to
  `caching_sha2_password`), `mysql_clear_password` without TLS or the socket,
  an empty password. Every refused login is error 1045, the same for a wrong
  password and an unknown user, after the same work.
- `COM_CHANGE_USER` authenticates again. `CREATE USER`, `ALTER USER`,
  `SET PASSWORD` and `DROP USER` act on the roles
  ([MySQL wire compatibility](../compatibility/mysql.md)).

### Custom password stores

Everything in this subsection is about the PostgreSQL-wire listener. The
MySQL-wire listener (`--mysql` TCP and `--mysql-socket`) checks a password
against the same store and the same roles; see "MySQL logins" below.

A name that does not exist completes the *same* SCRAM exchange as one that
does — challenge, proof, and then the identical `28P01 password
authentication failed for user "..."` — so the wire never reveals which
accounts exist. Unknown users are challenged with deterministic *synthetic*
credentials, and a proof matching them is still rejected.

A **persistent** `PasswordStore` should keep a cryptographically random
32-byte secret beside its credential data and return it from
`scram_mock_authentication_secret()` (or hand it to
`SharedPasswordStore::with_mock_authentication_secret()`), so the synthetic
salt for a given name does not change across restarts — a salt that changes
per process is itself an account oracle. **Ephemeral** stores (whose
credentials die with the process anyway) need nothing: the wrapper generates
a random secret for its own lifetime.

**All verifiers in one backend must have the same shape.** The synthetic
challenge served for an absent name advertises exactly what
`default_scram_iterations()` returns and a **16-byte salt** — the shape
`ScramCredentials::from_password()` produces. Every credential the backend
returns from `get_credentials()` must therefore use that same iteration count
and a 16-byte salt. A store holding verifiers **imported** from another
system (PostgreSQL's `pg_authid.rolpassword`, an LDAP export, an older Nano
deployment with a different `--scram-iterations`) hands the attacker the
oracle back through `i=` and `s=`: any name whose challenge deviates from the
house shape is a name that exists. Normalise before relying on this property
— re-derive each verifier at the account's next successful login, or re-create
the accounts — and return the count you really derive with, not an aspirational
one.

## TLS

PG-wire TLS is negotiated via the standard SSLRequest pre-handshake.
Provide `--tls-cert` + `--tls-key` (PEM, X.509) and the server will
advertise SSL. Most drivers accept TLS automatically; `psql` requires
`sslmode=require` (or `verify-full` with a CA).

```bash
psql "host=127.0.0.1 port=5432 user=postgres dbname=myapp sslmode=require"
```

### Requiring TLS on the PostgreSQL TCP listener

By default (`SslMode::Prefer`) the PostgreSQL TCP listener offers TLS but still
accepts a plaintext client. Pass `--require-tls` to refuse a connection that does
not complete a TLS handshake:

```bash
heliosdb-nano start --data-dir ./mydata \
  --tls-cert cert.pem --tls-key key.pem --require-tls
```

`--require-tls` fails startup unless **both** `--tls-cert` and `--tls-key` are
given, so an operator cannot believe the listener is TLS-only while no
certificate exists; the check runs before the database is opened or a daemon is
spawned. A client that sends no SSLRequest, or whose TLS handshake fails, is
refused rather than silently falling back to plaintext.

**Scope.** `--require-tls` applies to the **PostgreSQL TCP** listener only. It
does **not** enable HTTPS (the HTTP API never terminates TLS), require TLS on
the MySQL wire listeners (`--mysql` / `--mysql-socket` keep their independent
`--mysql-tls-*` options), or require client certificates. The PostgreSQL
Unix-socket listener (`--pg-socket-dir`) is a local, authenticated transport and
is deliberately **not** subject to `--require-tls`: it still demands the
configured wire credential, but it is not TLS-wrapped, matching the
`hostssl`-for-TCP / local-socket exception in PostgreSQL.

The MySQL-wire listener has its own from-scratch TLS support: pass
`--mysql-tls-cert` + `--mysql-tls-key` (PEM, X.509) alongside `--mysql`.
MySQL clients request TLS via the `CLIENT_SSL` capability flag rather than
PostgreSQL's SSLRequest pre-handshake, but the certificate/key file shape is
identical.

```bash
heliosdb-nano start --data-dir ./mydata --mysql \
  --mysql-tls-cert cert.pem --mysql-tls-key key.pem
```

### Post-quantum hybrid key exchange

Both listeners build their `rustls` `ServerConfig` from an explicit,
PQ-aware `CryptoProvider` (aws-lc-rs-backed) rather than the implicit
process-wide default. By default (`--tls-post-quantum true` /
`--mysql-tls-post-quantum true`, both default `true`) the server offers
`X25519MLKEM768` — the draft-ietf-tls-ecdhe-mlkem hybrid post-quantum
key-exchange group — ahead of the classical groups (`X25519`,
`SECP256R1`, `SECP384R1`) in TLS 1.3's group preference list. A client that
also supports the hybrid group negotiates it; a classical-only client falls
back to `X25519` as normal. Set the flag to `false` to restrict the server
to classical key exchange only (e.g. to match a compliance baseline that
has not yet approved PQ algorithms).

**What this protects, and what it does not.** PQ hybrid key exchange
defends the *session key* against harvest-now-decrypt-later: traffic
captured today and stored for a future large-scale quantum computer to
attack cannot have its key-exchange step broken retroactively, because the
session key depends on the classical exchange **and** the post-quantum
one — an attacker has to break both. It does **not** change anything about
certificate or key **storage, rotation, or issuance**. The server's
certificate is still signed with a classical algorithm (see below), the
private key on disk is still just a PEM file, and none of that becomes more
or less secure because the key-exchange group changed. Operators are still
fully responsible for:

- **File permissions.** The private key file should be `0600` (owner
  read/write only) and owned by the service user the Nano process runs as
  — never group- or world-readable. `CertificateManager::save_cert_files`
  sets `0600` automatically on Unix for certificates it generates, but a
  key file supplied from elsewhere (a CA-issued cert, a cert-manager
  volume mount, etc.) is not automatically re-permissioned and should be
  checked (`stat -c %a key.pem`, or `ls -l`) after every deploy.
  Certificate files themselves are public data and don't need the same
  restriction, but keeping them under the same directory permissions as
  the key is a reasonable default.
- **Rotation cadence.** PQ hybrid TLS does not extend or shorten how long a
  certificate should live — continue rotating on whatever cadence your
  compliance regime or CA's issuance defaults require (90 days is common
  for publicly-trusted certs; internal CAs vary). A compromised or
  soon-to-expire key is exactly as urgent to rotate as it was before this
  feature existed.
- **Issuance discipline.** Nothing here changes how you decide who gets a
  certificate signed, what CA policy governs it, or how revocation is
  handled. `CertificateManager::generate_self_signed` and
  `generate_test_cert` are development/test helpers, not a substitute for
  a real issuance process in production.

**Certificate signatures remain classical, and that is a known gap, not a
scheduled feature.** The server's own certificate — the thing that proves
"you are actually talking to this server" — is still signed with RSA or
ECDSA today; the PQ work in this release covers key exchange only. Signing
certificates with a post-quantum algorithm (e.g. ML-DSA / Dilithium) is a
real gap for the "harvest-now-decrypt-later" threat model in its strongest
form (an attacker who can also forge future certificate chains), but it is
**not scheduled for any specific Nano release** — do not represent it as
committed or imminent in any release plan, customer communication, or
compliance document. If that gap matters for your threat model today, the
mitigation is procedural (shorter certificate lifetimes, tighter CA
issuance control), not something this TLS layer currently closes.

### Checking what a connection actually negotiated

Because a client and server independently decide whether to offer the PQ
hybrid group, "PQ TLS is enabled on the server" does not by itself tell you
what any given connection negotiated — a classical-only client still
connects successfully, just without the PQ protection. Both listeners
capture the negotiated key-exchange group per connection (via rustls's
`negotiated_key_exchange_group()`) and expose it:

```sql
-- PostgreSQL wire: per-connection, real-time.
SHOW ssl_key_exchange;
--  ssl_key_exchange
-- ------------------
--  X25519MLKEM768      -- PQ hybrid was negotiated
-- (or "X25519" for a classical connection, or empty on a plaintext one)
```

```sql
-- MySQL wire: as a SHOW VARIABLES entry, and via @@ssl_kx_group.
SHOW VARIABLES LIKE 'ssl_kx_group';
SELECT @@ssl_kx_group;
```

Both listeners also log the negotiated group at DEBUG level when TLS is
active, alongside the existing connection-accept log line — useful for
confirming PQ negotiation in a `RUST_LOG=debug` session without querying
each connection.

### MySQL mutual TLS (client certificate verification)

The MySQL listener can require a client certificate signed by a configured
CA, in addition to the server certificate the client already verifies.
This is a library-level `MysqlSslConfig` option today (no CLI flag yet):

```rust
use heliosdb_nano::protocol::mysql::{MysqlSslConfig};

let ssl_config = MysqlSslConfig::new("cert.pem", "key.pem")
    .with_client_cert_verification("ca.pem"); // sets require_client_cert = true
```

With this set, `MysqlSslNegotiator` builds its `rustls::ServerConfig` with
a `WebPkiClientVerifier` over a `RootCertStore` loaded from `ca.pem`
instead of `.with_no_client_auth()`. A client that presents no certificate,
or a certificate signed by a different CA, fails the TLS handshake itself
— the connection never reaches MySQL authentication. This is independent
of (and layered on top of) whatever `--auth` mode governs the
username/password step; mTLS proves the *connection*, not necessarily the
*application user*.

PostgreSQL's `SslMode::VerifyCA` / `VerifyFull` enum variants exist in this
version but are **not** wired to client-certificate verification — the
negotiator unconditionally builds its `ServerConfig` with
`.with_no_client_auth()` regardless of mode, and `ca_cert_path` is stored
but never loaded. Selecting `VerifyCA` or `VerifyFull` today silently
behaves like `Require` (TLS required, no client cert checked). Treat this
as a known gap on the PostgreSQL wire, not a redundant/alternate path to
the MySQL mTLS support above.

## The admin socket and who may administer

A server with a data directory also listens on a Unix socket inside it,
`<data-dir>/.s.hdb.admin`: the path this program's own tools use to manage the
running server. It speaks the PostgreSQL wire protocol, so every statement
works on it. `--admin-socket <path>` (`[server] admin_socket`) puts it
somewhere else, `--admin-socket off` disables it; an in-memory server has one
only when a path is given.

- The file is created with mode 0600 and belongs to the user that runs the
  server. Its directory must not be writable by others (anyone could put
  another socket in its place): when it is, the socket is not started and the
  log says so; the server itself runs.
- The kernel tells the server who connected. A peer that is neither the
  server's user nor root is disconnected before anything is answered.
- A login on it is never `trust`. The server's own user logs in as the built-in
  superuser `postgres` (or `helios`) **without a password** — the uid check is
  the authentication, as with PostgreSQL's `peer` method. Any other role, and
  root, log in with the server's password method; on a `trust` server such a
  login is refused (SQLSTATE `28000`), because there is nothing to check a
  password against.
- A socket file left by a crashed server is replaced at the next start, after
  checking that nothing listens on it; a clean shutdown removes it.

**Who may administer.** One rule decides whether a session may run a
server-control statement (`SWITCHOVER`, `SWITCHOVER CHECK`, `pg_promote()`,
`SET NODE ALIAS`). A session is an administrator's when

1. it arrived on the admin socket and logged in as a superuser role, or
2. it arrived over TLS and logged in with SCRAM or a password — not `trust` —
   as a superuser role (the built-in `postgres` / `helios`, or a role created
   `SUPERUSER`).

Every other session is refused with SQLSTATE `42501`, and the message says how
to connect as an administrator: a TCP connection without TLS (whatever the
role and the password), any `trust` session, the ordinary PostgreSQL Unix
socket (`--pg-socket-dir`), the MySQL listeners, the HTTP API and MCP. Until
5.0 the test was the role name alone, which under `trust` is whatever the
client sent. An application that embeds the database in its own process is
not restricted: it owns the process and the data directory.

`pg_stat_activity` has two more columns, `listener` (`admin`, `unix`, `tcp`,
`tls`, `mysql`) and `auth_method` (`peer`, `scram`, `password`, `md5`,
`trust`), so an operator sees who is on the admin path:

```sql
SELECT pid, usename, listener, auth_method FROM pg_stat_activity;
```

**The ordinary sockets.** The PostgreSQL socket (`--pg-socket-dir`) and the
MySQL socket (`--mysql-socket`) are created with mode 0770 — the server's user
and group — instead of 0777. `--pg-socket-mode` and `--mysql-socket-mode`
(`[server] pg_socket_mode`, `mysql_socket_mode`; octal) change that; `0777`
restores the old behaviour. The MySQL socket has no login, so its mode is what
decides who may use it.

## SQL session identity

`current_user`, `session_user`, `current_role` (bare or as `current_role()`)
and `current_setting('session_authorization')` report the login name of the
connection asking: the PG-wire StartupMessage `user`, published only *after*
authentication succeeds (a rejected login never becomes a SQL identity, and a
startup packet with no `user` is refused with `08P01`); the MySQL-wire
login user — authenticated like the PG-wire one when the method is not
`trust`, asserted by the client under `trust`; an *empty* handshake user is not an identity at all
(such a session reports `heliosdb`); or the name passed to `create_session()`
on the embedded API. A session-less embedded call reports the service user
`heliosdb`. Names are truncated to 63 bytes, PostgreSQL's identifier limit.
`SHOW session_authorization` answers the same name, but on the **PostgreSQL
wire only** — the embedded API and the MySQL wire do not serve that `SHOW`.

`current_role` is a **reserved word**, exactly as in PostgreSQL: an unquoted
`current_role` resolves to the function even when a table in scope has a column
of that name, on every dialect Nano accepts (including SQLite drop-in apps,
which SQLite itself would have resolved to the column). Quote it —
`SELECT "current_role" FROM audit` — to read the column.

`current_user` is also the role a statement is checked as: privileges are
enforced (see [`../compatibility/privileges.md`](../compatibility/privileges.md)).
`SET ROLE` switches to a role the session may become and `RESET ROLE` returns;
after `SET ROLE`, `current_user` and `current_role` answer the new role and
`session_user` still answers the login. `SET SESSION AUTHORIZATION` is for
superusers. A switch the session may not make is refused with SQLSTATE `42501`,
an unknown role with `42704`; `SET LOCAL ROLE` is refused with `0A000`.
Standard SQL Row-Level Security (`ALTER TABLE ... ENABLE/FORCE ROW LEVEL SECURITY`
and `CREATE POLICY ... USING (...) WITH CHECK (...)`) is enforced uniformly across
the PostgreSQL wire (simple, extended, prepared, and `COPY`), MySQL wire, HTTP
REST/RPC/Realtime, MCP, and physical standbys via `current_user`; the
programmatic Rust multi-tenant API provides an additional tenant-context
policy layer on top.

A login that names no role in the catalog (the account given at start, or any
name on a `trust` listener, such as `postgres` or the MySQL client's `root`) is
the server's own account and is not restricted. A login that names a role
created with `CREATE ROLE` is checked as that role. Under `trust` the name is
whatever the client sent, so privileges are a boundary only on a `password`,
`md5` or `scram-sha-256` listener.

The catalog's ownership columns do not follow yet: `pg_tables.tableowner` and
`pg_class.relowner` still report the bootstrap role for every table, whoever
owns it.

## See also

- [`upgrade.md`](upgrade.md) — what changes between auth-mode-affecting
  versions.
- [`database_management.md`](database_management.md) — the `CREATE
  DATABASE` flow that the StartupMessage validation references.
