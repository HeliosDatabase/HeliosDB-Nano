# Triple Compatibility — Same Data, Any Client

Start one `heliosdb-nano` server process and connect simultaneously via PostgreSQL wire (`psql`, `psycopg2`, `node-postgres`, JDBC), MySQL wire (`mysql`, `mysql2`, PyMySQL, PDO), HTTP/REST (PostgREST, BaaS `/auth/v1`, `/v2/pipeline` Hrana/libSQL), or the embedded REPL — reading and writing the exact same tables under MVCC.

## Starting the Server & Listeners

```bash
# Persistent, PostgreSQL + MySQL + HTTP enabled
heliosdb-nano start --data-dir ./mydata --mysql

# In-memory dev/test server
heliosdb-nano start --memory --mysql

# With SCRAM-SHA-256 auth and TLS
heliosdb-nano start --data-dir ./mydata \
  --auth scram-sha-256 --password s3cret \
  --tls-cert cert.pem --tls-key key.pem

# Same-host Unix domain sockets (no TCP)
# Mode defaults to 0770 (server user/group); pass --pg-socket-mode / --mysql-socket-mode 0777 if needed
heliosdb-nano start --memory \
  --pg-socket-dir /tmp \
  --mysql --mysql-socket /tmp/heliosdb-mysql.sock
# Connect: psql -h /tmp   |   mysql --socket=/tmp/heliosdb-mysql.sock
```

| Protocol | Default Port / Path | Example Clients |
|---|---|---|
| PostgreSQL wire (TCP) | `5432` | `psql`, `psycopg2`, `pgx`, JDBC, Npgsql, `node-postgres` |
| PostgreSQL Unix socket | `/tmp/.s.PGSQL.5432` | `psql -h /tmp`, libpq defaults |
| MySQL wire (TCP, `--mysql`) | `3306` | `mysql`, PyMySQL, SQLAlchemy, Connector/J, `mysql2` |
| MySQL Unix socket (`--mysql-socket`) | `/tmp/heliosdb-mysql.sock` | `mysql --socket=…`, PHP `mysqli`, WordPress |
| REST / HTTP / WebSocket | `8080` | `curl`, `fetch`, `@heliosdb/client`, Hrana/libSQL `/v2/pipeline` |

## Connection Limits & PostgreSQL Lifetime Parameters

Each listener (PostgreSQL TCP, MySQL TCP, MySQL Unix socket) enforces `--max-connections` / `[server] max_connections` (default `100`; CLI overrides TOML). When full, new TCP sockets are closed immediately without emitting a Postgres error packet and logged as `Connection limit reached (N), rejecting <addr>` at `WARN`. Utilization crossing `--max-connections-warn-percent` / `[server] max_connections_warn_percent` (default `80`; `0` disables) logs a warning. Check live capacity with `SHOW max_connections`.

Timeout parameters mirror PostgreSQL names, base units, defaults, and duration syntax (bare integer in base unit, or `<n>us|ms|s|min|h|d`; `0` disables) across CLI flags, `config.toml`, `SET`, and `SHOW`:

| Parameter / CLI Flag | Default | Scope | Behavior |
|---|---|---|---|
| `authentication_timeout` (`--authentication-timeout`, bare = seconds) | `60s` | server (`SET` refused, `55P02`) | Closes sockets that do not complete startup/TLS/auth in time and frees the slot (stops slowloris / scanner slot exhaustion). |
| `idle_session_timeout` (`--idle-session-timeout`, bare = ms) | `0` (off) | session (`SET` / `RESET`) | Closes authenticated idle connections outside a transaction (`FATAL 57P05 terminating connection due to idle-session timeout`). |
| `idle_in_transaction_session_timeout` (`--idle-in-transaction-session-timeout`, bare = ms) | `0` (off) | session (`SET` / `RESET`) | Closes connections idle inside an open transaction (`FATAL 25P03`) and rolls back the transaction. Inside a block the shorter idle limit wins. |
| `tcp_keepalives_idle`, `tcp_keepalives_interval` (bare = seconds), `tcp_keepalives_count` | `0` (OS default) | server | `SO_KEEPALIVE` is enabled on all accepted PostgreSQL, MySQL, and replication sockets to reap half-open peers. |

Busy connections never time out (timers apply only while awaiting the next client message, and the first byte cancels the timer). Replication sockets use keepalives and `[replication.physical] frame_timeout_secs`, never session idle timeouts.

## Same Data Across Every Interface

### 1. Interactive REPL & Scriptable `sql` CLI (Zero Setup)

```bash
$ heliosdb-nano repl --data-dir ./mydata
heliosdb> CREATE TABLE products (id SERIAL PRIMARY KEY, name TEXT, price DECIMAL(10,2));
OK
heliosdb> INSERT INTO products (name, price) VALUES ('Widget', 9.99), ('Gadget', 19.99);
INSERT 2
heliosdb> SELECT * FROM products WHERE price < 15;
 id |  name  | price
----+--------+-------
  1 | Widget |  9.99
(1 row)
```

For scripts and CI (`sql` is an alias for `repl`):

```bash
$ heliosdb-nano sql --data-dir ./mydata -c "SELECT id, name FROM products" --format json
[{"id":1,"name":"Widget"},{"id":2,"name":"Gadget"}]
$ heliosdb-nano sql --data-dir ./mydata -f schema.sql      # `-f -` reads stdin
```

- `--format`: `table` (default), `csv`, `tsv`, `json`, `jsonl`, `vertical`, or `markdown` (`-t` drops headers, `--null TEXT` sets NULL formatting, `-1` wraps DML in one transaction).
- Exit codes: `0` success, `1` usage error, `2` store open failure, `3` SQL statement failure (results on stdout, errors on stderr).

### 2. PostgreSQL Client (`psql`)

```bash
$ psql -h 127.0.0.1 -p 5432 -U postgres
psql (server HeliosDB Nano)
postgres=# INSERT INTO products (name, price) VALUES ('Gizmo', 29.99);
INSERT 0 1
postgres=# SELECT COUNT(*) FROM products;
 count
-------
     3
```

### 3. MySQL Client (`mysql`)

```bash
$ mysql -h 127.0.0.1 -P 3306 -u root
Server version: HeliosDB-Nano
mysql> SELECT * FROM products WHERE name LIKE 'G%';
+----+--------+-------+
| id | name   | price |
+----+--------+-------+
|  2 | Gadget | 19.99 |
|  3 | Gizmo  | 29.99 |
+----+--------+-------+
mysql> INSERT INTO products (name, price) VALUES ('Gear', 39.99);
Query OK, 1 row affected
```

### 4. REST API & Interactive Swagger UI (`curl`)

```bash
# Filter & project via PostgREST endpoints
$ curl "http://localhost:8080/rest/v1/products?price=lt.50&select=id,name,price"
[{"id":1,"name":"Widget","price":"9.99"},{"id":2,"name":"Gadget","price":"19.99"}, ...]

# Insert row
$ curl -X POST http://localhost:8080/rest/v1/products \
    -H 'Content-Type: application/json' \
    -d '{"name":"Gear 2","price":49.99}'

# Interactive Swagger / OpenAPI explorer
$ open http://localhost:8080/docs
```

## Unified Authentication Across PG, MySQL & Unix Sockets

- **Shared accounts & roles:** MySQL listeners (`--mysql`, `--mysql-socket`) authenticate against the exact same `AuthManager` accounts/passwords as PostgreSQL wire (`CREATE ROLE … LOGIN PASSWORD` or MySQL `CREATE USER 'u'@'%' IDENTIFIED BY '…'`).
- **MySQL plugin & transport security:** Uses `caching_sha2_password` (`mysql_native_password` is not offered). Passwords travel inside TLS (`--mysql-tls-cert` / `--mysql-tls-key`) or directly over Unix sockets (`0770` default mode); on plain TCP, clients encrypt with the server's RSA public key (`--get-server-public-key`, JDBC `allowPublicKeyRetrieval=true`). Plaintext TCP passwords are rejected, and wrong password / unknown user both return MySQL error `1045`. Under `--auth trust`, listeners ask for no credentials.
- **PostgreSQL Unix socket security:** `--pg-socket-dir` shares the TCP listener's `Arc<AuthManager>` and fails closed on missing/invalid passwords whenever `--auth` is enabled.
- **Admin control plane:** High-privilege operations (`SWITCHOVER`, `pg_promote()`, `SET NODE ALIAS`) require either the local admin Unix socket (`<data-dir>/.s.hdb.admin`, mode `0600`, role `postgres`) or TLS login as a superuser role (`42501` otherwise). See [Authentication Guide](authentication.md) and [MySQL Compatibility](../compatibility/mysql.md).
- **SQLite compatibility:** One-shot SQLite import plus `PRAGMA`, `sqlite_master`/`sqlite_schema`, `STRFTIME`, `JULIANDAY`, and `INSERT OR REPLACE` helpers ([SQLite Compatibility](../compatibility/sqlite.md)).
