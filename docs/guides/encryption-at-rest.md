# Encryption at Rest (AES-256-GCM TDE & FIPS 140-3)

Transparent data encryption (TDE) at rest is **explicitly opt-in by security design** (like PostgreSQL, MySQL, and Oracle TDE, HeliosDB-Nano never ships a default or hardcoded encryption key — operators supply their own 256-bit key with fail-closed wrong-key sentinel refusal). Enable it via `heliosdb.toml`:

```toml
[encryption]
enabled = true
algorithm = "Aes256Gcm"

[encryption.key_source]
Environment = "HELIOSDB_ENCRYPTION_KEY"
```

Pass the hex key via environment when starting the server or REPL (`--server-config tde.toml`), and choose either the default `ring-crypto` provider or the optional FIPS 140-3 build (`AWS-LC FIPS Cert #4816`):

```bash
# FIPS 140-3 build (swap ring-crypto for AWS-LC FIPS + SHA-256 + PBKDF2)
cargo build --release --no-default-features \
  --features "fips,encryption,vector-search,vector-persist,ha-tier1"
```

## What Is Encrypted

Every row image written through SQL, PostgreSQL/MySQL wire protocols, HTTP/REST, or the Rust embedded library is sealed with AES-256-GCM:

- Live table rows and MVCC version history records
- Row-id counters and logical WAL entries carrying row writes
- Branch row overlays and materialized-view delta records
- Database catalog entries (table schemas, index definitions, sequences, roles, ACLs) and durable index snapshots
- Applies uniformly across autocommit, batch/`COPY`, explicit/session transactions, WAL replay, `RENAME TABLE`, and `MERGE BRANCH`

## HNSW Snapshot Behavior Under Encryption

For the default in-process HNSW vector path, plaintext `.hnsw` snapshot dumps are **never written** on an encrypted store. Each HNSW index is rebuilt from its sealed table rows on every database open (logged at `INFO` with row count and duration).

If an unencrypted directory is later opened with encryption enabled, stale files in `<data_dir>/hnsw_snapshots/` are unlinked on first encrypted open — unlinked, not securely shredded — so underlying disk blocks on storage that held prior unencrypted vectors should be wiped separately.

## What Is NOT Encrypted (Security Scope & Limitations)

Read this matrix before relying solely on database-level TDE:

| Unencrypted Surface | Impact & Mitigation |
|---|---|
| **RocksDB keys** | Table names, column names, row IDs, timestamps, and branch IDs appear in clear keys; only *values* are sealed. |
| **Non-default `STORAGE` column sidecars** (`col:`, `colz:`, `colp:`, `dict:`, `cas:`) | Columns declared `STORAGE COLUMNAR`, `DICTIONARY`, or `CONTENT_ADDRESSED` store sidecar payloads in the clear. When `time_travel` is ON (default), the sealed version entry still holds the value; with `time_travel` OFF there is no sealed copy. |
| **Persistent HNSW / PQ graph records** (`__vidx:` metadata, adjacency, vector, and PQ-code keys) | Primary `row_image:` payloads are sealed, but persistent vector graph values remain unsealed. Use filesystem/volume encryption alongside TDE when using persistent PQ indexes. |
| **Backup dumps** (`[dump]`, `--dump-on-shutdown`, `--dump-schedule`) | Written unencrypted; encrypt/protect the backup destination separately. |
| **Pre-encryption rows** | Enabling `[encryption]` seals *new* writes; previously stored plaintext rows remain readable as-is until rewritten. |
| **Physical replication link metadata** | Sealed values stay sealed in verbatim write groups (standbys must configure the same key), while RocksDB keys and tokens travel in the wire frames. Use TLS (`--replication-tls` / `--primary-tls`, mandatory for remote standbys by default). |

## Wrong-Key Sentinel & Key Rotation Bounds

- **Sealed sentinel check:** A cryptographic sentinel is sealed at first database initialization and strictly verified on every open. Opening an encrypted store with the wrong key — or with `[encryption] enabled = false` — fails immediately before exposing unreadable bytes or corrupting data. Pre-existing databases without a sentinel acquire one only after the key successfully opens existing rows.
- **No online key rotation yet:** Random 96-bit GCM nonces are generated under a single static key. Per NIST SP 800-38D, bound invocations under one static key well below `2^32` writes (or rotate via logical dump/restore into a freshly keyed directory).
