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
| **SQL-text exports** (`dump --format sql`, REPL `\dump`) and dumps with `allow_plaintext = true` | Written unencrypted; protect the destination separately. Every other backup of an encrypted database is sealed (see [Backups and Their Key](#backups-and-their-key)), but while it is made, verified or restored its content is in the clear in a temporary file (`.heliodump-*.tmp`, mode 0600) beside it. A process that is killed leaves that file behind; the next sealed dump or restore in the same directory removes it once it is an hour old. Delete it yourself if you do not want to wait, and use a directory on an encrypted volume where this matters. |
| **Pre-encryption rows** | Enabling `[encryption]` seals *new* writes; previously stored plaintext rows remain readable as-is until rewritten. |
| **Physical replication link metadata** | Sealed values stay sealed in verbatim write groups (standbys must configure the same key), while RocksDB keys and tokens travel in the wire frames. Use TLS (`--replication-tls` / `--primary-tls`, mandatory for remote standbys by default). |

## Backups and Their Key

A backup of an encrypted database is sealed under a random key of its own. That key is stored in the backup's header, wrapped under the **key-encryption key that was configured when the backup was made**, with that key's fingerprint. So a backup needs exactly one key, and no part of the database it came from. (The database it was made from opens it without that key: the header also holds the backup's key wrapped under the data key of that time, and the database keeps its retired data keys.)

| Backup | Needs |
|---|---|
| `dump`, `BACKUP DATABASE` (logical), scheduled and shutdown dumps, incremental dumps, `dump_full` and the other library calls | the key-encryption key configured when it was made |
| `BACKUP DATABASE … WITH (format = 'physical')`, a standby's base copy | the same; the copy holds its own keyring, and `backup_manifest.json` names the fingerprint |
| Archived WAL segments | the key-encryption key configured when the segment was written |
| A backup made with `passphrase = '…'` | the passphrase only |

- **`ALTER SYSTEM ROTATE DATA KEY`** changes nothing for these backups. For backups of releases up to 5.5.0, see [below](#backups-made-by-releases-up-to-550).
- **`ALTER SYSTEM ROTATE KEY ENCRYPTION KEY`** changes the key new backups need. Backups already made still need the previous one anywhere but in their own database: **keep a retired key-encryption key as long as you keep a backup or an archived segment made under it.** The first key a database was created with is also its first data key. If that key may be known to others, run `ALTER SYSTEM ROTATE DATA KEY` as well: until then it still opens the stored values and new backups.
- `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO PASSPHRASE '…'` is refused. The configuration cannot name a passphrase as `key_source`, so neither the database nor its backups could be opened again. Use `TO FILE` or `TO ENV`.
- A rotation that reports an error has changed nothing: the previous key is still the one in use.
- Restoring with another key fails before the target is created or changed, and names both keys: `this backup needs the key-encryption key with fingerprint 1f2e…; the configured one is 9a8b…`. The fingerprint of the key in use is in `SELECT kek_fingerprint FROM hdb_encryption_status`.
- To bring a backup made under a retired key into another database under the new one, restore it offline with a configuration that names the retired key, then start the restored directory with that configuration and run `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY TO FILE '<new key>'`.
- A physical backup is restored into a directory that holds no database; `restore` refuses any other target.
- `dump` checks that the file opens with the database's key before it reports success. `heliosdb-nano dump verify <file> --config <config.toml>` checks a sealed file in full.
- After a key-encryption key rotation, name the new key in the configuration before the next start. `RESTORE DATABASE` in a server that has not been restarted since still reads the key file it was started with, so remove that file only after the restart.

### Backups made by releases up to 5.5.0

Those releases sealed a backup under the active *data* key. Until the first `ALTER SYSTEM ROTATE DATA KEY`, that is the key the database was created with, and the backup opens with that key, also when the key-encryption key has been rotated since. **After a data key rotation it is a random key that exists only in the keyring of the database's own directory.** In both cases the key configured now does not open the backup, although `dump` reported success. After upgrading:

1. If a key of the database was ever rotated, make a new backup now.
2. Do not delete the source directory while you need one of the older backups. It is the only place that holds their key. Releases up to 5.5.0 also erase that key there when the data key is rotated again and re-encryption finishes, and then nothing opens the backup any more. This release keeps retired data keys, so **upgrade before you run `ALTER SYSTEM ROTATE DATA KEY` again**. Keys that an older release has already erased do not come back.
3. To restore such a backup, stop the source database and name its directory:

   ```bash
   heliosdb-nano restore --input old.heliodump --target ./restored \
       --config heliosdb.toml --source-data-dir ./mydata
   ```

   `--config` names the key that opens the source directory. `dump verify` takes the same two options. Restoring into the source database itself needs no `--source-data-dir`: every data key of the target is tried. The option is for a dump file restored offline; it is refused with `--connection` and for a physical backup, which holds its own keyring.

WAL segments archived by those releases after a data key rotation open with the keyring of a standby that already has that data key. Any other standby needs a new base copy.

Releases up to 5.5.0 do not read the new backups; they refuse them with `Unsupported sealed backup key mode 3` and change nothing.

## Wrong-Key Sentinel & Key Rotation Bounds

- **Sealed sentinel check:** A cryptographic sentinel is sealed at first database initialization and strictly verified on every open. Opening an encrypted store with the wrong key — or with `[encryption] enabled = false` — fails immediately before exposing unreadable bytes or corrupting data. Pre-existing databases without a sentinel acquire one only after the key successfully opens existing rows.
- **Online key rotation:** `ALTER SYSTEM ROTATE DATA KEY` activates a new random data key and re-encrypts stored values in the background; `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY [FROM <source>] TO <source>` re-wraps the data keys under a new configured key without rewriting data. `hdb_encryption_status` shows the keys, their use and the progress.
