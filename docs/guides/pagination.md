# Pagination — Constant-Time Performance Across Table Scales

In HeliosDB-Nano v5.0.0, all five standard SQL pagination patterns execute in flat `~17–26 µs` on the embedded path (`N = 10,000`, `page = 10`, p50 over 25 runs with distinct SQL text per query so the SQL-text result cache is bypassed).

## Does It Only Work Up to `9,000`, or at Any Depth?

`depth = 9,000` in the CI curve was only the deepest page tested in the 10,000-row unit harness ([`tests/pagination_depth_curve.rs`](../../tests/pagination_depth_curve.rs), capped at `10,000` rows to fit fast CI runs) — **it is NOT a `9K` cutoff**. On a live `1,000,000`-row persistent table (`events`), `ORDER BY id ASC LIMIT 4 OFFSET d` stays sub-millisecond across the entire million-row span (`0.881 ms` at `OFFSET 0` vs **`0.510 ms` at `OFFSET 999,990`**).

The engine selects among three scale regimes automatically:

| Query Pattern | Complexity & Constant-Time Cap | Behavior Beyond Cap / Recommendations |
|---|---|---|
| **Indexed single-column keyset** (`WHERE id > $1 ORDER BY id LIMIT k`, `WHERE col < $1`) | **Unbounded (`O(log N + k)` at any table size — `10M+` / `100M+` rows)** | Directly seeks the ART index boundary (`lower` / `upper`); independent of `N` and depth. Preferred default for multi-million-row feeds. |
| **PK / unordered `LIMIT … OFFSET`** (`ORDER BY pk_col LIMIT k OFFSET d`, unordered `LIMIT k OFFSET d`) | **`O(1)` slice seek up to `2,000,000` rows** (dense ART integer PK map) or `500,000` rows (SMFI live row-id slice) | Above `2,000,000` rows (`src/storage/art_index.rs` `dense_row_map` cap), `range_scan_row_ids_offset_limit` walks compact in-memory ART leaf `RowId`s without deserializing skipped RocksDB tuples. Switch to `WHERE id > $1` keyset past `2M` rows for strict `O(log N)`. |
| **Zero-DDL secondary sort `OFFSET` & tuple keyset** (`ORDER BY created_at DESC LIMIT k OFFSET d`, `WHERE (created_at, id) < ($1, $2)`) | **`O(1)` / `O(log N)` up to `250,000` rows** (SMFI `OrderPermSliceCache`, fixed integer columns `INT2`/`INT4`/`INT8`, unencrypted store) | Capped at `MAX_ORDER_PERM_ROWS = 250,000` in `src/storage/implicit_smfi.rs` (to bound RAM on unsorted tables) and bypassed under TDE encryption. Above `250K` rows (or with TDE ON), create a B-tree/ART index on the sort column and write `WHERE created_at <= $1 AND (created_at < $1 OR id < $2)` for unbounded `O(log N)` seeks. |

## Measured Latency (`v5.0.0` vs Pre-5.0, `depth = 0 .. 9,000`)

Measured via `cargo test --release --test pagination_depth_curve -- --ignored --nocapture` (full curve in [`perf/pagination_depth_curve.json`](../../perf/pagination_depth_curve.json)):

| Shape | Pre-5.0 `d=9000` | v5.0.0 `d=0` | v5.0.0 `d=9000` | v5.0.0 Growth | Speedup vs Pre-5.0 |
|---|---:|---:|---:|---:|---:|
| `OFFSET`, no `ORDER BY` | 1,254.90 µs (`115.22×`) | 19.12 µs | **21.67 µs** | **1.13× — flat** | **57.9×** |
| `OFFSET` + `ORDER BY id` | 4,812.22 µs (`132.50×`) | 19.03 µs | **17.47 µs** | **0.92× — flat** | **275.5×** |
| `OFFSET` + `ORDER BY created_at DESC` | 8,880.17 µs (`1.66×`) | 20.38 µs | **18.88 µs** | **0.93× — flat** | **470.3×** |
| keyset, `WHERE id > $1` | 34.52 µs (`0.89×`) | 22.80 µs | **22.07 µs** | **0.97× — flat** | **1.56×** |
| keyset, tuple `(created_at, id)` | 5,866.85 µs (`1.11×`) | 24.78 µs | **26.32 µs** | **1.06× — flat** | **222.9×** |

### Live `1,000,000`-Row Persistent Table Verification (Attached REPL)

On a persisted `1,000,000`-row `events` table (`id BIGINT PRIMARY KEY`):

- `SELECT COUNT(*) FROM events` -> `1,000,000` (`0.726 ms`)
- `ORDER BY id ASC LIMIT 4 OFFSET 0` -> `0.881 ms`
- `ORDER BY id ASC LIMIT 4 OFFSET 100000` -> `0.690 ms`
- `ORDER BY id ASC LIMIT 4 OFFSET 500000` -> `0.561 ms`
- `ORDER BY id ASC LIMIT 4 OFFSET 999990` -> **`0.510 ms`**
- `WHERE id > 999990 ORDER BY id ASC LIMIT 4` -> `0.812 ms`

## Recommended SQL Patterns & Pitfalls

```sql
-- 1. Keyset on an indexed column — unbounded O(log N) at any depth
SELECT id, created_at, subject
  FROM leads
 WHERE id < $1
 ORDER BY id DESC
 LIMIT 20;

-- 2. LIMIT / OFFSET over an ordered integer key (O(1) ART / SMFI rank seek)
SELECT id, created_at, subject
  FROM leads
 ORDER BY created_at DESC, id DESC
 LIMIT 20 OFFSET 100000;

-- 3. Row-constructor tuple keyset (SMFI O(log N) index-seek pushdown <= 250K rows)
SELECT id, created_at, subject
  FROM leads
 WHERE (created_at, id) < ($1, $2)
 ORDER BY created_at DESC, id DESC
 LIMIT 20;

-- 4. JOIN + pagination composes cleanly
SELECT l.id, l.subject, c.name AS company
  FROM leads l
  LEFT OUTER JOIN companies c ON l.company_id = c.id
 WHERE (l.created_at, l.id) < ($1, $2)
 ORDER BY l.created_at DESC, l.id DESC
 LIMIT 20;
```

**Pitfalls to avoid:**
1. **Always include a unique tie-breaker column** (typically `id`) at the end of `ORDER BY` and tuple keysets so rows with equal timestamps are never skipped or duplicated.
2. **Do not mix `ASC`/`DESC` directions** inside a row-constructor comparison `(col1, col2) < ($1, $2)`.
3. **Avoid nullable or floating-point sort keys:** a `NULL` inside a SQL row-constructor comparison evaluates to `UNKNOWN`, excluding `NULL` rows from every page (`NOT NULL` sort keys are strongly recommended).
4. **Complex unindexed `WHERE` filters** with sparse selectivity still require scanning candidate rows — index selective filter columns or combine SMFI-learned equality/range predicates with keyset cursors.
