//! ALTER TABLE … RENAME TO regression: renaming a populated table must move
//! every row in a single batched `RocksDB` write — no per-row WAL fsync, no
//! per-row re-encryption — and be correct: rows visible under the new name,
//! old name gone, row-counter carried over so new inserts don't collide.
//!
//! Root cause of the original hang: the move looped `storage.put()` +
//! `storage.delete()` per row, and every delete appends a logical-WAL entry
//! with a synchronous fdatasync — a 50k-row RENAME was ~50k fsyncs (15+ min,
//! non-cancellable, monopolized the WAL writer). Found by the 2026-07-04
//! baseline bench run; same family as the c478286 DROP-TABLE stall.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::storage::index_snapshot::{VectorGraphSidecar, VEC_SNAPSHOT_PREFIX};
use heliosdb_nano::{EmbeddedDatabase, Value, ROWS_OF_RENAMED_TABLE_MARKER};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

fn count(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap();
    match &rows[0].values[0] {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected integer count, got {other:?}"),
    }
}

#[test]
fn rename_populated_table_is_correct() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE ren_src (id int primary key, v text)").unwrap();
    let vals: String = (1..=500).map(|i| format!("({i},'v{i}')")).collect::<Vec<_>>().join(",");
    db.execute(&format!("INSERT INTO ren_src VALUES {vals}")).unwrap();
    db.execute("CREATE INDEX ren_src_v ON ren_src(v)").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM ren_src"), 500);

    db.execute("ALTER TABLE ren_src RENAME TO ren_dst").unwrap();

    // All rows visible under the new name; point reads work.
    assert_eq!(count(&db, "SELECT count(*) FROM ren_dst"), 500);
    assert_eq!(count(&db, "SELECT count(*) FROM ren_dst WHERE id = 250"), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM ren_dst WHERE v = 'v499'"), 1);

    // Old name is gone.
    assert!(db.query("SELECT count(*) FROM ren_src", &[]).is_err());

    // Row counter moved with the table: fresh inserts must not collide.
    db.execute("INSERT INTO ren_dst VALUES (501, 'fresh')").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM ren_dst"), 501);

    // Old name reusable.
    db.execute("CREATE TABLE ren_src (id int primary key)").unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM ren_src"), 0);
}

#[test]
fn rename_populated_table_on_disk_is_not_per_row_fsync() {
    // Timing canary on a real (disk-backed) data dir. The batched rename is
    // O(ms); the per-row-fsync path was ≥2 WAL appends × 3k rows — minutes on
    // any disk. The generous bound keeps slow CI honest while still failing
    // decisively if per-row fsyncs come back.
    let temp = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    db.execute("CREATE TABLE ren_disk (id int primary key, v text)")
        .unwrap();
    for chunk in (1..=3000).collect::<Vec<i64>>().chunks(500) {
        let vals: String = chunk
            .iter()
            .map(|i| format!("({i},'v{i}')"))
            .collect::<Vec<_>>()
            .join(",");
        db.execute(&format!("INSERT INTO ren_disk VALUES {vals}")).unwrap();
    }
    assert_eq!(count(&db, "SELECT count(*) FROM ren_disk"), 3000);

    let start = std::time::Instant::now();
    db.execute("ALTER TABLE ren_disk RENAME TO ren_disk2").unwrap();
    let elapsed = start.elapsed();

    assert_eq!(count(&db, "SELECT count(*) FROM ren_disk2"), 3000);
    assert!(
        elapsed < std::time::Duration::from_secs(20),
        "RENAME of 3k rows took {elapsed:?} — per-row WAL fsync is back"
    );
}

#[test]
fn rename_survives_reopen() {
    // The rename batch must be durable in the data dir: reopen and verify.
    let temp = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        db.execute("CREATE TABLE ren_p (id int primary key, v text)").unwrap();
        db.execute("INSERT INTO ren_p VALUES (1,'a'),(2,'b'),(3,'c')").unwrap();
        db.execute("ALTER TABLE ren_p RENAME TO ren_q").unwrap();
        assert_eq!(count(&db, "SELECT count(*) FROM ren_q"), 3);
    }
    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        assert_eq!(count(&db, "SELECT count(*) FROM ren_q"), 3);
        assert!(db.query("SELECT count(*) FROM ren_p", &[]).is_err());
        db.execute("INSERT INTO ren_q VALUES (4,'d')").unwrap();
        assert_eq!(count(&db, "SELECT count(*) FROM ren_q"), 4);
    }
}

// ---------------------------------------------------------------------------
// Every index follows its table
// ---------------------------------------------------------------------------
//
// `ALTER TABLE live RENAME TO old; ALTER TABLE fresh RENAME TO live;` gave `live` the
// HNSW index of `old`: a search found the rows of the wrong table, and said nothing. The
// tables below hold different rows under the same ids, and every answer is compared with
// what the test knows of the rows, never with an earlier answer.

const DIM: usize = 16;
/// Enough rows for the planner to take the HNSW index: a small table is scanned.
const INDEXED: i64 = 1100;

#[derive(Clone, PartialEq, Debug)]
struct Row {
    grp: i64,
    code: String,
    note: String,
    v: Vec<f32>,
}

/// What a table must answer: its rows by primary key.
type Rows = BTreeMap<i64, Row>;

/// splitmix64: the same rows in every run.
fn random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn vector(seed: u64) -> Vec<f32> {
    let mut state = seed;
    (0..DIM)
        .map(|_| f32::from(u16::try_from(random(&mut state) % 2001).unwrap()) / 1000.0 - 1.0)
        .collect()
}

fn literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x:.3}")).collect();
    format!("'[{}]'", parts.join(","))
}

fn row(tag: &str, id: i64) -> Row {
    let seed = tag
        .bytes()
        .fold(id.cast_unsigned(), |h, b| h.wrapping_mul(1_000_003) ^ u64::from(b));
    let grp = (id * 7 + i64::try_from(tag.len()).unwrap()) % 41;
    Row {
        grp,
        code: format!("{tag}{id}"),
        note: format!("Note {tag} {}", id % 23),
        v: vector(seed),
    }
}

fn int(value: &Value) -> i64 {
    match value {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected an integer, got {other:?}"),
    }
}

fn run(db: &EmbeddedDatabase, sql: &str) {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("{}: {e}", &sql[..sql.len().min(120)]));
}

/// The first column of the answer, sorted.
fn ids(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    let rows = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{}: {e}", &sql[..sql.len().min(120)]));
    let mut ids: Vec<i64> = rows.iter().map(|r| int(&r.values[0])).collect();
    ids.sort_unstable();
    ids
}

fn insert(db: &EmbeddedDatabase, table: &str, rows: &mut Rows, new: impl IntoIterator<Item = (i64, Row)>) {
    let new: Vec<(i64, Row)> = new.into_iter().collect();
    for chunk in new.chunks(250) {
        let values: Vec<String> = chunk
            .iter()
            .map(|(id, r)| format!("({id},{},'{}','{}',{})", r.grp, r.code, r.note, literal(&r.v)))
            .collect();
        run(db, &format!("INSERT INTO {table} VALUES {}", values.join(",")));
    }
    rows.extend(new);
}

fn columns() -> &'static str {
    "(id BIGINT PRIMARY KEY, grp INT, code TEXT UNIQUE, note TEXT, v VECTOR(16))"
}

fn index_names(tag: &str) -> Vec<String> {
    ["grp", "two", "low", "h"]
        .iter()
        .map(|kind| format!("{tag}_{kind}"))
        .collect()
}

fn create_indexes(db: &EmbeddedDatabase, table: &str, tag: &str) {
    run(db, &format!("CREATE INDEX {tag}_grp ON {table} (grp)"));
    run(db, &format!("CREATE INDEX {tag}_two ON {table} (grp, code)"));
    run(db, &format!("CREATE INDEX {tag}_low ON {table} (lower(note))"));
    run(
        db,
        &format!("CREATE INDEX {tag}_h ON {table} USING hnsw (v vector_l2_ops)"),
    );
}

/// Table `tag` with `count` rows and an index of every kind, named after the tag.
fn make(db: &EmbeddedDatabase, tag: &str, count: i64) -> Rows {
    run(db, &format!("CREATE TABLE {tag} {}", columns()));
    let mut rows = Rows::new();
    insert(db, tag, &mut rows, (1..=count).map(|id| (id, row(tag, id))));
    create_indexes(db, tag, tag);
    rows
}

fn nearest(rows: &Rows, to: &[f32], k: usize) -> Vec<i64> {
    let distance = |v: &[f32]| -> f32 { v.iter().zip(to).map(|(a, b)| (a - b) * (a - b)).sum() };
    let mut by_distance: Vec<(f32, i64)> = rows.iter().map(|(id, r)| (distance(&r.v), *id)).collect();
    by_distance.sort_by(|a, b| a.partial_cmp(b).unwrap());
    by_distance.into_iter().take(k).map(|(_, id)| id).collect()
}

/// The share of the ten nearest rows a search finds, over some queries.
fn recall(db: &EmbeddedDatabase, table: &str, rows: &Rows) -> f64 {
    let (mut hits, mut wanted) = (0usize, 0usize);
    for q in 0..12u64 {
        let to = vector(q.wrapping_mul(7919) ^ 0xABCD);
        let right = nearest(rows, &to, 10);
        let found = ids(
            db,
            &format!("SELECT id FROM {table} ORDER BY v <-> {} LIMIT 10", literal(&to)),
        );
        wanted += right.len();
        hits += right.iter().filter(|id| found.contains(id)).count();
    }
    if wanted == 0 {
        1.0
    } else {
        f64::from(u32::try_from(hits).unwrap()) / f64::from(u32::try_from(wanted).unwrap())
    }
}

/// `table` answers for `rows` and nothing else, by every access path; `tag` names the
/// indexes it was made with.
fn check(db: &EmbeddedDatabase, table: &str, tag: &str, rows: &Rows, at: &str) {
    let bare = table.rsplit('.').next().unwrap();
    assert_eq!(
        count(db, &format!("SELECT count(*) FROM {table}")),
        i64::try_from(rows.len()).unwrap(),
        "{at}: {table} count"
    );
    let all: Vec<i64> = rows.keys().copied().collect();
    assert_eq!(
        ids(db, &format!("SELECT id FROM {table} WHERE grp >= 0")),
        all,
        "{at}: {table} scan"
    );

    let step = (rows.len() / 9).max(1);
    for (id, r) in rows.iter().step_by(step) {
        let found = db
            .query(&format!("SELECT code, grp, v FROM {table} WHERE id = {id}"), &[])
            .unwrap();
        assert_eq!(found.len(), 1, "{at}: {table} by primary key {id}");
        assert_eq!(
            found[0].values[0],
            Value::String(r.code.clone()),
            "{at}: {table} row {id}"
        );
        assert_eq!(
            ids(db, &format!("SELECT id FROM {table} WHERE code = '{}'", r.code)),
            [*id],
            "{at}: {table} by unique column"
        );
        assert_eq!(
            ids(
                db,
                &format!("SELECT id FROM {table} WHERE grp = {} AND code = '{}'", r.grp, r.code)
            ),
            [*id],
            "{at}: {table} by two columns"
        );
        let of_group: Vec<i64> = rows.iter().filter(|(_, o)| o.grp == r.grp).map(|(id, _)| *id).collect();
        assert_eq!(
            ids(db, &format!("SELECT id FROM {table} WHERE grp = {}", r.grp)),
            of_group,
            "{at}: {table} by secondary index"
        );
        let of_note: Vec<i64> = rows
            .iter()
            .filter(|(_, o)| o.note == r.note)
            .map(|(id, _)| *id)
            .collect();
        assert_eq!(
            ids(
                db,
                &format!("SELECT id FROM {table} WHERE lower(note) = '{}'", r.note.to_lowercase())
            ),
            of_note,
            "{at}: {table} by expression"
        );
        assert!(
            db.execute(&format!("INSERT INTO {table} (id, code) VALUES ({id}, 'another code')"))
                .is_err(),
            "{at}: {table} took primary key {id} twice"
        );
        assert!(
            db.execute(&format!("INSERT INTO {table} (id, code) VALUES (-1, '{}')", r.code))
                .is_err(),
            "{at}: {table} took code {} twice",
            r.code
        );
    }
    let missing = ids(db, &format!("SELECT id FROM {table} WHERE id = 987654"));
    assert!(missing.is_empty(), "expected empty: {missing:?}");

    let found = recall(db, table, rows);
    assert!(found >= 0.9, "{at}: {table} finds {found:.2} of its nearest rows");

    let listed = db
        .query(
            &format!("SELECT indexname FROM pg_indexes WHERE tablename = '{bare}'"),
            &[],
        )
        .unwrap();
    for name in index_names(tag) {
        assert!(
            listed.iter().any(|r| r.values[0] == Value::String(name.clone())),
            "{at}: pg_indexes does not list {name} for {table}: {listed:?}"
        );
    }
}

/// Inserts, updates and deletes that every index of `table` has to follow.
fn write(db: &EmbeddedDatabase, table: &str, rows: &mut Rows, salt: &str) {
    let next = rows.keys().next_back().map_or(1, |id| id + 1);
    insert(db, table, rows, (next..next + 130).map(|id| (id, row(salt, id))));
    let to_update: Vec<i64> = rows.keys().copied().step_by(29).collect();
    for id in to_update {
        let changed = row(&format!("{salt}u"), id);
        run(
            db,
            &format!(
                "UPDATE {table} SET grp = {}, code = '{}', note = '{}', v = {} WHERE id = {id}",
                changed.grp,
                changed.code,
                changed.note,
                literal(&changed.v)
            ),
        );
        rows.insert(id, changed);
    }
    let gone: Vec<i64> = rows.keys().copied().skip(3).step_by(17).collect();
    let list: Vec<String> = gone.iter().map(i64::to_string).collect();
    run(db, &format!("DELETE FROM {table} WHERE id IN ({})", list.join(",")));
    for id in gone {
        rows.remove(&id);
    }
}

/// The statements one by one, or as one transaction.
fn renames(db: &EmbeddedDatabase, in_transaction: bool, statements: &[&str]) {
    if in_transaction {
        run(db, "BEGIN");
    }
    for sql in statements {
        run(db, sql);
    }
    if in_transaction {
        run(db, "COMMIT");
    }
}

const SWAP: [&str; 2] = ["ALTER TABLE live RENAME TO old", "ALTER TABLE fresh RENAME TO live"];

#[test]
fn swapped_tables_keep_their_own_indexes() {
    for in_transaction in [false, true] {
        let at = |what: &str| format!("in a transaction: {in_transaction}, {what}");
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let mut live = make(&db, "live", INDEXED);
        let mut fresh = make(&db, "fresh", INDEXED + 200);
        check(&db, "live", "live", &live, &at("before"));
        renames(&db, in_transaction, &SWAP);
        check(&db, "live", "fresh", &fresh, &at("after the swap"));
        check(&db, "old", "live", &live, &at("after the swap"));

        write(&db, "live", &mut fresh, "w");
        write(&db, "old", &mut live, "x");
        check(&db, "live", "fresh", &fresh, &at("after writes"));
        check(&db, "old", "live", &live, &at("after writes"));

        // The freed name, and a drop: neither may touch another table's index.
        let next = make(&db, "fresh2", 50);
        run(&db, "ALTER TABLE fresh2 RENAME TO fresh");
        check(&db, "fresh", "fresh2", &next, &at("a new table on the freed name"));
        run(&db, "DROP TABLE old");
        check(&db, "live", "fresh", &fresh, &at("after the drop"));
        renames(
            &db,
            in_transaction,
            &["ALTER TABLE live RENAME TO old", "ALTER TABLE old RENAME TO live"],
        );
        write(&db, "live", &mut fresh, "y");
        check(&db, "live", "fresh", &fresh, &at("there and back"));
    }
}

#[test]
fn three_tables_in_a_ring_and_a_table_renamed_back() {
    for in_transaction in [false, true] {
        let at = format!("in a transaction: {in_transaction}");
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let (mut a, mut b, mut c) = (
            make(&db, "a", INDEXED),
            make(&db, "b", INDEXED + 50),
            make(&db, "c", 90),
        );
        renames(
            &db,
            in_transaction,
            &[
                "ALTER TABLE a RENAME TO spare",
                "ALTER TABLE b RENAME TO a",
                "ALTER TABLE c RENAME TO b",
                "ALTER TABLE spare RENAME TO c",
            ],
        );
        check(&db, "a", "b", &b, &at);
        check(&db, "b", "c", &c, &at);
        check(&db, "c", "a", &a, &at);
        write(&db, "a", &mut b, "w");
        write(&db, "b", &mut c, "w");
        write(&db, "c", &mut a, "w");
        check(&db, "a", "b", &b, &at);
        check(&db, "b", "c", &c, &at);
        check(&db, "c", "a", &a, &at);
        assert!(db.query("SELECT count(*) FROM spare", &[]).is_err());
    }

    // Back under its own name a table is readable and writable in the transaction.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let mut a = make(&db, "a", INDEXED);
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE a RENAME TO b");
    run(&db, "ALTER TABLE b RENAME TO a");
    assert_eq!(count(&db, "SELECT count(*) FROM a"), INDEXED);
    write(&db, "a", &mut a, "w");
    run(&db, "COMMIT");
    check(&db, "a", "a", &a, "back in the transaction, then written");
}

#[test]
fn a_rename_that_is_rolled_back_changes_nothing() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let mut live = make(&db, "live", INDEXED);
    let mut fresh = make(&db, "fresh", INDEXED + 100);
    run(&db, "BEGIN");
    for sql in SWAP {
        run(&db, sql);
    }
    run(&db, "ROLLBACK");
    check(&db, "live", "live", &live, "after ROLLBACK");
    check(&db, "fresh", "fresh", &fresh, "after ROLLBACK");
    assert!(db.query("SELECT count(*) FROM old", &[]).is_err());
    // An insert after it used to start at the first row id again and overwrite rows.
    write(&db, "live", &mut live, "w");
    write(&db, "fresh", &mut fresh, "w");
    check(&db, "live", "live", &live, "written after ROLLBACK");
    check(&db, "fresh", "fresh", &fresh, "written after ROLLBACK");

    run(&db, "BEGIN");
    run(&db, "SAVEPOINT before");
    for sql in SWAP {
        run(&db, sql);
    }
    run(&db, "ROLLBACK TO SAVEPOINT before");
    write(&db, "live", &mut live, "v");
    run(&db, "ALTER TABLE fresh RENAME TO other");
    run(&db, "COMMIT");
    check(&db, "live", "live", &live, "after ROLLBACK TO");
    check(&db, "other", "fresh", &fresh, "after ROLLBACK TO");
}

#[test]
fn set_schema_takes_the_indexes_along() {
    for in_transaction in [false, true] {
        let at = format!("in a transaction: {in_transaction}");
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(&db, "CREATE SCHEMA s2");
        let mut t = make(&db, "t", INDEXED);
        renames(&db, in_transaction, &["ALTER TABLE t SET SCHEMA s2"]);
        check(&db, "s2.t", "t", &t, &at);
        write(&db, "s2.t", &mut t, "w");
        check(&db, "s2.t", "t", &t, &at);
        let other = make(&db, "t_new", INDEXED);
        renames(&db, in_transaction, &["ALTER TABLE t_new RENAME TO t"]);
        assert_eq!(
            count(&db, "SELECT count(*) FROM t"),
            i64::try_from(other.len()).unwrap()
        );
        assert!(
            recall(&db, "t", &other) >= 0.9 && recall(&db, "s2.t", &t) >= 0.9,
            "{at}"
        );
    }
}

/// `DROP`, `CREATE` and a rename that meet on one name in one transaction.
#[test]
fn one_transaction_drops_creates_and_renames_on_the_same_name() {
    // The usual end of a rebuild: the old table goes, the new one takes its name.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    make(&db, "t", INDEXED);
    let mut built = make(&db, "t_build", INDEXED + 60);
    renames(&db, true, &["DROP TABLE t", "ALTER TABLE t_build RENAME TO t"]);
    check(&db, "t", "t_build", &built, "drop, then rename");
    write(&db, "t", &mut built, "w");
    check(&db, "t", "t_build", &built, "drop, then rename");

    // The renamed table is dropped: its rows go, those of the other one stay.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    make(&db, "live", 300);
    let fresh = make(&db, "fresh", INDEXED);
    renames(&db, true, &[SWAP[0], SWAP[1], "DROP TABLE old"]);
    check(&db, "live", "fresh", &fresh, "swap and drop");
    let old = make(&db, "old", 20);
    check(&db, "old", "old", &old, "nothing of the dropped table is left");
    let again = make(&db, "fresh_b", 20);
    run(&db, "ALTER TABLE fresh_b RENAME TO fresh");
    check(&db, "fresh", "fresh_b", &again, "nothing under the name the table left");

    // The one that took the name is dropped, and the first comes back.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let live = make(&db, "live", INDEXED);
    make(&db, "fresh", 200);
    renames(
        &db,
        true,
        &[SWAP[0], SWAP[1], "DROP TABLE live", "ALTER TABLE old RENAME TO live"],
    );
    check(&db, "live", "live", &live, "swap, drop, rename back");
    assert!(db.query("SELECT count(*) FROM fresh", &[]).is_err());

    // A table created on the freed name, filled in the same transaction.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let mut old = make(&db, "live", INDEXED);
    let mut new = Rows::new();
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE live RENAME TO old");
    run(&db, &format!("CREATE TABLE live {}", columns()));
    insert(&db, "live", &mut new, (1..=INDEXED).map(|id| (id, row("new", id))));
    assert_eq!(count(&db, "SELECT count(*) FROM live"), INDEXED);
    assert_eq!(ids(&db, "SELECT id FROM live WHERE id = 7"), [7]);
    run(&db, "COMMIT");
    create_indexes(&db, "live", "new");
    check(&db, "live", "new", &new, "created on the freed name");
    check(&db, "old", "live", &old, "created on the freed name");
    write(&db, "live", &mut new, "w");
    write(&db, "old", &mut old, "w");
    check(&db, "live", "new", &new, "created on the freed name, written");
    check(&db, "old", "live", &old, "created on the freed name, written");

    // A table the transaction itself created, twice under one name.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    make(&db, "t", 40);
    let (mut first, mut second) = (Rows::new(), Rows::new());
    run(&db, "BEGIN");
    run(&db, "DROP TABLE t");
    run(&db, &format!("CREATE TABLE c {}", columns()));
    run(&db, "ALTER TABLE c RENAME TO t");
    run(&db, &format!("CREATE TABLE c {}", columns()));
    insert(&db, "t", &mut first, (1..=30).map(|id| (id, row("first", id))));
    insert(&db, "c", &mut second, (1..=25).map(|id| (id, row("second", id))));
    assert!(db
        .execute("INSERT INTO t (id, code) VALUES (31, 'x'), (5, 'y')")
        .is_err());
    run(&db, "ROLLBACK");
    assert_eq!(count(&db, "SELECT count(*) FROM t"), 40);
    (first, second) = (Rows::new(), Rows::new());
    run(&db, "BEGIN");
    run(&db, "DROP TABLE t");
    run(&db, &format!("CREATE TABLE c {}", columns()));
    run(&db, "ALTER TABLE c RENAME TO t");
    run(&db, &format!("CREATE TABLE c {}", columns()));
    insert(&db, "t", &mut first, (1..=30).map(|id| (id, row("first", id))));
    insert(&db, "c", &mut second, (1..=25).map(|id| (id, row("second", id))));
    assert_eq!(ids(&db, "SELECT id FROM t WHERE code = 'first9'"), [9]);
    run(&db, "COMMIT");
    create_indexes(&db, "t", "first");
    create_indexes(&db, "c", "second");
    check(&db, "t", "first", &first, "created, then renamed");
    check(&db, "c", "second", &second, "created, then renamed");
}

/// Until the commit a renamed table's rows are where they were, under the old name. A
/// statement that would look for them under the new one says so: it used to find none.
#[test]
fn rows_of_a_table_renamed_in_the_transaction_are_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let live = make(&db, "live", INDEXED);
    let fresh = make(&db, "fresh", INDEXED + 30);
    run(&db, "CREATE TABLE elsewhere (id BIGINT PRIMARY KEY, code TEXT)");
    let near = format!("SELECT id FROM live ORDER BY v <-> {} LIMIT 3", literal(&vector(5)));
    for (table, sql) in [
        ("live", "SELECT count(*) FROM live"),
        ("live", "SELECT max(id) FROM live"),
        ("live", "SELECT code FROM live WHERE id = 5"),
        ("old", "SELECT code FROM old WHERE id = 5"),
        ("old", "SELECT id FROM old WHERE grp = 3"),
        ("live", near.as_str()),
        ("live", "SELECT id FROM live WHERE id = 5 FOR UPDATE"),
        ("live", "SELECT id FROM elsewhere WHERE id IN (SELECT id FROM live)"),
        ("old", "SELECT e.id FROM elsewhere e JOIN old o ON o.id = e.id"),
        ("live", "INSERT INTO live (id, code) VALUES (90001, 'n')"),
        ("live", "INSERT INTO elsewhere SELECT id, code FROM live"),
        ("live", "UPDATE live SET grp = 1 WHERE id = 5"),
        ("old", "DELETE FROM old WHERE id = 5"),
        ("old", "DELETE FROM old"),
        ("live", "TRUNCATE live"),
        ("live", "CREATE INDEX another ON live (note)"),
        ("live", "CREATE INDEX another_h ON live USING hnsw (v vector_l2_ops)"),
        ("live", "ALTER TABLE live DROP COLUMN note"),
        ("live", "ALTER TABLE live ALTER COLUMN grp TYPE BIGINT"),
        ("live", "ALTER TABLE live ADD CONSTRAINT one_note UNIQUE (note)"),
        ("live", "ALTER TABLE live ALTER COLUMN code SET NOT NULL"),
    ] {
        run(&db, "BEGIN");
        for swap in SWAP {
            run(&db, swap);
        }
        let outcome = if sql.starts_with("SELECT") {
            db.query(sql, &[]).map(|rows| rows.len() as u64)
        } else {
            db.execute(sql)
        };
        let message = match outcome {
            Ok(n) => panic!("`{sql}` in the renaming transaction answered {n}"),
            Err(e) => e.to_string(),
        };
        assert!(
            message.contains(ROWS_OF_RENAMED_TABLE_MARKER) && message.contains(&format!("\"{table}\"")),
            "{sql}: {message}"
        );
        run(&db, "ROLLBACK");
    }
    check(&db, "live", "live", &live, "after the refusals");
    check(&db, "fresh", "fresh", &fresh, "after the refusals");

    // What needs the table's definition alone goes on.
    run(&db, "BEGIN");
    for sql in SWAP {
        run(&db, sql);
    }
    run(&db, "ALTER TABLE live ADD COLUMN extra INT DEFAULT 7");
    run(&db, "ALTER TABLE live RENAME COLUMN code TO label");
    run(&db, "ALTER TABLE live ALTER COLUMN grp SET DEFAULT 4");
    run(&db, "COMMIT");
    assert_eq!(count(&db, "SELECT count(*) FROM live WHERE extra = 7"), INDEXED + 30);
    assert_eq!(ids(&db, "SELECT id FROM live WHERE label = 'fresh9'"), [9]);
    assert!(
        db.execute("INSERT INTO live (id, label) VALUES (90001, 'fresh9')")
            .is_err(),
        "the renamed column is still unique"
    );
    run(&db, "INSERT INTO live (id, label) VALUES (90001, 'other')");
    assert_eq!(count(&db, "SELECT grp + extra FROM live WHERE id = 90001"), 11);
    assert!(recall(&db, "live", &fresh) >= 0.9);
}

/// SERIAL ids come from the table's row counter, which has to go with the table.
#[test]
fn generated_ids_go_on_where_each_table_stopped() {
    for in_transaction in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for (table, n) in [("live", 10), ("fresh", 3)] {
            run(&db, &format!("CREATE TABLE {table} (id SERIAL PRIMARY KEY, x INT)"));
            for x in 0..n {
                run(&db, &format!("INSERT INTO {table} (x) VALUES ({x})"));
            }
        }
        renames(&db, in_transaction, &SWAP);
        run(&db, "INSERT INTO live (x) VALUES (100), (101)");
        run(&db, "INSERT INTO old (x) VALUES (100)");
        assert_eq!(
            ids(&db, "SELECT id FROM live"),
            [1, 2, 3, 4, 5],
            "in a transaction: {in_transaction}"
        );
        assert_eq!(
            ids(&db, "SELECT id FROM old"),
            (1..=11).collect::<Vec<i64>>(),
            "in a transaction: {in_transaction}"
        );
    }
}

/// Dictionaries and columnar batches are kept by table and column name, beside the rows.
#[test]
fn column_storage_goes_with_its_table() {
    for in_transaction in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for (table, n) in [("live", 200i64), ("fresh", 340)] {
            run(
                &db,
                &format!(
                    "CREATE TABLE {table} (id INT PRIMARY KEY, n BIGINT STORAGE COLUMNAR, d TEXT STORAGE DICTIONARY)"
                ),
            );
            let values: Vec<String> = (1..=n)
                .map(|id| format!("({id},{},'{table}{}')", id * n, id % 5))
                .collect();
            run(&db, &format!("INSERT INTO {table} VALUES {}", values.join(",")));
        }
        renames(&db, in_transaction, &SWAP);
        for (table, tag, n) in [("live", "fresh", 340i64), ("old", "live", 200)] {
            let at = format!("in a transaction: {in_transaction}, {table}");
            assert_eq!(
                count(&db, &format!("SELECT CAST(sum(n) AS BIGINT) FROM {table}")),
                n * n * (n + 1) / 2,
                "{at}"
            );
            assert_eq!(
                count(&db, &format!("SELECT count(*) FROM {table} WHERE d = '{tag}3'")),
                n / 5,
                "{at}"
            );
            assert_eq!(
                count(&db, &format!("SELECT count(*) FROM {table} WHERE n <= {}", n * 50)),
                50,
                "{at}"
            );
            run(
                &db,
                &format!("INSERT INTO {table} VALUES (1000, 1, '{tag}3'), (1001, 2, 'only {tag}')"),
            );
            assert_eq!(
                count(&db, &format!("SELECT count(*) FROM {table} WHERE d = '{tag}3'")),
                n / 5 + 1,
                "{at}"
            );
            assert_eq!(
                ids(&db, &format!("SELECT id FROM {table} WHERE d = 'only {tag}'")),
                [1001],
                "{at}"
            );
        }
    }
}

#[test]
fn statistics_go_with_their_table() {
    for in_transaction in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for (table, n) in [("live", 30), ("fresh", 700)] {
            run(&db, &format!("CREATE TABLE {table} (id INT PRIMARY KEY)"));
            let values: Vec<String> = (1..=n).map(|id| format!("({id})")).collect();
            run(&db, &format!("INSERT INTO {table} VALUES {}", values.join(",")));
            run(&db, &format!("ANALYZE {table}"));
        }
        let analyzed = |table: &str| {
            db.storage
                .catalog()
                .get_table_statistics(table)
                .unwrap()
                .map(|statistics| (statistics.table_name, statistics.row_count))
        };
        assert_eq!(analyzed("live"), Some(("live".to_string(), 30)));
        renames(&db, in_transaction, &SWAP);
        assert_eq!(analyzed("live"), Some(("live".to_string(), 700)));
        assert_eq!(analyzed("old"), Some(("old".to_string(), 30)));
        assert_eq!(analyzed("fresh"), None);
    }
}

/// `AS OF` follows the table, not the name, also across a swap made in one transaction
/// with statements of other sessions between its renames and its commit.
#[test]
fn history_goes_with_the_table() {
    for in_transaction in [false, true] {
        let at = format!("in a transaction: {in_transaction}");
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for (table, base) in [("live", 100), ("fresh", 500), ("beside", 0)] {
            run(&db, &format!("CREATE TABLE {table} (id INT PRIMARY KEY, n INT)"));
            run(&db, &format!("INSERT INTO {table} VALUES (1, {base}), (2, {base})"));
        }
        let mark = || db.storage.snapshot_manager().current_scn().saturating_sub(1);
        let first = mark();
        run(&db, "UPDATE live SET n = 101 WHERE id = 1");
        run(&db, "UPDATE fresh SET n = 501 WHERE id = 1");
        run(&db, "DELETE FROM fresh WHERE id = 2");
        let second = mark();
        if in_transaction {
            let session = db.create_session("renamer", IsolationLevel::ReadCommitted).unwrap();
            db.begin_transaction_for_session(session).unwrap();
            for sql in SWAP {
                db.execute_for_session(session, sql).unwrap();
            }
            // Others read and write on: the names are what they were.
            run(&db, "INSERT INTO beside VALUES (3, 3)");
            assert_eq!(count(&db, "SELECT n FROM live WHERE id = 1"), 101, "{at}");
            assert_eq!(count(&db, "SELECT count(*) FROM fresh"), 1, "{at}");
            db.commit_transaction_for_session(session).unwrap();
        } else {
            renames(&db, false, &SWAP);
        }
        let swapped = mark();
        run(&db, "UPDATE live SET n = 502 WHERE id = 1");
        run(&db, "INSERT INTO live VALUES (2, 7)");
        run(&db, "UPDATE old SET n = 102 WHERE id = 1");

        let sum = |table: &str, scn: u64| {
            count(
                &db,
                &format!("SELECT CAST(sum(n) AS BIGINT) FROM {table} AS OF SCN {scn}"),
            )
        };
        assert_eq!((sum("live", first), sum("old", first)), (1000, 200), "{at}");
        assert_eq!((sum("live", second), sum("old", second)), (501, 201), "{at}");
        assert_eq!((sum("live", swapped), sum("old", swapped)), (501, 201), "{at}");
        assert_eq!(count(&db, "SELECT CAST(sum(n) AS BIGINT) FROM live"), 509, "{at}");
        assert_eq!(count(&db, "SELECT CAST(sum(n) AS BIGINT) FROM old"), 202, "{at}");
    }
}

/// While tables are swapped, a query is answered from one of them: never the rows of one
/// by the index of the other.
#[test]
fn a_query_during_a_swap_reads_one_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let tables = [make(&db, "live", INDEXED), make(&db, "fresh", INDEXED)];
    let done = AtomicBool::new(false);
    let answered = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for reader in 0..3u64 {
            let (db, done, answered, tables) = (&db, &done, &answered, &tables);
            scope.spawn(move || {
                let mut round = reader;
                while !done.load(Ordering::Acquire) {
                    round += 1;
                    let to = vector(round);
                    let near = db.query(
                        &format!("SELECT id, code FROM live ORDER BY v <-> {} LIMIT 10", literal(&to)),
                        &[],
                    );
                    let id = 1 + (i64::try_from(round).unwrap() * 13) % INDEXED;
                    let point = db.query(&format!("SELECT id, code FROM live WHERE id = {id}"), &[]);
                    for (answer, wanted) in [(near, 10), (point, 1)] {
                        let rows = match answer {
                            Ok(rows) => rows,
                            Err(e) => {
                                assert!(e.is_serialization_failure(), "{e}");
                                continue;
                            }
                        };
                        let found: Vec<(i64, String)> = rows
                            .iter()
                            .map(|r| match &r.values[1] {
                                Value::String(code) => (int(&r.values[0]), code.clone()),
                                other => panic!("a code: {other:?}"),
                            })
                            .collect();
                        assert_eq!(found.len(), wanted, "{found:?}");
                        let of: Vec<&Rows> = tables
                            .iter()
                            .filter(|rows| found.iter().all(|(id, code)| *code == rows[id].code))
                            .collect();
                        assert_eq!(of.len(), 1, "rows of both tables, or of none: {found:?}");
                        if wanted == 10 {
                            let right = nearest(of[0], &to, 10);
                            let hits = right.iter().filter(|id| found.iter().any(|(f, _)| f == *id)).count();
                            assert!(hits >= 6, "{hits} of the 10 nearest rows");
                        }
                        answered.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
        let session = db.create_session("renamer", IsolationLevel::ReadCommitted).unwrap();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for _ in 0..24 {
                db.begin_transaction_for_session(session).unwrap();
                for sql in [
                    "ALTER TABLE live RENAME TO old",
                    "ALTER TABLE fresh RENAME TO live",
                    "ALTER TABLE old RENAME TO fresh",
                ] {
                    db.execute_for_session(session, sql).unwrap();
                }
                db.commit_transaction_for_session(session).unwrap();
                std::thread::sleep(Duration::from_millis(10));
            }
        }));
        done.store(true, Ordering::Release);
        outcome.unwrap();
    });
    assert!(answered.load(Ordering::Relaxed) > 20, "the readers got answers");
    // An even number of swaps.
    check(&db, "live", "live", &tables[0], "after the swaps");
    check(&db, "fresh", "fresh", &tables[1], "after the swaps");
}

const RESTART_DIR: &str = "HELIOS_RENAME_RESTART_DIR";
const RESTART_HOW: &str = "HELIOS_RENAME_RESTART_HOW";

/// The swap, then a clean stop or a kill, then a reopen. The child process is this test.
#[test]
fn swapped_tables_keep_their_own_indexes_after_a_restart() {
    if let (Ok(dir), Ok(how)) = (std::env::var(RESTART_DIR), std::env::var(RESTART_HOW)) {
        {
            let db = EmbeddedDatabase::new(&dir).unwrap();
            make(&db, "live", INDEXED);
            make(&db, "fresh", INDEXED + 200);
        }
        // Reopened from the snapshots of a clean stop: what they say of the names is old.
        let db = EmbeddedDatabase::new(&dir).unwrap();
        renames(&db, how.contains("transaction"), &SWAP);
        if how.contains("written") {
            run(&db, "INSERT INTO live (id, grp, code) VALUES (90001, 5000, 'last')");
        }
        if how.contains("killed") {
            std::process::exit(0);
        }
        return;
    }
    for how in [
        "one by one, stopped",
        "one by one, killed",
        "one by one, written, killed",
        "transaction, stopped",
        "transaction, killed",
        "transaction, written, killed",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "swapped_tables_keep_their_own_indexes_after_a_restart"])
            .env(RESTART_DIR, dir.path())
            .env(RESTART_HOW, how)
            .status()
            .unwrap();
        assert!(status.success(), "{how}: {status:?}");
        let mut live: Rows = (1..=INDEXED).map(|id| (id, row("live", id))).collect();
        let mut fresh: Rows = (1..=INDEXED + 200).map(|id| (id, row("fresh", id))).collect();
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        if how.contains("written") {
            assert_eq!(ids(&db, "SELECT id FROM live WHERE grp = 5000"), [90001], "{how}");
            run(&db, "DELETE FROM live WHERE id = 90001");
        }
        check(&db, "live", "fresh", &fresh, how);
        check(&db, "old", "live", &live, how);
        write(&db, "live", &mut fresh, "w");
        write(&db, "old", &mut live, "w");
        check(&db, "live", "fresh", &fresh, how);
        check(&db, "old", "live", &live, how);
        drop(db);
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        check(&db, "live", "fresh", &fresh, &format!("{how}, opened again"));
        check(&db, "old", "live", &live, &format!("{how}, opened again"));
    }
}

/// An earlier release left the index with the old name's table, and a clean stop kept that
/// in the index's graph dump: the next open builds such an index from the table's rows.
#[test]
fn an_index_dumped_for_another_table_is_rebuilt_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let (live, fresh) = {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let rows = (make(&db, "live", INDEXED), make(&db, "fresh", INDEXED + 200));
        db.storage.persist_index_snapshots().unwrap();
        let store = db.storage.db();
        for (index, other) in [("live_h", "fresh"), ("fresh_h", "live")] {
            let key = format!("{VEC_SNAPSHOT_PREFIX}{index}");
            let dumped = store.get(&key).unwrap().expect("the dump's record");
            let mut dumped: VectorGraphSidecar = bincode::deserialize(&dumped).unwrap();
            dumped.table_name = other.to_string();
            store.put(&key, bincode::serialize(&dumped).unwrap()).unwrap();
        }
        db.storage.set_index_snapshots_on_close(false);
        rows
    };
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!((report.vector_reloaded, report.vector_rebuilt), (0, 2), "{report:?}");
    check(&db, "live", "live", &live, "reopened");
    check(&db, "fresh", "fresh", &fresh, "reopened");
}

#[test]
fn a_dump_after_a_swap_restores_both_tables() {
    for in_transaction in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let live = make(&db, "live", INDEXED);
        let fresh = make(&db, "fresh", INDEXED + 200);
        renames(&db, in_transaction, &SWAP);
        let path = dir.path().join("swapped.heliodump");
        db.dump_full(&path).unwrap();
        let mut restored = EmbeddedDatabase::new_in_memory().unwrap();
        restored.restore_from_dump(&path).unwrap();
        check(&restored, "live", "fresh", &fresh, "restored");
        check(&restored, "old", "live", &live, "restored");
    }
}

/// Quantized and persistent indexes have a registry entry of their own kind.
#[test]
fn other_vector_index_kinds_follow_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    for kind in ["quantization = 'product', pq_subquantizers = 8", "persistent = true"] {
        let mut made = Vec::new();
        for tag in ["live", "fresh"] {
            run(&db, &format!("CREATE TABLE {tag} {}", columns()));
            let mut rows = Rows::new();
            insert(&db, tag, &mut rows, (1..=INDEXED).map(|id| (id, row(tag, id))));
            run(
                &db,
                &format!("CREATE INDEX {tag}_h ON {tag} USING hnsw (v vector_l2_ops) WITH ({kind})"),
            );
            made.push(rows);
        }
        let before = (recall(&db, "live", &made[0]), recall(&db, "fresh", &made[1]));
        renames(&db, true, &SWAP);
        let next: Vec<(i64, Row)> = (90_001..=90_030).map(|id| (id, row("later", id))).collect();
        let mut fresh = made[1].clone();
        insert(&db, "live", &mut fresh, next);
        let after = (recall(&db, "old", &made[0]), recall(&db, "live", &fresh));
        assert!(
            after.0 >= before.0 - 0.1 && after.1 >= before.1 - 0.1 && before.0 > 0.3,
            "{kind}: {before:?} before, {after:?} after"
        );
        run(&db, "DROP TABLE live");
        run(&db, "DROP TABLE old");
    }
}

fn vidx_keys(db: &EmbeddedDatabase) -> Vec<Vec<u8>> {
    db.storage
        .db()
        .iterator(rocksdb::IteratorMode::From(b"__vidx:", rocksdb::Direction::Forward))
        .flatten()
        .take_while(|(k, _)| k.starts_with(b"__vidx:"))
        .map(|(k, _)| k.to_vec())
        .collect()
}

fn make_dim_literal(dim: usize, hot_idx: usize) -> String {
    let vals: Vec<String> = (0..dim)
        .map(|i| if i == hot_idx { "1.0" } else { "0.0" }.to_string())
        .collect();
    format!("'[{}]'", vals.join(","))
}

/// `WriteGate` index-definition and FK-owner caches are committed-only and must be
/// bypassed whenever `DdlJournal` is non-empty (even before the first `RENAME TO`).
#[test]
fn write_gate_caches_are_bypassed_for_uncommitted_ddl_before_rename() {
    // 1. Seed WriteGate::index_definition_writes, then create table + vector index + rename + insert.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE seed_idx (id INT PRIMARY KEY)");
    run(&db, "DROP TABLE seed_idx");

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, v VECTOR(4))");
    run(&db, "CREATE INDEX c_h ON c USING hnsw (v vector_l2_ops)");
    run(&db, "ALTER TABLE c RENAME TO d");
    let err = db
        .execute("INSERT INTO d (id, v) VALUES (1, '[1,0,0,0]')")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(ROWS_OF_RENAMED_TABLE_MARKER),
        "expected 0A000 refusal after uncommitted CREATE INDEX + RENAME TO, got: {err}"
    );
    run(&db, "ROLLBACK");
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, v VECTOR(4))");
    run(&db, "CREATE INDEX c_h ON c USING hnsw (v vector_l2_ops)");
    run(&db, "ALTER TABLE c RENAME TO d");
    run(&db, "COMMIT");
    assert_eq!(
        db.storage.vector_indexes().indexes_on_table("d"),
        vec![("c_h".to_string(), "v".to_string())]
    );
    run(&db, "INSERT INTO d (id, v) VALUES (1, '[1,0,0,0]'), (2, '[0,1,0,0]')");
    let knn = ids(&db, "SELECT id FROM d ORDER BY v <-> '[1,0,0,0]' LIMIT 1");
    assert_eq!(knn, [1]);

    // 2. Seed WriteGate::index_definition_writes, then create table + vector index + DROP TABLE.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE seed_drop (id INT PRIMARY KEY)");
    run(&db, "DROP TABLE seed_drop");
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, v VECTOR(4))");
    run(&db, "CREATE INDEX c_h ON c USING hnsw (v vector_l2_ops)");
    run(&db, "DROP TABLE c");
    run(&db, "COMMIT");
    assert!(
        db.storage.catalog().get_index_definition("c_h").unwrap().is_none(),
        "DROP TABLE must remove uncommitted index definition c_h"
    );
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, v VECTOR(4))");
    run(&db, "CREATE INDEX c_h ON c USING hnsw (v vector_l2_ops)");

    // 3. Seed WriteGate::constraint_writes, then uncommitted FK + DROP TABLE without CASCADE must refuse.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE seed_fk (id INT PRIMARY KEY)");
    run(&db, "DROP TABLE seed_fk");
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "CREATE TABLE ch (id INT PRIMARY KEY, pid INT REFERENCES p(id))");
    assert!(
        db.execute("DROP TABLE p").is_err(),
        "DROP TABLE p without CASCADE must detect uncommitted FK from ch"
    );
    run(&db, "ROLLBACK");
}

/// `ALTER TABLE ... ALTER COLUMN ... SET STORAGE` on a mid-transaction renamed table
/// (via RENAME TO or SET SCHEMA, text or params) must refuse with 0A000, and concurrent
/// `SET STORAGE` must re-read the post-rename/recreate schema under the catalog lock.
#[test]
fn alter_column_storage_refuses_mid_tx_renamed_and_serializes_concurrent_recreate() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t3 (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    let vals: Vec<String> = (1..=200).map(|i| format!("({i}, 'tag{}')", i % 5)).collect();
    run(&db, &format!("INSERT INTO t3 VALUES {}", vals.join(",")));

    for mode in ["COLUMNAR", "DICTIONARY"] {
        let sql = format!("ALTER TABLE t3_new ALTER COLUMN tag SET STORAGE {mode}");
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE t3 RENAME TO t3_new");
        let err_text = db.execute(&sql).unwrap_err().to_string();
        assert!(
            err_text.contains(ROWS_OF_RENAMED_TABLE_MARKER),
            "{sql} (text): {err_text}"
        );
        run(&db, "ROLLBACK");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE t3 RENAME TO t3_new");
        let err_params = db.execute_params(&sql, &[]).unwrap_err().to_string();
        assert!(
            err_params.contains(ROWS_OF_RENAMED_TABLE_MARKER),
            "{sql} (params): {err_params}"
        );
        run(&db, "ROLLBACK");
    }

    // SET STORAGE DEFAULT from COLUMNAR on renamed table must also refuse.
    run(&db, "ALTER TABLE t3 ALTER COLUMN tag SET STORAGE COLUMNAR");
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE t3 RENAME TO t3_new");
    let err_default = db
        .execute("ALTER TABLE t3_new ALTER COLUMN tag SET STORAGE DEFAULT")
        .unwrap_err()
        .to_string();
    assert!(
        err_default.contains(ROWS_OF_RENAMED_TABLE_MARKER),
        "SET STORAGE DEFAULT after RENAME TO: {err_default}"
    );
    run(&db, "ROLLBACK");

    // SET SCHEMA + SET STORAGE in the same transaction must also refuse with 0A000.
    run(&db, "CREATE SCHEMA s2");
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE t3 SET SCHEMA s2");
    let err_schema = db
        .execute("ALTER TABLE s2.t3 ALTER COLUMN tag SET STORAGE DICTIONARY")
        .unwrap_err()
        .to_string();
    assert!(
        err_schema.contains(ROWS_OF_RENAMED_TABLE_MARKER),
        "SET STORAGE after SET SCHEMA: {err_schema}"
    );
    run(&db, "ROLLBACK");
    assert_eq!(count(&db, "SELECT count(*) FROM t3 WHERE tag = 'tag3'"), 40);

    // Concurrent multi-session SET STORAGE vs transactional RENAME TO + recreate:
    // Session B must wait on Session A's lock and then read the RECREATED t3's schema.
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    run(&db, "INSERT INTO t VALUES (1, 'old1'), (2, 'old2')");

    let s_a = db.create_wire_session("alice").unwrap();
    db.execute_for_session(s_a, "BEGIN").unwrap();
    db.execute_for_session(s_a, "ALTER TABLE t RENAME TO u").unwrap();
    db.execute_for_session(
        s_a,
        "CREATE TABLE t (id INT PRIMARY KEY, extra INT, tag TEXT STORAGE DEFAULT)",
    )
    .unwrap();
    db.execute_for_session(s_a, "INSERT INTO t VALUES (10, 99, 'new_tag')")
        .unwrap();

    let db_b = std::sync::Arc::clone(&db);
    let b_started = std::sync::Arc::new(AtomicBool::new(false));
    let b_started_clone = std::sync::Arc::clone(&b_started);
    let handle = std::thread::spawn(move || {
        let s_b = db_b.create_wire_session("bob").unwrap();
        b_started_clone.store(true, Ordering::Release);
        let res = db_b.execute_for_session(s_b, "ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR");
        db_b.destroy_session(s_b).unwrap();
        res
    });

    while !b_started.load(Ordering::Acquire) {
        std::thread::yield_now();
    }
    std::thread::sleep(Duration::from_millis(50));
    db.execute_for_session(s_a, "COMMIT").unwrap();
    db.destroy_session(s_a).unwrap();

    handle.join().unwrap().unwrap();
    let recreated_schema = db.storage.catalog().get_table_schema("t").unwrap();
    assert_eq!(
        recreated_schema.columns.len(),
        3,
        "t must keep its 3-column recreated schema"
    );
    assert_eq!(recreated_schema.columns[1].name, "extra");
    assert_eq!(count(&db, "SELECT count(*) FROM t WHERE tag = 'new_tag'"), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM u WHERE tag = 'old1'"), 1);
}

/// `probe_2c`: creating a table + vector index, renaming it, recreating the same name,
/// and inserting into the recreated table in ONE transaction must succeed across commit and reopen.
#[test]
fn vector_create_index_rename_recreate_insert_commit_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "BEGIN");
        run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(&db, "CREATE INDEX t_h ON t USING hnsw (v vector_l2_ops)");
        run(&db, "ALTER TABLE t RENAME TO u");
        run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(&db, &format!("INSERT INTO t VALUES (1, {})", make_dim_literal(16, 0)));
        run(&db, "COMMIT");

        assert_eq!(
            db.storage.vector_indexes().indexes_on_table("u"),
            vec![("t_h".to_string(), "v".to_string())]
        );
        let t_vec = db.storage.vector_indexes().indexes_on_table("t");
        assert!(t_vec.is_empty(), "expected empty: {t_vec:?}");
        assert_eq!(count(&db, "SELECT count(*) FROM t"), 1);
        assert_eq!(count(&db, "SELECT count(*) FROM u"), 0);

        let mut rows = Vec::new();
        for i in 1..=300u64 {
            let v = vector(10_000 + i);
            run(&db, &format!("INSERT INTO u VALUES ({i}, {})", literal(&v)));
            rows.push((i, v));
        }
        let q = format!("SELECT id FROM u ORDER BY v <-> {} LIMIT 1", literal(&rows[42].1));
        assert_eq!(ids(&db, &q), [43]);
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(
        db.storage.vector_indexes().indexes_on_table("u"),
        vec![("t_h".to_string(), "v".to_string())]
    );
    let t_vec = db.storage.vector_indexes().indexes_on_table("t");
    assert!(t_vec.is_empty(), "expected empty: {t_vec:?}");
    assert_eq!(count(&db, "SELECT count(*) FROM t"), 1);
    assert_eq!(count(&db, "SELECT count(*) FROM u"), 300);
    let q = format!("SELECT id FROM u ORDER BY v <-> {} LIMIT 1", literal(&vector(10_043)));
    assert_eq!(ids(&db, &q), [43]);
}

/// `probe_2d`: pre-existing table with `persistent_hnsw` renamed + recreated in one transaction
/// across mismatched dimension VECTOR(8), same dimension VECTOR(16), and non-vector schema,
/// verifying zero cross-table `__vidx:` `row_image` corruption and clean reopen.
#[test]
fn persistent_hnsw_rename_recreate_variants_isolate_row_images() {
    // Variant 1: VECTOR(16) -> VECTOR(8) (must not hit vector dimension mismatch)
    // Variant 2: VECTOR(16) -> VECTOR(16) (must not write t's row_image into u's __vidx: keyspace)
    // Variant 3: VECTOR(16) -> (id INT PRIMARY KEY) (non-vector schema must not touch u's index)
    for (label, recreated_ddl, insert_sql) in [
        (
            "dim8",
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(8))",
            format!("INSERT INTO t VALUES (1, {})", make_dim_literal(8, 0)),
        ),
        (
            "dim16_same",
            "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))",
            format!("INSERT INTO t VALUES (1, {})", make_dim_literal(16, 15)),
        ),
        (
            "non_vector",
            "CREATE TABLE t (id BIGINT PRIMARY KEY)",
            "INSERT INTO t VALUES (1)".to_string(),
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let u_target_vec = make_dim_literal(16, 0);
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
            run(&db, &format!("INSERT INTO t VALUES (1, {u_target_vec})"));
            for i in 2..=60 {
                run(
                    &db,
                    &format!("INSERT INTO t VALUES ({i}, {})", make_dim_literal(16, (i % 14) + 1)),
                );
            }
            run(
                &db,
                "CREATE INDEX t_ph ON t USING hnsw (v vector_l2_ops) WITH (persistent = true)",
            );
            let before_vidx = vidx_keys(&db);

            run(&db, "BEGIN");
            run(&db, "ALTER TABLE t RENAME TO u");
            run(&db, recreated_ddl);
            run(&db, &insert_sql);
            run(&db, "COMMIT");

            let after_vidx = vidx_keys(&db);
            assert_eq!(
                before_vidx, after_vidx,
                "{label}: inserting into recreated t must not add __vidx: keys to u's t_ph"
            );
            assert_eq!(
                db.storage.vector_indexes().indexes_on_table("u"),
                vec![("t_ph".to_string(), "v".to_string())]
            );
            let t_vec = db.storage.vector_indexes().indexes_on_table("t");
            assert!(t_vec.is_empty(), "expected empty: {t_vec:?}");

            // In dim16_same, t has row with vector at dim 15, while u has no row with dim 15.
            let near_dim15 = format!("SELECT id FROM u ORDER BY v <-> {} LIMIT 1", make_dim_literal(16, 15));
            let found = ids(&db, &near_dim15);
            assert_eq!(found.len(), 1, "{label}");
            assert_ne!(found[0], 0, "{label}");
            // Verify u still returns id 1 for dim 0 query.
            assert_eq!(
                ids(&db, &format!("SELECT id FROM u ORDER BY v <-> {u_target_vec} LIMIT 1")),
                [1],
                "{label}"
            );
        }

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let report = db.storage.last_index_open_report().unwrap();
        assert_eq!(report.vector_degraded, 0, "{label}: {report:?}");
        assert_eq!(report.vector_reopened_persistent, 1, "{label}: {report:?}");
        assert_eq!(count(&db, "SELECT count(*) FROM u"), 60, "{label}");
        assert_eq!(count(&db, "SELECT count(*) FROM t"), 1, "{label}");
        assert_eq!(
            ids(&db, &format!("SELECT id FROM u ORDER BY v <-> {u_target_vec} LIMIT 1")),
            [1],
            "{label} after reopen"
        );
    }
}

/// Same-transaction CREATE TABLE + CREATE INDEX (vector) + INSERT/UPDATE/DELETE/TRUNCATE + COMMIT
/// must resolve uncommitted `meta:table:` via `DdlJournal::overlay` in `VectorRowPlan::stage`.
#[test]
fn same_txn_create_vector_index_and_dml_or_truncate_commits_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "BEGIN");
        run(&db, "CREATE TABLE vec_t (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(&db, "CREATE INDEX vec_t_h ON vec_t USING hnsw (v vector_l2_ops)");
        for i in 1..=200 {
            run(&db, &format!("INSERT INTO vec_t VALUES ({i}, {})", literal(&vector(i))));
        }
        run(
            &db,
            &format!("UPDATE vec_t SET v = {} WHERE id = 10", literal(&vector(9999))),
        );
        run(&db, "DELETE FROM vec_t WHERE id = 20");
        run(&db, "COMMIT");

        assert_eq!(count(&db, "SELECT count(*) FROM vec_t"), 199);
        assert_eq!(
            ids(
                &db,
                &format!("SELECT id FROM vec_t ORDER BY v <-> {} LIMIT 1", literal(&vector(9999)))
            ),
            [10]
        );
        assert!(!ids(
            &db,
            &format!("SELECT id FROM vec_t ORDER BY v <-> {} LIMIT 3", literal(&vector(20)))
        )
        .contains(&20));

        // TRUNCATE variant in same transaction
        run(&db, "BEGIN");
        run(&db, "CREATE TABLE vec_tr (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(&db, "CREATE INDEX vec_tr_h ON vec_tr USING hnsw (v vector_l2_ops)");
        run(
            &db,
            &format!(
                "INSERT INTO vec_tr VALUES (1, {}), (2, {})",
                literal(&vector(1)),
                literal(&vector(2))
            ),
        );
        run(&db, "TRUNCATE vec_tr");
        run(&db, "COMMIT");
        assert_eq!(count(&db, "SELECT count(*) FROM vec_tr"), 0);
        let tr_ids = ids(
            &db,
            &format!("SELECT id FROM vec_tr ORDER BY v <-> {} LIMIT 5", literal(&vector(1))),
        );
        assert!(tr_ids.is_empty(), "expected empty: {tr_ids:?}");
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(count(&db, "SELECT count(*) FROM vec_t"), 199);
    assert_eq!(count(&db, "SELECT count(*) FROM vec_tr"), 0);
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM vec_t ORDER BY v <-> {} LIMIT 1", literal(&vector(9999)))
        ),
        [10]
    );
}

/// Same-transaction DROP TABLE / DROP INDEX + recreate + INSERT/UPDATE/DELETE + COMMIT
/// must ignore retired indexes (no orphaned `__vidx:` keys or dimension mismatches).
#[test]
fn same_txn_drop_recreate_vector_indexed_table_and_drop_index_commit_cleanly() {
    for persistent in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let with_clause = if persistent { " WITH (persistent = true)" } else { "" };
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            run(&db, "CREATE TABLE dt (id BIGINT PRIMARY KEY, v VECTOR(16))");
            for i in 1..=20 {
                run(&db, &format!("INSERT INTO dt VALUES ({i}, {})", literal(&vector(i))));
            }
            run(
                &db,
                &format!("CREATE INDEX dt_h ON dt USING hnsw (v vector_l2_ops){with_clause}"),
            );

            // DROP TABLE dt + recreate with VECTOR(8) + INSERT/UPDATE/DELETE + COMMIT
            run(&db, "BEGIN");
            run(&db, "DROP TABLE dt");
            run(&db, "CREATE TABLE dt (id BIGINT PRIMARY KEY, v VECTOR(8))");
            run(
                &db,
                &format!(
                    "INSERT INTO dt VALUES (1, {}), (2, {}), (3, {})",
                    make_dim_literal(8, 0),
                    make_dim_literal(8, 1),
                    make_dim_literal(8, 2)
                ),
            );
            run(
                &db,
                &format!("UPDATE dt SET v = {} WHERE id = 2", make_dim_literal(8, 5)),
            );
            run(&db, "DELETE FROM dt WHERE id = 3");
            run(&db, "COMMIT");

            assert!(
                vidx_keys(&db).is_empty(),
                "persistent={persistent}: old __vidx: keys leaked"
            );
            let drop_table_vectors = db.storage.vector_indexes().indexes_on_table("dt");
            assert!(drop_table_vectors.is_empty(), "expected empty: {drop_table_vectors:?}");
            assert_eq!(count(&db, "SELECT count(*) FROM dt"), 2);

            // DROP INDEX variant
            run(&db, "CREATE TABLE di (id BIGINT PRIMARY KEY, v VECTOR(16))");
            run(&db, &format!("INSERT INTO di VALUES (1, {})", make_dim_literal(16, 0)));
            run(
                &db,
                &format!("CREATE INDEX di_h ON di USING hnsw (v vector_l2_ops){with_clause}"),
            );
            run(&db, "BEGIN");
            run(&db, "DROP INDEX di_h");
            run(&db, &format!("INSERT INTO di VALUES (2, {})", make_dim_literal(16, 1)));
            run(
                &db,
                &format!("UPDATE di SET v = {} WHERE id = 1", make_dim_literal(16, 2)),
            );
            run(&db, "DELETE FROM di WHERE id = 2");
            run(&db, "COMMIT");

            assert!(
                vidx_keys(&db).is_empty(),
                "persistent={persistent}: DROP INDEX leaked __vidx: keys"
            );
            let drop_index_vectors = db.storage.vector_indexes().indexes_on_table("di");
            assert!(drop_index_vectors.is_empty(), "expected empty: {drop_index_vectors:?}");
            assert_eq!(count(&db, "SELECT count(*) FROM di"), 1);
        }

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let report = db.storage.last_index_open_report().unwrap();
        assert_eq!(report.vector_degraded, 0, "persistent={persistent}: {report:?}");
        assert_eq!(count(&db, "SELECT count(*) FROM dt"), 2);
        assert_eq!(count(&db, "SELECT count(*) FROM di"), 1);
    }
}

/// SAVEPOINT rollbacks over vector CREATE INDEX + RENAME + INSERT and over
/// DROP TABLE / DROP INDEX on `persistent_hnsw` must preserve live persistent index handles.
#[test]
fn savepoint_rollback_preserves_vector_and_persistent_hnsw_state() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v VECTOR(16))");
        for i in 1..=100 {
            run(&db, &format!("INSERT INTO sp_t VALUES ({i}, {})", literal(&vector(i))));
        }
        run(
            &db,
            "CREATE INDEX sp_ph ON sp_t USING hnsw (v vector_l2_ops) WITH (persistent = true)",
        );

        // 1. SAVEPOINT over vector CREATE INDEX + RENAME + INSERT -> ROLLBACK TO SAVEPOINT
        run(&db, "BEGIN");
        run(&db, "SAVEPOINT sp1");
        run(&db, "CREATE TABLE tmp_v (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(&db, "CREATE INDEX tmp_vh ON tmp_v USING hnsw (v vector_l2_ops)");
        run(&db, "ALTER TABLE tmp_v RENAME TO tmp_u");
        run(&db, "CREATE TABLE tmp_v (id BIGINT PRIMARY KEY, v VECTOR(16))");
        run(
            &db,
            &format!("INSERT INTO tmp_v VALUES (1, {})", make_dim_literal(16, 0)),
        );
        run(&db, "ROLLBACK TO SAVEPOINT sp1");
        assert!(!db.storage.vector_indexes().index_exists("tmp_vh"));

        // 2. SAVEPOINT over DROP TABLE sp_t -> ROLLBACK TO SAVEPOINT -> INSERT -> COMMIT
        run(&db, "SAVEPOINT sp_drop_tbl");
        run(&db, "DROP TABLE sp_t");
        run(&db, "ROLLBACK TO SAVEPOINT sp_drop_tbl");

        // 3. SAVEPOINT over DROP INDEX sp_ph -> ROLLBACK TO SAVEPOINT -> INSERT -> COMMIT
        run(&db, "SAVEPOINT sp_drop_idx");
        run(&db, "DROP INDEX sp_ph");
        run(&db, "ROLLBACK TO SAVEPOINT sp_drop_idx");

        run(
            &db,
            &format!("INSERT INTO sp_t VALUES (101, {})", literal(&vector(50_101))),
        );
        run(&db, "COMMIT");

        assert_eq!(count(&db, "SELECT count(*) FROM sp_t"), 101);
        assert_eq!(
            ids(
                &db,
                &format!(
                    "SELECT id FROM sp_t ORDER BY v <-> {} LIMIT 1",
                    literal(&vector(50_101))
                )
            ),
            [101]
        );
        assert_eq!(
            ids(
                &db,
                &format!("SELECT id FROM sp_t ORDER BY v <-> {} LIMIT 1", literal(&vector(42)))
            ),
            [42]
        );
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.vector_degraded, 0, "{report:?}");
    assert_eq!(report.vector_reopened_persistent, 1, "{report:?}");
    assert_eq!(count(&db, "SELECT count(*) FROM sp_t"), 101);
    assert_eq!(
        ids(
            &db,
            &format!(
                "SELECT id FROM sp_t ORDER BY v <-> {} LIMIT 1",
                literal(&vector(50_101))
            )
        ),
        [101]
    );
}

/// CLUSTER / CLUSTER ON / REPLICA IDENTITY USING INDEX on a renamed stored table work
/// even after recreating `<old>`, and non-concurrent REINDEX is rejected immediately with
/// `25001` when uncommitted DDL is staged in `DdlJournal`.
#[test]
fn pg_utility_cluster_and_reindex_respect_ddl_journal_renames() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE util_t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "INSERT INTO util_t VALUES (1, 'a'), (2, 'b')");

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE util_t RENAME TO util_u");
    run(&db, "CREATE TABLE util_t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "CLUSTER util_u USING util_t_pkey");
    run(&db, "ALTER TABLE util_u CLUSTER ON util_t_pkey");
    run(&db, "ALTER TABLE util_u REPLICA IDENTITY USING INDEX util_t_pkey");

    let t0 = std::time::Instant::now();
    let err = db
        .execute("REINDEX INDEX util_t_pkey")
        .expect_err("REINDEX inside a transaction with uncommitted DDL must be refused");
    assert_eq!(sqlstate_for_error(&err), "25001", "expected 25001, got: {err}");
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "REINDEX 25001 refusal must not wait on 30s lock timeout: {:?}",
        t0.elapsed()
    );
    run(&db, "ROLLBACK");

    // Clean transaction succeeds with CLUSTER / CLUSTER ON / REPLICA IDENTITY USING INDEX.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE util_t RENAME TO util_u");
    run(&db, "CREATE TABLE util_t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "CLUSTER util_u USING util_t_pkey");
    run(&db, "ALTER TABLE util_u CLUSTER ON util_t_pkey");
    run(&db, "ALTER TABLE util_u REPLICA IDENTITY USING INDEX util_t_pkey");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM util_u WHERE id = 2"), [2]);
    let u_opts = db.storage.catalog().get_table_options("util_u").unwrap();
    assert_eq!(u_opts.clustered_index.as_deref(), Some("util_t_pkey"));
    assert_eq!(u_opts.replica_identity, 'i');
    assert_eq!(u_opts.replica_identity_index.as_deref(), Some("util_t_pkey"));
}

#[test]
fn alter_column_storage_in_transaction_refuses_with_25001_and_prevents_resurrection() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    run(&db, "INSERT INTO t VALUES (1, 'old_a'), (2, 'old_b')");

    // 1. RENAME + CREATE + SET STORAGE must fail with 25001 across execute, execute_params, and session.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE t RENAME TO u");
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    let err = db
        .execute("ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR")
        .expect_err("SET STORAGE inside txn after RENAME+CREATE must fail");
    assert_eq!(sqlstate_for_error(&err), "25001", "got: {err}");
    run(&db, "ROLLBACK");

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE t RENAME TO u");
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    let err_params = db
        .execute_params("ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR", &[])
        .expect_err("params SET STORAGE inside txn after RENAME+CREATE must fail");
    assert_eq!(sqlstate_for_error(&err_params), "25001", "got: {err_params}");
    run(&db, "ROLLBACK");

    let sid = db.create_wire_session("storage_sess").unwrap();
    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "ALTER TABLE t RENAME TO u").unwrap();
    db.execute_for_session(sid, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)")
        .unwrap();
    let err_sess = db
        .execute_for_session(sid, "ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR")
        .expect_err("session SET STORAGE inside txn after RENAME+CREATE must fail");
    assert_eq!(sqlstate_for_error(&err_sess), "25001", "got: {err_sess}");
    db.execute_for_session(sid, "ROLLBACK").unwrap();
    db.destroy_session(sid).unwrap();

    // 2. DROP + CREATE + SET STORAGE must also refuse with 25001 and keep original rows intact on ROLLBACK.
    run(&db, "BEGIN");
    run(&db, "DROP TABLE t");
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    let err_drop = db
        .execute("ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR")
        .expect_err("SET STORAGE inside txn after DROP+CREATE must fail");
    assert_eq!(sqlstate_for_error(&err_drop), "25001", "got: {err_drop}");
    run(&db, "ROLLBACK");
    assert_eq!(count(&db, "SELECT count(*) FROM t"), 2);

    // 3. Bare BEGIN + SET STORAGE must refuse with 25001, then autocommit succeeds cleanly.
    run(&db, "BEGIN");
    let err_bare = db
        .execute("ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR")
        .expect_err("bare SET STORAGE inside txn must fail");
    assert_eq!(sqlstate_for_error(&err_bare), "25001", "got: {err_bare}");
    run(&db, "ROLLBACK");

    let tags: Vec<String> = db
        .query("SELECT tag FROM t ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("expected string, got {other:?}"),
        })
        .collect();
    assert_eq!(tags, vec!["old_a", "old_b"]);

    // 4. Committed RENAME + CREATE followed by autocommit SET STORAGE must not resurrect old rows.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE t RENAME TO u");
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT STORAGE DEFAULT)");
    run(&db, "COMMIT");
    run(&db, "ALTER TABLE t ALTER COLUMN tag SET STORAGE COLUMNAR");
    assert_eq!(count(&db, "SELECT count(*) FROM t"), 0);
    assert_eq!(count(&db, "SELECT count(*) FROM u"), 2);
}

#[test]
fn reindex_25001_enforced_across_all_sql_entrypoints_with_uncommitted_ddl() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE committed_t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "INSERT INTO committed_t VALUES (1, 'a'), (2, 'b')");

    // 1. execute()
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE scratch_ddl (id INT PRIMARY KEY)");
    let t0 = std::time::Instant::now();
    let err = db
        .execute("REINDEX TABLE committed_t")
        .expect_err("execute: REINDEX with uncommitted DDL must fail");
    assert_eq!(sqlstate_for_error(&err), "25001", "execute: {err}");
    assert!(t0.elapsed() < Duration::from_secs(5));
    run(&db, "ROLLBACK");

    // 2. execute_params()
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE scratch_ddl (id INT PRIMARY KEY)");
    let t0 = std::time::Instant::now();
    let err = db
        .execute_params("REINDEX TABLE committed_t", &[])
        .expect_err("execute_params: REINDEX with uncommitted DDL must fail");
    assert_eq!(sqlstate_for_error(&err), "25001", "execute_params: {err}");
    assert!(t0.elapsed() < Duration::from_secs(5));
    run(&db, "ROLLBACK");

    // 3. execute_for_session()
    let sid = db.create_wire_session("reindex_sess").unwrap();
    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "CREATE TABLE scratch_ddl (id INT PRIMARY KEY)")
        .unwrap();
    let t0 = std::time::Instant::now();
    let err = db
        .execute_for_session(sid, "REINDEX TABLE committed_t")
        .expect_err("execute_for_session: REINDEX with uncommitted DDL must fail");
    assert_eq!(sqlstate_for_error(&err), "25001", "execute_for_session: {err}");
    assert!(t0.elapsed() < Duration::from_secs(5));
    db.execute_for_session(sid, "ROLLBACK").unwrap();

    // 4. execute_params_for_session()
    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "CREATE TABLE scratch_ddl (id INT PRIMARY KEY)")
        .unwrap();
    let t0 = std::time::Instant::now();
    let err = db
        .execute_params_for_session(sid, "REINDEX TABLE committed_t", &[])
        .expect_err("execute_params_for_session: REINDEX with uncommitted DDL must fail");
    assert_eq!(sqlstate_for_error(&err), "25001", "execute_params_for_session: {err}");
    assert!(t0.elapsed() < Duration::from_secs(5));
    db.execute_for_session(sid, "ROLLBACK").unwrap();

    // Negative control: REINDEX in a transaction with NO uncommitted DDL succeeds on all 4 entrypoints.
    run(&db, "BEGIN");
    run(&db, "REINDEX TABLE committed_t");
    run(&db, "COMMIT");

    run(&db, "BEGIN");
    db.execute_params("REINDEX TABLE committed_t", &[]).unwrap();
    run(&db, "COMMIT");

    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "REINDEX TABLE committed_t").unwrap();
    db.execute_for_session(sid, "COMMIT").unwrap();

    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_params_for_session(sid, "REINDEX TABLE committed_t", &[])
        .unwrap();
    db.execute_for_session(sid, "COMMIT").unwrap();
    db.destroy_session(sid).unwrap();
}

#[test]
fn rename_column_vector_index_same_txn_dml_and_reopen() {
    for persistent in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let with_clause = if persistent { " WITH (persistent = true)" } else { "" };
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
            for chunk in (1..=1100u64).collect::<Vec<_>>().chunks(250) {
                let vals: Vec<String> = chunk
                    .iter()
                    .map(|i| format!("({i}, {})", literal(&vector(*i))))
                    .collect();
                run(&db, &format!("INSERT INTO t VALUES {}", vals.join(",")));
            }
            run(
                &db,
                &format!("CREATE INDEX t_h ON t USING hnsw (v vector_l2_ops){with_clause}"),
            );

            run(&db, "BEGIN");
            run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
            run(
                &db,
                &format!("INSERT INTO t VALUES (1101, {})", literal(&vector(77_101))),
            );
            run(
                &db,
                &format!("UPDATE t SET v2 = {} WHERE id = 10", literal(&vector(77_010))),
            );
            run(&db, "DELETE FROM t WHERE id = 11");
            run(&db, "COMMIT");

            assert_eq!(
                ids(
                    &db,
                    &format!("SELECT id FROM t ORDER BY v2 <-> {} LIMIT 1", literal(&vector(77_101)))
                ),
                [1101],
                "persistent={persistent}: inserted row 1101"
            );
            assert_eq!(
                ids(
                    &db,
                    &format!("SELECT id FROM t ORDER BY v2 <-> {} LIMIT 1", literal(&vector(77_010)))
                ),
                [10],
                "persistent={persistent}: updated row 10"
            );
            assert!(
                !ids(
                    &db,
                    &format!("SELECT id FROM t ORDER BY v2 <-> {} LIMIT 5", literal(&vector(11)))
                )
                .contains(&11),
                "persistent={persistent}: deleted row 11 must be absent"
            );
        }

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let report = db.storage.last_index_open_report().unwrap();
        assert_eq!(report.vector_degraded, 0, "persistent={persistent}: {report:?}");
        if persistent {
            assert_eq!(report.vector_reopened_persistent, 1, "{report:?}");
        }
        assert_eq!(
            ids(
                &db,
                &format!("SELECT id FROM t ORDER BY v2 <-> {} LIMIT 1", literal(&vector(77_101)))
            ),
            [1101],
            "persistent={persistent}: reopen row 1101"
        );
    }
}

#[test]
fn rename_column_combined_with_rename_table_and_savepoint_vector() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    // (a) RENAME COLUMN + RENAME TO + recreate same name + CREATE INDEX + INSERT in one transaction.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
    run(&db, "CREATE INDEX t_h ON t USING hnsw (v vector_l2_ops)");
    run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
    run(&db, "ALTER TABLE t RENAME TO u");
    run(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, v VECTOR(16))");
    run(&db, "CREATE INDEX t_h2 ON t USING hnsw (v vector_l2_ops)");
    run(
        &db,
        &format!("INSERT INTO t (id, v) VALUES (1, {})", literal(&vector(42))),
    );
    run(&db, "COMMIT");

    assert_eq!(
        db.storage.vector_indexes().indexes_on_table("u"),
        vec![("t_h".to_string(), "v2".to_string())]
    );
    assert_eq!(
        db.storage.vector_indexes().indexes_on_table("t"),
        vec![("t_h2".to_string(), "v".to_string())]
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM t ORDER BY v <-> {} LIMIT 1", literal(&vector(42)))
        ),
        [1]
    );

    // (b) SAVEPOINT over RENAME COLUMN + INSERT -> ROLLBACK TO SAVEPOINT -> INSERT under original column.
    for chunk in (1..=1100u64).collect::<Vec<_>>().chunks(250) {
        let vals: Vec<String> = chunk
            .iter()
            .filter(|i| **i != 1)
            .map(|i| format!("({i}, {})", literal(&vector(*i))))
            .collect();
        if !vals.is_empty() {
            run(&db, &format!("INSERT INTO t VALUES {}", vals.join(",")));
        }
    }
    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
    run(
        &db,
        &format!("INSERT INTO t (id, v2) VALUES (1102, {})", literal(&vector(88_102))),
    );
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(
        &db,
        &format!("INSERT INTO t (id, v) VALUES (1103, {})", literal(&vector(88_103))),
    );
    run(&db, "COMMIT");

    assert!(
        ids(&db, "SELECT id FROM t WHERE id = 1102").is_empty(),
        "1102 rolled back"
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM t ORDER BY v <-> {} LIMIT 1", literal(&vector(88_103)))
        ),
        [1103]
    );
}

#[test]
fn savepoint_and_full_rollback_art_pk_preserved_across_rename_recreate_and_drop() {
    for persistent in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let with_clause = if persistent { " WITH (persistent = true)" } else { "" };
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            run(&db, "CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v VECTOR(16))");
            for chunk in (1..=1100u64).collect::<Vec<_>>().chunks(250) {
                let vals: Vec<String> = chunk
                    .iter()
                    .map(|i| format!("({i}, {})", literal(&vector(*i))))
                    .collect();
                run(&db, &format!("INSERT INTO sp_t VALUES {}", vals.join(",")));
            }
            run(
                &db,
                &format!("CREATE INDEX sp_h ON sp_t USING hnsw (v vector_l2_ops){with_clause}"),
            );

            run(&db, "BEGIN");
            run(&db, "SAVEPOINT sp_drop_tbl");
            run(&db, "DROP TABLE sp_t");
            run(&db, "ROLLBACK TO SAVEPOINT sp_drop_tbl");

            run(&db, "SAVEPOINT sp_drop_idx");
            run(&db, "DROP INDEX sp_h");
            run(&db, "ROLLBACK TO SAVEPOINT sp_drop_idx");

            run(&db, "SAVEPOINT sp_ren");
            run(&db, "ALTER TABLE sp_t RENAME TO sp_u");
            run(&db, "CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v VECTOR(8))");
            run(&db, &format!("INSERT INTO sp_t VALUES (1, {})", make_dim_literal(8, 0)));
            run(&db, "ROLLBACK TO SAVEPOINT sp_ren");

            run(&db, "SAVEPOINT sp_chain");
            run(&db, "ALTER TABLE sp_t RENAME TO sp_u");
            run(&db, "CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v VECTOR(8))");
            run(&db, &format!("INSERT INTO sp_t VALUES (1, {})", make_dim_literal(8, 0)));
            run(&db, "DROP TABLE sp_t");
            run(&db, "ALTER TABLE sp_u RENAME TO sp_t");
            run(&db, "ROLLBACK TO SAVEPOINT sp_chain");

            run(&db, "SAVEPOINT sp_create");
            run(&db, "CREATE TABLE tmp_s (id BIGINT PRIMARY KEY, v VECTOR(16))");
            run(&db, "CREATE INDEX tmp_sh ON tmp_s USING hnsw (v vector_l2_ops)");
            run(&db, &format!("INSERT INTO tmp_s VALUES (1, {})", literal(&vector(1))));
            run(&db, "ROLLBACK TO SAVEPOINT sp_create");

            run(
                &db,
                &format!("INSERT INTO sp_t VALUES (1101, {})", literal(&vector(99_101))),
            );
            run(&db, "COMMIT");

            assert_eq!(count(&db, "SELECT count(*) FROM sp_t"), 1101);
            assert_eq!(ids(&db, "SELECT id FROM sp_t WHERE id = 1"), [1]);

            // RAII transaction full rollback after rename + recreate + PK 1 insert must preserve sp_t_pkey.
            let tx = db.begin_transaction_with(IsolationLevel::RepeatableRead).unwrap();
            tx.execute("ALTER TABLE sp_t RENAME TO sp_u").unwrap();
            tx.execute("CREATE TABLE sp_t (id BIGINT PRIMARY KEY, v VECTOR(8))")
                .unwrap();
            tx.execute(&format!("INSERT INTO sp_t VALUES (1, {})", make_dim_literal(8, 0)))
                .unwrap();
            tx.rollback().unwrap();

            assert_eq!(count(&db, "SELECT count(*) FROM sp_t"), 1101);
            assert_eq!(ids(&db, "SELECT id FROM sp_t WHERE id = 1"), [1]);
        }

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let report = db.storage.last_index_open_report().unwrap();
        assert_eq!(report.vector_degraded, 0, "persistent={persistent}: {report:?}");
        assert_eq!(count(&db, "SELECT count(*) FROM sp_t"), 1101);
        assert_eq!(ids(&db, "SELECT id FROM sp_t WHERE id = 1"), [1]);
    }
}

#[test]
fn cluster_after_recreate_cross_table_and_table_options_follow_renames_and_drop() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t1 (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE INDEX idx_t1_v ON t1(v)");
    run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, v INT)");

    // Cross-table CLUSTER must fail with 42704.
    let cross_err = db
        .execute("CLUSTER t2 USING idx_t1_v")
        .expect_err("cross-table CLUSTER must fail");
    assert_eq!(sqlstate_for_error(&cross_err), "42704", "got: {cross_err}");

    // Transaction-created table + user index + rename + CLUSTER + retired index check.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE ct (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE INDEX idx_ct_v ON ct(v)");
    run(&db, "ALTER TABLE ct RENAME TO cu");
    run(&db, "CLUSTER cu USING idx_ct_v");
    run(&db, "DROP INDEX idx_ct_v");
    let retired_err = db
        .execute("CLUSTER cu USING idx_ct_v")
        .expect_err("CLUSTER on retired index must fail");
    assert_eq!(sqlstate_for_error(&retired_err), "42704", "got: {retired_err}");
    run(&db, "ROLLBACK");

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE ct (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE INDEX idx_ct_v ON ct(v)");
    run(&db, "ALTER TABLE ct RENAME TO cu");
    run(&db, "CLUSTER cu USING idx_ct_v");
    run(&db, "COMMIT");
    assert_eq!(
        db.storage
            .catalog()
            .get_table_options("cu")
            .unwrap()
            .clustered_index
            .as_deref(),
        Some("idx_ct_v")
    );

    // meta:table_options: single rename + recreate (clears old), double rename, swap, and drop + recreate.
    run(&db, "CREATE TABLE opt_a (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE INDEX idx_opt_a ON opt_a(v)");
    run(&db, "ALTER TABLE opt_a CLUSTER ON idx_opt_a");
    run(&db, "ALTER TABLE opt_a REPLICA IDENTITY USING INDEX opt_a_pkey");

    // Single rename + recreate old name
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE opt_a RENAME TO opt_b");
    run(&db, "CREATE TABLE opt_a (id INT PRIMARY KEY, v INT)");
    run(&db, "COMMIT");
    let a_opts = db.storage.catalog().get_table_options("opt_a").unwrap();
    assert_eq!(a_opts.clustered_index, None);
    assert_eq!(a_opts.replica_identity, 'd');
    let b_opts = db.storage.catalog().get_table_options("opt_b").unwrap();
    assert_eq!(b_opts.clustered_index.as_deref(), Some("idx_opt_a"));
    assert_eq!(b_opts.replica_identity, 'i');

    // Double rename in one transaction: opt_b -> opt_c -> opt_d
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE opt_b RENAME TO opt_c");
    run(&db, "ALTER TABLE opt_c RENAME TO opt_d");
    run(&db, "COMMIT");
    assert_eq!(
        db.storage.catalog().get_table_options("opt_b").unwrap().clustered_index,
        None
    );
    assert_eq!(
        db.storage.catalog().get_table_options("opt_c").unwrap().clustered_index,
        None
    );
    let d_opts = db.storage.catalog().get_table_options("opt_d").unwrap();
    assert_eq!(d_opts.clustered_index.as_deref(), Some("idx_opt_a"));
    assert_eq!(d_opts.replica_identity, 'i');

    // Swap: opt_a (default) <-> opt_d (idx_opt_a)
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE opt_a RENAME TO opt_tmp");
    run(&db, "ALTER TABLE opt_d RENAME TO opt_a");
    run(&db, "ALTER TABLE opt_tmp RENAME TO opt_d");
    run(&db, "COMMIT");
    let a_after_swap = db.storage.catalog().get_table_options("opt_a").unwrap();
    assert_eq!(a_after_swap.clustered_index.as_deref(), Some("idx_opt_a"));
    assert_eq!(a_after_swap.replica_identity, 'i');
    let d_after_swap = db.storage.catalog().get_table_options("opt_d").unwrap();
    assert_eq!(d_after_swap.clustered_index, None);
    assert_eq!(d_after_swap.replica_identity, 'd');

    // DROP TABLE + recreate clears meta:table_options:
    run(&db, "BEGIN");
    run(&db, "DROP TABLE opt_a");
    run(&db, "CREATE TABLE opt_a (id INT PRIMARY KEY, v INT)");
    run(&db, "COMMIT");
    let a_after_drop = db.storage.catalog().get_table_options("opt_a").unwrap();
    assert_eq!(a_after_drop.clustered_index, None);
    assert_eq!(a_after_drop.replica_identity, 'd');
    assert_eq!(a_after_drop.replica_identity_index, None);
}

#[test]
fn recreated_table_index_creation_isolates_cluster_and_backfill() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE util_t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "INSERT INTO util_t VALUES (1, 'a'), (2, 'b')");
    run(&db, "CREATE TABLE util_no_pk (id INT, v TEXT)");
    run(&db, "INSERT INTO util_no_pk VALUES (1, 'x')");
    run(&db, "CREATE TABLE t_uq (a INT, b INT, UNIQUE(a, b))");

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE util_t RENAME TO util_u");
    run(&db, "CREATE TABLE util_t (id INT PRIMARY KEY, v TEXT, extra INT)");
    run(&db, "CREATE INDEX idx_new_t_extra ON util_t(extra)");
    run(&db, "CREATE UNIQUE INDEX idx_new_t_v ON util_t(v)");

    for idx in ["idx_new_t_extra", "idx_new_t_v"] {
        run(&db, "SAVEPOINT sp_err");
        let err = db
            .execute(&format!("CLUSTER util_u USING {idx}"))
            .expect_err("CLUSTER on recreated table's index must fail");
        assert_eq!(sqlstate_for_error(&err), "42704", "{idx}: {err}");
        run(&db, "ROLLBACK TO SAVEPOINT sp_err");
    }

    // Backfill must not include util_u's hidden ('a', 'b') rows in util_t's unique index.
    run(&db, "INSERT INTO util_t VALUES (10, 'a', 42)");
    run(&db, "SAVEPOINT sp_dup");
    let dup = db
        .execute("INSERT INTO util_t VALUES (11, 'a', 43)")
        .expect_err("idx_new_t_v must be active on util_t's private namespace");
    assert_eq!(sqlstate_for_error(&dup), "23505", "{dup}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_dup");

    // Savepoint sub-case: ADD PRIMARY KEY, ADD CONSTRAINT UNIQUE, and CREATE TABLE UNIQUE(a, b)
    run(&db, "SAVEPOINT sp_alter_pk");
    run(&db, "ALTER TABLE util_no_pk RENAME TO util_no_pk_old");
    run(&db, "CREATE TABLE util_no_pk (id INT, v TEXT)");
    run(&db, "ALTER TABLE util_no_pk ADD PRIMARY KEY (id)");
    run(&db, "ALTER TABLE util_no_pk ADD CONSTRAINT util_uq_v UNIQUE (v)");
    run(&db, "SAVEPOINT sp_err_pk");
    let err_pk = db
        .execute("CLUSTER util_no_pk_old USING util_no_pk_pkey")
        .expect_err("CLUSTER on recreated table PK must fail");
    assert_eq!(sqlstate_for_error(&err_pk), "42704", "{err_pk}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_err_pk");
    run(&db, "INSERT INTO util_no_pk VALUES (1, 'x')");
    run(&db, "SAVEPOINT sp_dup_pk");
    let dup_pk = db
        .execute("INSERT INTO util_no_pk VALUES (1, 'y')")
        .expect_err("recreated PK must enforce uniqueness");
    assert_eq!(sqlstate_for_error(&dup_pk), "23505", "{dup_pk}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_dup_pk");
    run(&db, "SAVEPOINT sp_dup_uq");
    let dup_uq = db
        .execute("INSERT INTO util_no_pk VALUES (2, 'x')")
        .expect_err("recreated UNIQUE must enforce uniqueness");
    assert_eq!(sqlstate_for_error(&dup_uq), "23505", "{dup_uq}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_dup_uq");
    run(&db, "ALTER TABLE t_uq RENAME TO t_uq_old");
    run(&db, "CREATE TABLE t_uq (a INT, b INT, UNIQUE(a, b))");
    run(&db, "INSERT INTO t_uq VALUES (7, 8)");
    run(&db, "SAVEPOINT sp_dup_comp");
    let dup_comp = db
        .execute("INSERT INTO t_uq VALUES (7, 8)")
        .expect_err("recreated composite UNIQUE must enforce uniqueness");
    assert_eq!(sqlstate_for_error(&dup_comp), "23505", "{dup_comp}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_dup_comp");
    run(&db, "ROLLBACK TO SAVEPOINT sp_alter_pk");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM util_u ORDER BY id"), [1, 2]);
    assert_eq!(ids(&db, "SELECT id FROM util_t ORDER BY id"), [10]);
    assert_eq!(ids(&db, "SELECT id FROM util_t WHERE extra = 42"), [10]);
    assert_eq!(ids(&db, "SELECT id FROM util_t WHERE v = 'a'"), [10]);
}

#[test]
fn pre_ddl_dml_art_undo_across_drop_recreate_swap_and_drop_index() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "CREATE INDEX t_v ON t(v)");
    run(&db, "INSERT INTO t VALUES (1, 'a')");
    run(&db, "CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    run(&db, "INSERT INTO s VALUES (10, 's10')");

    // 1A: pre-DDL DML + DROP TABLE + CREATE TABLE + ROLLBACK TO SAVEPOINT.
    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp");
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "DELETE FROM t WHERE id = 1");
    run(&db, "DROP TABLE t");
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM t ORDER BY id"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM t WHERE id = 1"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "DELETE FROM t WHERE id = 2");

    // 1A: pre-DDL DML + DROP TABLE + RENAME TO + full SQL ROLLBACK and RAII rollback.
    run(&db, "BEGIN");
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "DROP TABLE t");
    run(&db, "ALTER TABLE s RENAME TO t");
    run(&db, "ROLLBACK");
    assert_eq!(ids(&db, "SELECT id FROM t ORDER BY id"), [1]);
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "DELETE FROM t WHERE id = 2");

    let tx = db.begin_transaction_with(IsolationLevel::RepeatableRead).unwrap();
    tx.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    tx.execute("DROP TABLE t").unwrap();
    tx.execute("ALTER TABLE s RENAME TO t").unwrap();
    tx.rollback().unwrap();
    assert_eq!(ids(&db, "SELECT id FROM t ORDER BY id"), [1]);
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "DELETE FROM t WHERE id = 2");

    // 1B: pre-DDL DELETE + DROP INDEX + ROLLBACK, and pre-DDL DELETE + DROP TABLE + ROLLBACK TO SAVEPOINT.
    run(&db, "BEGIN");
    run(&db, "DELETE FROM t WHERE id = 1");
    run(&db, "DROP INDEX t_v");
    run(&db, "ROLLBACK");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);

    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp_drop");
    run(&db, "DELETE FROM t WHERE id = 1");
    run(&db, "DROP TABLE t");
    run(&db, "ROLLBACK TO SAVEPOINT sp_drop");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE id = 1"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);
}

#[test]
fn pre_and_post_rename_column_dml_art_undo_on_rollback_and_savepoint() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    run(&db, "CREATE INDEX t_v ON t(v)");
    run(&db, "CREATE UNIQUE INDEX t_v_uq ON t(v)");
    run(&db, "INSERT INTO t VALUES (1, 'a')");

    // Pre-rename DML + RENAME COLUMN + ROLLBACK TO SAVEPOINT + COMMIT.
    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp");
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'b'"), Vec::<i64>::new());
    run(&db, "INSERT INTO t VALUES (3, 'b')");
    run(&db, "DELETE FROM t WHERE id = 3");

    // Mixed pre-rename + post-rename DML + nested savepoints.
    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp1");
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
    run(&db, "SAVEPOINT sp2");
    run(&db, "INSERT INTO t VALUES (3, 'c')");
    run(&db, "ROLLBACK TO SAVEPOINT sp2");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v2 = 'c'"), Vec::<i64>::new());
    run(&db, "INSERT INTO t VALUES (4, 'c')");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v2 = 'b'"), [2]);
    run(&db, "ROLLBACK TO SAVEPOINT sp1");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'b'"), Vec::<i64>::new());
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'c'"), Vec::<i64>::new());
    run(&db, "INSERT INTO t VALUES (5, 'b')");
    run(&db, "DELETE FROM t WHERE id = 5");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);

    // Full SQL ROLLBACK and RAII rollback with pre-rename + RENAME COLUMN + post-rename DML.
    run(&db, "BEGIN");
    run(&db, "INSERT INTO t VALUES (2, 'b')");
    run(&db, "ALTER TABLE t RENAME COLUMN v TO v2");
    run(&db, "INSERT INTO t VALUES (3, 'c')");
    run(&db, "ROLLBACK");
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'b'"), Vec::<i64>::new());
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'c'"), Vec::<i64>::new());
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);

    let tx = db.begin_transaction_with(IsolationLevel::RepeatableRead).unwrap();
    tx.execute("INSERT INTO t VALUES (2, 'b')").unwrap();
    tx.execute("ALTER TABLE t RENAME COLUMN v TO v2").unwrap();
    tx.execute("INSERT INTO t VALUES (3, 'c')").unwrap();
    tx.rollback().unwrap();
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'b'"), Vec::<i64>::new());
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'c'"), Vec::<i64>::new());
    assert_eq!(ids(&db, "SELECT id FROM t WHERE v = 'a'"), [1]);
    run(&db, "INSERT INTO t VALUES (6, 'b')");
    run(&db, "INSERT INTO t VALUES (7, 'c')");
}

fn sorted_notes(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| match &row.values[0] {
            Value::String(text) => text.clone(),
            other => panic!("expected text note, got {other:?}"),
        })
        .collect();
    out.sort();
    out
}

struct MiniMySqlClient {
    stream: tokio::io::DuplexStream,
}

impl MiniMySqlClient {
    async fn connect(db: std::sync::Arc<EmbeddedDatabase>) -> Self {
        use heliosdb_nano::protocol::mysql::MySqlHandler;
        use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;

        let (client, server) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let _ = MySqlHandler::handle_connection_with_timeouts(db, server, 1, ConnectionTimeouts::disabled()).await;
        });
        let mut this = Self { stream: client };
        let _greeting = this.read_packet().await;
        let mut login = Vec::new();
        login.extend_from_slice(&(0x0000_0200u32 | 0x0000_8000u32).to_le_bytes());
        login.extend_from_slice(&(1u32 << 24).to_le_bytes());
        login.push(45);
        login.extend_from_slice(&[0u8; 23]);
        login.extend_from_slice(b"root\0\0");
        this.write_packet(1, &login).await;
        let ok = this.read_packet().await;
        assert_eq!(ok[0], 0x00, "mysql login failed: {ok:?}");
        this
    }

    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        use tokio::io::AsyncWriteExt;
        let len_u32 = u32::try_from(payload.len()).unwrap();
        let len_bytes = len_u32.to_le_bytes();
        let header = [len_bytes[0], len_bytes[1], len_bytes[2], seq];
        self.stream.write_all(&header).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut header = [0u8; 4];
        self.stream.read_exact(&mut header).await.unwrap();
        let len = usize::from(header[0]) | (usize::from(header[1]) << 8) | (usize::from(header[2]) << 16);
        let mut payload = vec![0u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn exec(&mut self, sql: &str) {
        let mut req = vec![0x03u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let pkt = self.read_packet().await;
        assert_eq!(pkt[0], 0x00, "`{sql}`: {}", String::from_utf8_lossy(&pkt));
    }

    async fn query_rows(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        let mut req = vec![0x03u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let first = self.read_packet().await;
        assert_ne!(first[0], 0xFF, "`{sql}`: {}", String::from_utf8_lossy(&first));
        let cols = usize::from(first[0]);
        for _ in 0..cols {
            let _ = self.read_packet().await;
        }
        let eof = self.read_packet().await;
        assert_eq!(eof[0], 0xFE, "`{sql}`");
        let mut rows = Vec::new();
        loop {
            let pkt = self.read_packet().await;
            if pkt[0] == 0xFE && pkt.len() < 9 {
                return rows;
            }
            let mut pos = 0usize;
            let mut row = Vec::with_capacity(cols);
            for _ in 0..cols {
                if pkt[pos] == 0xFB {
                    row.push(None);
                    pos += 1;
                } else {
                    let len = usize::from(pkt[pos]);
                    pos += 1;
                    row.push(Some(String::from_utf8_lossy(&pkt[pos..pos + len]).into_owned()));
                    pos += len;
                }
            }
            rows.push(row);
        }
    }

    async fn query_first_col_sorted(&mut self, sql: &str) -> Vec<String> {
        let mut req = vec![0x03u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let first = self.read_packet().await;
        assert_ne!(first[0], 0xFF, "`{sql}`: {}", String::from_utf8_lossy(&first));
        let cols = usize::from(first[0]);
        for _ in 0..cols {
            let _ = self.read_packet().await;
        }
        let eof = self.read_packet().await;
        assert_eq!(eof[0], 0xFE, "`{sql}`");
        let mut out = Vec::new();
        loop {
            let pkt = self.read_packet().await;
            if pkt[0] == 0xFE && pkt.len() < 9 {
                out.sort();
                return out;
            }
            let len = usize::from(pkt[0]);
            out.push(String::from_utf8_lossy(&pkt[1..=len]).into_owned());
        }
    }

    async fn query_err(&mut self, sql: &str) -> (u16, String, String) {
        let mut req = vec![0x03u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let pkt = self.read_packet().await;
        assert_eq!(pkt[0], 0xFF, "expected ERR packet for `{sql}`, got {pkt:?}");
        let code = u16::from_le_bytes([pkt[1], pkt[2]]);
        let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
        let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
        (code, state, msg)
    }

    async fn query_err_ok(&mut self, sql: &str) -> Result<(), (u16, String, String)> {
        let mut req = vec![0x03u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let pkt = self.read_packet().await;
        if pkt[0] == 0xFF {
            let code = u16::from_le_bytes([pkt[1], pkt[2]]);
            let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
            let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
            Err((code, state, msg))
        } else {
            assert_eq!(pkt[0], 0x00, "`{sql}` unexpected packet: {pkt:?}");
            Ok(())
        }
    }

    async fn prepare_stmt(&mut self, sql: &str) -> (u32, u16) {
        let mut req = vec![0x16u8];
        req.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &req).await;
        let pkt = self.read_packet().await;
        assert_eq!(
            pkt[0],
            0x00,
            "COM_STMT_PREPARE `{sql}` failed: {}",
            String::from_utf8_lossy(&pkt)
        );
        let stmt_id = u32::from_le_bytes([pkt[1], pkt[2], pkt[3], pkt[4]]);
        let num_columns = u16::from_le_bytes([pkt[5], pkt[6]]);
        let num_params = u16::from_le_bytes([pkt[7], pkt[8]]);
        for _ in 0..num_params {
            let _ = self.read_packet().await;
        }
        if num_params > 0 {
            let eof = self.read_packet().await;
            assert_eq!(eof[0], 0xFE, "expected param EOF for `{sql}`");
        }
        for _ in 0..num_columns {
            let _ = self.read_packet().await;
        }
        if num_columns > 0 {
            let eof = self.read_packet().await;
            assert_eq!(eof[0], 0xFE, "expected column EOF for `{sql}`");
        }
        (stmt_id, num_params)
    }

    async fn execute_stmt_i32(&mut self, stmt_id: u32, params: &[i32]) -> Result<(), (u16, String, String)> {
        let mut req = Vec::with_capacity(16 + params.len() * 6);
        req.push(0x17u8);
        req.extend_from_slice(&stmt_id.to_le_bytes());
        req.push(0u8); // flags
        req.extend_from_slice(&1u32.to_le_bytes()); // iteration_count
        if !params.is_empty() {
            let bitmap_len = params.len().div_ceil(8);
            req.extend(std::iter::repeat_n(0u8, bitmap_len));
            req.push(1u8); // new_params_bound
            for _ in params {
                req.push(0x03u8); // MYSQL_TYPE_LONG
                req.push(0x00u8); // signed
            }
            for &val in params {
                req.extend_from_slice(&val.to_le_bytes());
            }
        }
        self.write_packet(0, &req).await;
        let pkt = self.read_packet().await;
        if pkt[0] == 0xFF {
            let code = u16::from_le_bytes([pkt[1], pkt[2]]);
            let state = String::from_utf8_lossy(&pkt[4..9]).into_owned();
            let msg = String::from_utf8_lossy(&pkt[9..]).into_owned();
            Err((code, state, msg))
        } else {
            assert_eq!(pkt[0], 0x00, "COM_STMT_EXECUTE unexpected packet: {pkt:?}");
            Ok(())
        }
    }

    async fn close_stmt(&mut self, stmt_id: u32) {
        let mut req = Vec::with_capacity(5);
        req.push(0x19u8);
        req.extend_from_slice(&stmt_id.to_le_bytes());
        self.write_packet(0, &req).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn versions_between_scn_and_timestamp_follow_rename_lineage_without_leaking_recreated_old() {
    use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE hist_t (id INT PRIMARY KEY, note TEXT)");
    run(&db, "INSERT INTO hist_t VALUES (1, 'v1')");
    let scn1 = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    std::thread::sleep(Duration::from_millis(1150));
    let ts_before = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    std::thread::sleep(Duration::from_millis(1150));

    run(&db, "UPDATE hist_t SET note = 'v2' WHERE id = 1");
    let scn2 = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    // Chained rename (autocommit then transactional) + recreate old name.
    run(&db, "ALTER TABLE hist_t RENAME TO hist_u");
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE hist_u RENAME TO hist_v");
    run(&db, "COMMIT");
    run(&db, "CREATE TABLE hist_t (id INT PRIMARY KEY, note TEXT)");
    run(&db, "INSERT INTO hist_t VALUES (1, 'recreated_new')");
    let scn_after = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    std::thread::sleep(Duration::from_millis(1150));
    let ts_after = chrono::Utc::now().format("%Y-%m-%d %H:%M:%S").to_string();
    std::thread::sleep(Duration::from_millis(1150));

    run(&db, "UPDATE hist_v SET note = 'v3' WHERE id = 1");
    let scn3 = db.storage.snapshot_manager().current_scn().saturating_sub(1);

    let q12 = format!("SELECT note FROM hist_v VERSIONS BETWEEN SCN {scn1} AND SCN {scn2}");
    let q13 = format!("SELECT note FROM hist_v VERSIONS BETWEEN SCN {scn1} AND SCN {scn3}");
    let q_filt = format!("SELECT note FROM hist_v VERSIONS BETWEEN SCN {scn1} AND SCN {scn2} WHERE note = 'v1'");
    let q_ts = format!("SELECT note FROM hist_v VERSIONS BETWEEN TIMESTAMP '{ts_before}' AND TIMESTAMP '{ts_after}'");
    let q_new = format!("SELECT note FROM hist_t VERSIONS BETWEEN SCN {scn1} AND SCN {scn_after}");

    assert_eq!(sorted_notes(&db, &q12), vec!["v1", "v2"]);
    assert_eq!(sorted_notes(&db, &q13), vec!["v1", "v2", "v3"]);
    assert_eq!(sorted_notes(&db, &q_filt), vec!["v1"]);
    let ts_notes = sorted_notes(&db, &q_ts);
    assert!(ts_notes.contains(&"v2".to_string()), "ts_notes={ts_notes:?}");
    assert!(
        !ts_notes.contains(&"recreated_new".to_string()),
        "ts_notes={ts_notes:?}"
    );
    assert_eq!(sorted_notes(&db, &q_new), vec!["recreated_new"]);

    // Verify PgServer simple + extended query.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let srv_task = tokio::spawn(async move { server.serve_with_listener(listener).await });
    tokio::time::timeout(Duration::from_secs(15), async {
        let conn_str = format!("host=127.0.0.1 port={} user=postgres", addr.port());
        let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        let conn_task = tokio::spawn(conn);
        let simple_msgs = client.simple_query(&q12).await.unwrap();
        let mut pg_simple: Vec<String> = simple_msgs
            .into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
                _ => None,
            })
            .collect();
        pg_simple.sort();
        assert_eq!(pg_simple, vec!["v1", "v2"]);

        let ext_rows = client.query(&q13, &[]).await.unwrap();
        let mut pg_ext: Vec<String> = ext_rows.into_iter().map(|r| r.get::<_, String>(0)).collect();
        pg_ext.sort();
        assert_eq!(pg_ext, vec!["v1", "v2", "v3"]);
        drop(client);
        let _ = conn_task.await;
    })
    .await
    .unwrap();
    srv_task.abort();

    // Verify MySqlHandler COM_QUERY.
    let mut mysql = MiniMySqlClient::connect(Arc::clone(&db)).await;
    assert_eq!(mysql.query_first_col_sorted(&q12).await, vec!["v1", "v2"]);
    assert_eq!(mysql.query_first_col_sorted(&q_filt).await, vec!["v1"]);
    assert_eq!(mysql.query_first_col_sorted(&q_new).await, vec!["recreated_new"]);
}

fn check_versions_between_swap_and_evolution(db: &EmbeddedDatabase) -> (u64, u64) {
    // 1. Table swap a <-> b in one transaction.
    run(db, "CREATE TABLE sw_a (id INT PRIMARY KEY, note TEXT)");
    run(db, "CREATE TABLE sw_b (id INT PRIMARY KEY, note TEXT)");
    run(db, "INSERT INTO sw_a VALUES (1, 'a1')");
    let sw_start = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    run(db, "INSERT INTO sw_b VALUES (1, 'b1')");
    run(db, "UPDATE sw_a SET note = 'a2' WHERE id = 1");
    run(db, "UPDATE sw_b SET note = 'b2' WHERE id = 1");
    run(db, "BEGIN");
    run(db, "ALTER TABLE sw_a RENAME TO sw_tmp");
    run(db, "ALTER TABLE sw_b RENAME TO sw_a");
    run(db, "ALTER TABLE sw_tmp RENAME TO sw_b");
    run(db, "COMMIT");
    let sw_end = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    assert_eq!(
        sorted_notes(
            db,
            &format!("SELECT note FROM sw_a VERSIONS BETWEEN SCN {sw_start} AND SCN {sw_end}")
        ),
        vec!["b1", "b2"]
    );
    assert_eq!(
        sorted_notes(
            db,
            &format!("SELECT note FROM sw_b VERSIONS BETWEEN SCN {sw_start} AND SCN {sw_end}")
        ),
        vec!["a1", "a2"]
    );

    // 2. Schema evolution across rename (ADD COLUMN, RENAME TO, DROP COLUMN, ADD COLUMN, RENAME COLUMN).
    run(db, "CREATE TABLE ev_t (id INT PRIMARY KEY, drop_me INT, note TEXT)");
    run(db, "INSERT INTO ev_t VALUES (1, 99, 'e1')");
    let ev1 = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    run(db, "ALTER TABLE ev_t ADD COLUMN c INT DEFAULT 7");
    run(db, "UPDATE ev_t SET note = 'e2' WHERE id = 1");
    run(db, "ALTER TABLE ev_t RENAME TO ev_u");
    run(db, "ALTER TABLE ev_u DROP COLUMN drop_me");
    run(db, "ALTER TABLE ev_u ADD COLUMN d TEXT DEFAULT 'z'");
    run(db, "ALTER TABLE ev_u RENAME COLUMN note TO label");
    run(db, "UPDATE ev_u SET label = 'e3' WHERE id = 1");
    let ev_end = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    let ev_rows = db
        .query(
            &format!("SELECT id, label, c, d FROM ev_u VERSIONS BETWEEN SCN {ev1} AND SCN {ev_end}"),
            &[],
        )
        .unwrap();
    let mut ev_tuples: Vec<(i64, String, i64, String)> = ev_rows
        .into_iter()
        .map(|r| {
            let label = match &r.values[1] {
                Value::String(s) => s.clone(),
                other => panic!("{other:?}"),
            };
            let d = match &r.values[3] {
                Value::String(s) => s.clone(),
                other => panic!("{other:?}"),
            };
            (int(&r.values[0]), label, int(&r.values[2]), d)
        })
        .collect();
    ev_tuples.sort();
    assert_eq!(
        ev_tuples,
        vec![
            (1, "e1".to_string(), 7, "z".to_string()),
            (1, "e2".to_string(), 7, "z".to_string()),
            (1, "e2".to_string(), 7, "z".to_string()),
            (1, "e3".to_string(), 7, "z".to_string()),
        ]
    );
    (ev1, ev_end)
}

#[test]
fn versions_between_respects_table_swap_schema_evolution_uncommitted_ddl_and_gc() {
    let mut cfg = heliosdb_nano::Config::in_memory();
    cfg.storage.history_reserved_bytes = Some(2048);
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let (ev1, ev_end) = check_versions_between_swap_and_evolution(&db);

    // 3. In-transaction DDL isolation.
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE ev_u RENAME TO ev_w");
    run(&db, "SAVEPOINT sp_ren_err");
    let ren_err = db
        .query(
            &format!("SELECT * FROM ev_w VERSIONS BETWEEN SCN {ev1} AND SCN {ev_end}"),
            &[],
        )
        .expect_err("VERSIONS BETWEEN on uncommitted rename target must fail");
    assert!(ren_err.to_string().contains(ROWS_OF_RENAMED_TABLE_MARKER), "{ren_err}");
    run(&db, "ROLLBACK TO SAVEPOINT sp_ren_err");
    run(&db, "CREATE TABLE ev_u (id INT PRIMARY KEY, label TEXT, c INT, d TEXT)");
    assert_eq!(
        db.query(
            &format!("SELECT * FROM ev_u VERSIONS BETWEEN SCN {ev1} AND SCN {ev_end}"),
            &[],
        )
        .unwrap()
        .len(),
        0
    );
    run(&db, "ROLLBACK");

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE ev_u RENAME TO ev_w");
    run(&db, "ALTER TABLE ev_w RENAME TO ev_u");
    assert_eq!(
        db.query(
            &format!("SELECT label FROM ev_u VERSIONS BETWEEN SCN {ev1} AND SCN {ev_end}"),
            &[],
        )
        .unwrap()
        .len(),
        4
    );
    run(&db, "ROLLBACK");

    // 4. VersionGc interaction across rename lineage.
    run(&db, "CREATE TABLE gc_t (id INT PRIMARY KEY, payload TEXT)");
    run(&db, "INSERT INTO gc_t VALUES (1, 'g0')");
    let gc_scn1 = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    for round in 1..=15 {
        let blob = format!("round_{round:02}_{}", "X".repeat(500));
        run(&db, &format!("UPDATE gc_t SET payload = '{blob}' WHERE id = 1"));
    }
    run(&db, "UPDATE gc_t SET payload = 'keep_pre_rename' WHERE id = 1");
    let gc_mid = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    let gc_mid_ts = db.storage.snapshot_manager().resolve_scn(gc_mid).unwrap();
    let pin = db.storage.pin_historical_snapshot(gc_mid_ts).unwrap();
    run(&db, "UPDATE gc_t SET payload = 'keep_pre_rename_2' WHERE id = 1");
    run(&db, "ALTER TABLE gc_t RENAME TO gc_u");
    run(&db, "UPDATE gc_u SET payload = 'post_rename' WHERE id = 1");
    let gc_end = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    let purge = db.storage.version_gc().enforce_reserved_budget().unwrap();
    drop(pin);
    let watermark = purge.new_horizon.expect("budget purge should advance watermark");
    assert!(
        watermark > 0 && watermark <= gc_mid_ts,
        "watermark={watermark}, gc_mid_ts={gc_mid_ts}"
    );
    let below_err = db
        .query(
            &format!("SELECT payload FROM gc_u VERSIONS BETWEEN SCN {gc_scn1} AND SCN {gc_end}"),
            &[],
        )
        .expect_err("VERSIONS BETWEEN below watermark must fail");
    assert!(
        below_err.to_string().to_ascii_lowercase().contains("horizon")
            || below_err.to_string().to_ascii_lowercase().contains("watermark")
            || below_err.to_string().to_ascii_lowercase().contains("garbage"),
        "{below_err}"
    );
    let above_rows = sorted_notes(
        &db,
        &format!("SELECT payload FROM gc_u VERSIONS BETWEEN SCN {gc_mid} AND SCN {gc_end}"),
    );
    assert!(above_rows.contains(&"keep_pre_rename".to_string()), "{above_rows:?}");
    assert!(above_rows.contains(&"keep_pre_rename_2".to_string()), "{above_rows:?}");
    assert!(above_rows.contains(&"post_rename".to_string()), "{above_rows:?}");
}

#[cfg(feature = "encryption")]
fn verify_legacy_unsealed_retention_migrates(db: &EmbeddedDatabase) {
    run(db, "CREATE TABLE ret_leg (id INT PRIMARY KEY)");
    db.storage
        .write_gate()
        .put(
            db.storage.db().as_ref(),
            b"meta:history_retention:ret_leg",
            1800u64.to_be_bytes(),
            None,
        )
        .unwrap();
    run(db, "BEGIN");
    run(db, "ALTER TABLE ret_leg RENAME TO ret_leg2");
    run(db, "COMMIT");
    assert_eq!(
        db.storage.version_gc().get_table_history_retention("ret_leg2").unwrap(),
        Some(1800)
    );
    let sealed_leg = db
        .storage
        .db()
        .get(b"meta:history_retention:ret_leg2")
        .unwrap()
        .expect("renamed legacy retention key must exist");
    assert!(
        sealed_leg.len() >= 36,
        "expected re-sealed frame, got {}",
        sealed_leg.len()
    );
}

#[cfg(feature = "encryption")]
#[test]
fn tde_history_retention_survives_transactional_and_chained_rename() {
    use heliosdb_nano::{Config, KeySource};

    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("tde.key");
    std::fs::write(&key_path, "0123456789abcdef".repeat(4)).unwrap();

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().join("db"));
    cfg.encryption.enabled = true;
    cfg.encryption.key_source = KeySource::File(key_path);

    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        run(&db, "CREATE TABLE ret_t (id INT PRIMARY KEY, v TEXT)");
        run(&db, "ALTER TABLE ret_t SET (history_retention = '3600s')");
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_t").unwrap(),
            Some(3600)
        );
        let raw = db
            .storage
            .db()
            .get(b"meta:history_retention:ret_t")
            .unwrap()
            .expect("retention key must exist");
        assert!(raw.len() >= 8 + 28, "expected sealed frame, got {} bytes", raw.len());
        assert_ne!(raw.as_slice(), &3600u64.to_be_bytes());

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE ret_t RENAME TO ret_u");
        run(&db, "CREATE TABLE ret_t (id INT PRIMARY KEY, v TEXT)");
        run(&db, "COMMIT");
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_u").unwrap(),
            Some(3600)
        );
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_t").unwrap(),
            None
        );

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE ret_u RENAME TO ret_v");
        run(&db, "ALTER TABLE ret_v RENAME TO ret_w");
        run(&db, "COMMIT");
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_w").unwrap(),
            Some(3600)
        );
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_u").unwrap(),
            None
        );
        assert_eq!(
            db.storage.version_gc().get_table_history_retention("ret_v").unwrap(),
            None
        );

        verify_legacy_unsealed_retention_migrates(&db);
        db.storage.version_gc_cycle().unwrap();
    }

    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    assert_eq!(
        reopened
            .storage
            .version_gc()
            .get_table_history_retention("ret_w")
            .unwrap(),
        Some(3600)
    );
    assert_eq!(
        reopened
            .storage
            .version_gc()
            .get_table_history_retention("ret_leg2")
            .unwrap(),
        Some(1800)
    );
    reopened.storage.version_gc_cycle().unwrap();
}

#[test]
fn rule_on_public_qualified_table_is_deleted_on_drop_and_moved_on_rename() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE rule_t (id INT PRIMARY KEY, v INT)");
    run(
        &db,
        "CREATE RULE r_ins AS ON INSERT TO public.rule_t DO INSTEAD NOTHING",
    );
    assert_eq!(db.storage.catalog().list_rules_for_table("rule_t").unwrap().len(), 1);

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE rule_t RENAME TO rule_u");
    run(&db, "COMMIT");
    assert_eq!(db.storage.catalog().list_rules_for_table("rule_t").unwrap().len(), 0);
    assert_eq!(db.storage.catalog().list_rules_for_table("rule_u").unwrap().len(), 1);

    run(&db, "DROP TABLE public.rule_u");
    assert_eq!(db.storage.catalog().list_all_rules().unwrap().len(), 0);
    assert!(db.storage.db().get(b"meta:rule:rule_u:r_ins").unwrap().is_none());
}

#[test]
fn pq_hnsw_rename_column_same_txn_dml_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE pq_t (id BIGINT PRIMARY KEY, v VECTOR(16))");
        for chunk in (1..=INDEXED).collect::<Vec<_>>().chunks(250) {
            let vals: Vec<String> = chunk
                .iter()
                .map(|i| format!("({i}, {})", literal(&vector(i.cast_unsigned()))))
                .collect();
            run(&db, &format!("INSERT INTO pq_t VALUES {}", vals.join(",")));
        }
        run(
            &db,
            "CREATE INDEX pq_idx ON pq_t USING hnsw (v vector_l2_ops) WITH (quantization = 'product', pq_subquantizers = 4, pq_centroids = 16)",
        );

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE pq_t RENAME COLUMN v TO v2");
        run(
            &db,
            &format!("INSERT INTO pq_t VALUES (1101, {})", literal(&vector(77_101))),
        );
        run(
            &db,
            &format!("UPDATE pq_t SET v2 = {} WHERE id = 10", literal(&vector(77_010))),
        );
        run(&db, "DELETE FROM pq_t WHERE id = 11");
        assert_eq!(
            ids(
                &db,
                &format!(
                    "SELECT id FROM pq_t ORDER BY v2 <-> {} LIMIT 1",
                    literal(&vector(77_101))
                )
            ),
            [1101]
        );
        assert!(!ids(
            &db,
            &format!("SELECT id FROM pq_t ORDER BY v2 <-> {} LIMIT 5", literal(&vector(11)))
        )
        .contains(&11));
        run(&db, "COMMIT");

        assert_eq!(
            ids(
                &db,
                &format!(
                    "SELECT id FROM pq_t ORDER BY v2 <-> {} LIMIT 1",
                    literal(&vector(77_101))
                )
            ),
            [1101]
        );
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    let report = db.storage.last_index_open_report().unwrap();
    assert_eq!(report.vector_degraded, 0, "{report:?}");
    assert_eq!(
        ids(
            &db,
            &format!(
                "SELECT id FROM pq_t ORDER BY v2 <-> {} LIMIT 1",
                literal(&vector(77_101))
            )
        ),
        [1101]
    );
}

fn session_ids(db: &EmbeddedDatabase, sid: heliosdb_nano::session::SessionId, sql: &str) -> Vec<i64> {
    db.query_in_session(sid, sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| int(&row.values[0]))
        .collect()
}

fn assert_rc_recreated_empty_and_post_ddl(
    db: &EmbeddedDatabase,
    sid: heliosdb_nano::session::SessionId,
    table: &str,
    col_table: &str,
    new_id: i64,
    new_val: i64,
) {
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} ORDER BY v LIMIT 5")),
        Vec::<i64>::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} ORDER BY id DESC LIMIT 5")),
        Vec::<i64>::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT * FROM {table} LIMIT 5")),
        Vec::<i64>::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT v FROM {table} LIMIT 5 OFFSET 1")),
        Vec::<i64>::new()
    );
    assert_eq!(session_ids(db, sid, &format!("SELECT COUNT(*) FROM {table}")), [0]);
    let agg = db
        .query_in_session(sid, &format!("SELECT SUM(v), AVG(v) FROM {table}"), &[])
        .unwrap();
    assert_eq!(agg[0].values, vec![Value::Null, Value::Null]);
    assert_eq!(
        db.query_in_session(sid, &format!("SELECT k, SUM(v) FROM {table} GROUP BY k"), &[])
            .unwrap(),
        Vec::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} WHERE id = 1")),
        Vec::<i64>::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} WHERE k = 10")),
        Vec::<i64>::new()
    );

    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {col_table} ORDER BY v LIMIT 5")),
        Vec::<i64>::new()
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT * FROM {col_table} LIMIT 5")),
        Vec::<i64>::new()
    );
    assert_eq!(session_ids(db, sid, &format!("SELECT COUNT(*) FROM {col_table}")), [0]);
    let col_agg = db
        .query_in_session(sid, &format!("SELECT SUM(v), AVG(v) FROM {col_table}"), &[])
        .unwrap();
    assert_eq!(col_agg[0].values, vec![Value::Null, Value::Null]);
    assert_eq!(
        db.query_in_session(sid, &format!("SELECT k, SUM(v) FROM {col_table} GROUP BY k"), &[])
            .unwrap(),
        Vec::new()
    );

    db.execute_for_session(sid, &format!("INSERT INTO {table} VALUES ({new_id}, 99, {new_val})"))
        .unwrap();
    db.execute_for_session(
        sid,
        &format!("INSERT INTO {col_table} VALUES ({new_id}, 99, {new_val})"),
    )
    .unwrap();
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} ORDER BY v LIMIT 5")),
        [new_id]
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} LIMIT 5")),
        [new_id]
    );
    assert_eq!(session_ids(db, sid, &format!("SELECT COUNT(*) FROM {table}")), [1]);
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} WHERE id = {new_id}")),
        [new_id]
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT id FROM {table} WHERE k = 99")),
        [new_id]
    );
    assert_eq!(
        session_ids(db, sid, &format!("SELECT SUM(v) FROM {col_table}")),
        [new_val]
    );
}

#[allow(clippy::too_many_lines)]
#[test]
fn read_committed_session_ddl_fast_paths_do_not_leak_hidden_rows() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE rc_ren (id INT PRIMARY KEY, k INT, v INT, note TEXT)");
    run(&db, "CREATE INDEX rc_ren_k ON rc_ren(k)");
    run(
        &db,
        "CREATE TABLE rc_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    );
    run(
        &db,
        "CREATE TABLE rc_drop (id INT PRIMARY KEY, k INT, v INT, note TEXT)",
    );
    run(&db, "CREATE INDEX rc_drop_k ON rc_drop(k)");
    run(
        &db,
        "CREATE TABLE rc_drop_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    );

    for i in 1..=5 {
        run(&db, &format!("INSERT INTO rc_ren VALUES ({i}, 10, {}, 'old')", i * 10));
        run(&db, &format!("INSERT INTO rc_col VALUES ({i}, 10, {})", i * 10));
        run(&db, &format!("INSERT INTO rc_drop VALUES ({i}, 10, {}, 'old')", i * 10));
        run(&db, &format!("INSERT INTO rc_drop_col VALUES ({i}, 10, {})", i * 10));
    }
    // Warm SMFI caches and range scans before starting the ReadCommitted session.
    assert_eq!(count(&db, "SELECT COUNT(*) FROM rc_ren"), 5);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_ren"), [150]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_col"), [150]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM rc_drop"), 5);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_drop"), [150]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_drop_col"), [150]);

    let sid = db.create_session("renamer", IsolationLevel::ReadCommitted).unwrap();

    // 1. RENAME+CREATE and DROP+CREATE followed by ROLLBACK restores pre-DDL rows.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "ALTER TABLE rc_ren RENAME TO rc_ren_old")
        .unwrap();
    db.execute_for_session(sid, "CREATE TABLE rc_ren (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute_for_session(sid, "CREATE INDEX rc_ren_k_new ON rc_ren(k)")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE rc_col RENAME TO rc_col_old")
        .unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE rc_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp_ren").unwrap();
    let ren_err = db
        .query_in_session(sid, "SELECT id FROM rc_ren_old ORDER BY id", &[])
        .expect_err("reading renamed table before commit must fail 0A000");
    assert_eq!(sqlstate_for_error(&ren_err), "0A000", "{ren_err}");
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_ren").unwrap();
    assert_rc_recreated_empty_and_post_ddl(&db, sid, "rc_ren", "rc_col", 101, 500);

    db.execute_for_session(sid, "DROP TABLE rc_drop").unwrap();
    db.execute_for_session(sid, "CREATE TABLE rc_drop (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute_for_session(sid, "CREATE INDEX rc_drop_k_new ON rc_drop(k)")
        .unwrap();
    db.execute_for_session(sid, "DROP TABLE rc_drop_col").unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE rc_drop_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    )
    .unwrap();
    assert_rc_recreated_empty_and_post_ddl(&db, sid, "rc_drop", "rc_drop_col", 201, 700);
    db.rollback_transaction_for_session(sid).unwrap();

    assert_eq!(count(&db, "SELECT COUNT(*) FROM rc_ren"), 5);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_ren"), [150]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_col"), [150]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM rc_drop"), 5);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_drop"), [150]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_drop_col"), [150]);

    // 2. RENAME+CREATE and DROP+CREATE followed by COMMIT persists recreated tables.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "ALTER TABLE rc_ren RENAME TO rc_ren_old")
        .unwrap();
    db.execute_for_session(sid, "CREATE TABLE rc_ren (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute_for_session(sid, "CREATE INDEX rc_ren_k_new ON rc_ren(k)")
        .unwrap();
    db.execute_for_session(sid, "ALTER TABLE rc_col RENAME TO rc_col_old")
        .unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE rc_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    )
    .unwrap();
    assert_rc_recreated_empty_and_post_ddl(&db, sid, "rc_ren", "rc_col", 102, 550);

    db.execute_for_session(sid, "DROP TABLE rc_drop").unwrap();
    db.execute_for_session(sid, "CREATE TABLE rc_drop (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute_for_session(sid, "CREATE INDEX rc_drop_k_new ON rc_drop(k)")
        .unwrap();
    db.execute_for_session(sid, "DROP TABLE rc_drop_col").unwrap();
    db.execute_for_session(
        sid,
        "CREATE TABLE rc_drop_col (id INT PRIMARY KEY, k INT STORAGE COLUMNAR, v INT STORAGE COLUMNAR)",
    )
    .unwrap();
    assert_rc_recreated_empty_and_post_ddl(&db, sid, "rc_drop", "rc_drop_col", 202, 750);
    db.commit_transaction_for_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT id FROM rc_ren_old ORDER BY id"), [1, 2, 3, 4, 5]);
    assert_eq!(ids(&db, "SELECT id FROM rc_ren ORDER BY id"), [102]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_col"), [550]);
    assert_eq!(ids(&db, "SELECT id FROM rc_drop ORDER BY id"), [202]);
    assert_eq!(ids(&db, "SELECT SUM(v) FROM rc_drop_col"), [750]);
}

#[test]
fn limit_pushdown_respects_recreated_tables_across_repeatable_read_and_serializable() {
    for iso in [IsolationLevel::RepeatableRead, IsolationLevel::Serializable] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(&db, "CREATE TABLE lim_t (id INT PRIMARY KEY, v INT)");
        run(&db, "INSERT INTO lim_t VALUES (1, 10), (2, 20), (3, 30)");
        run(&db, "CREATE TABLE lim_d (id INT PRIMARY KEY, v INT)");
        run(&db, "INSERT INTO lim_d VALUES (1, 100), (2, 200)");

        let tx = db.begin_transaction_with(iso).unwrap();
        tx.execute("ALTER TABLE lim_t RENAME TO lim_u").unwrap();
        tx.execute("CREATE TABLE lim_t (id INT PRIMARY KEY, v INT)").unwrap();
        assert_eq!(tx.query("SELECT * FROM lim_t LIMIT 5", &[]).unwrap(), Vec::new());
        assert_eq!(tx.query("SELECT v FROM lim_t LIMIT 5", &[]).unwrap(), Vec::new());

        tx.execute("DROP TABLE lim_d").unwrap();
        tx.execute("CREATE TABLE lim_d (id INT PRIMARY KEY, v INT)").unwrap();
        assert_eq!(tx.query("SELECT * FROM lim_d LIMIT 5", &[]).unwrap(), Vec::new());
        assert_eq!(tx.query("SELECT v FROM lim_d LIMIT 5", &[]).unwrap(), Vec::new());

        tx.execute("INSERT INTO lim_t VALUES (9, 90)").unwrap();
        let rows = tx.query("SELECT id FROM lim_t LIMIT 5", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(int(&rows[0].values[0]), 9);
        tx.rollback().unwrap();
        assert_eq!(count(&db, "SELECT COUNT(*) FROM lim_t"), 3);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM lim_d"), 2);
    }
}

#[allow(clippy::too_many_lines)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg_and_mysql_read_committed_session_ddl_fast_paths_do_not_leak_hidden_rows() {
    use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE wire_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO wire_t VALUES (1, 10), (2, 20)");
    run(&db, "CREATE TABLE wire_d (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO wire_d VALUES (1, 30), (2, 40)");

    // PgServer (ReadCommitted by default)
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let srv_task = tokio::spawn(async move { server.serve_with_listener(listener).await });
    tokio::time::timeout(Duration::from_secs(15), async {
        let conn_str = format!("host=127.0.0.1 port={} user=postgres", addr.port());
        let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        let conn_task = tokio::spawn(conn);

        client
            .batch_execute(
                "BEGIN; ALTER TABLE wire_t RENAME TO wire_u; CREATE TABLE wire_t (id INT PRIMARY KEY, v INT); \
                 DROP TABLE wire_d; CREATE TABLE wire_d (id INT PRIMARY KEY, v INT);",
            )
            .await
            .unwrap();
        for tbl in ["wire_t", "wire_d"] {
            assert!(client
                .query(&format!("SELECT id FROM {tbl} ORDER BY v LIMIT 5"), &[])
                .await
                .unwrap()
                .is_empty());
            assert!(client
                .query(&format!("SELECT * FROM {tbl} LIMIT 5"), &[])
                .await
                .unwrap()
                .is_empty());
            let cnt: i64 = client
                .query_one(&format!("SELECT COUNT(*) FROM {tbl}"), &[])
                .await
                .unwrap()
                .get(0);
            assert_eq!(cnt, 0);
            let sum_msg = client
                .simple_query(&format!("SELECT SUM(v), AVG(v) FROM {tbl}"))
                .await
                .unwrap();
            let row = sum_msg
                .into_iter()
                .find_map(|m| match m {
                    tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
                    _ => None,
                })
                .unwrap();
            assert!(row.get(0).is_none());
            assert!(row.get(1).is_none());
        }
        client.batch_execute("ROLLBACK;").await.unwrap();
        let after_rb: i64 = client
            .query_one("SELECT COUNT(*) FROM wire_t", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(after_rb, 2);

        client
            .batch_execute(
                "BEGIN; ALTER TABLE wire_t RENAME TO wire_u; CREATE TABLE wire_t (id INT PRIMARY KEY, v INT); \
                 INSERT INTO wire_t VALUES (99, 999); COMMIT;",
            )
            .await
            .unwrap();
        let after_commit: i64 = client.query_one("SELECT SUM(v) FROM wire_t", &[]).await.unwrap().get(0);
        assert_eq!(after_commit, 999);

        drop(client);
        let _ = conn_task.await;
    })
    .await
    .unwrap();
    srv_task.abort();

    // MySqlHandler (explicitly set READ COMMITTED session isolation; DDL implicitly commits in MySQL,
    // so test ReadCommitted concurrent DDL isolation + ReadCommitted session DML fast-path gating)
    let sid_ddl = db.create_session("pg_ddl", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid_ddl).unwrap();
    db.execute_for_session(sid_ddl, "ALTER TABLE wire_d RENAME TO wire_d_old")
        .unwrap();
    db.execute_for_session(sid_ddl, "CREATE TABLE wire_d (id INT PRIMARY KEY, v INT)")
        .unwrap();

    let mut mysql = MiniMySqlClient::connect(Arc::clone(&db)).await;
    mysql
        .exec("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .await;
    mysql.exec("BEGIN").await;
    // Concurrent uncommitted DDL in another session must not hide committed rows in MySqlHandler.
    assert_eq!(
        mysql.query_rows("SELECT id FROM wire_d ORDER BY v LIMIT 5").await,
        vec![vec![Some("1".to_string())], vec![Some("2".to_string())]]
    );
    assert_eq!(mysql.query_rows("SELECT id FROM wire_d LIMIT 5").await.len(), 2);
    assert_eq!(
        mysql.query_rows("SELECT COUNT(*) FROM wire_d").await,
        vec![vec![Some("2".to_string())]]
    );
    assert_eq!(
        mysql.query_rows("SELECT SUM(v), AVG(v) FROM wire_d").await,
        vec![vec![Some("70".to_string()), Some("35".to_string())]]
    );

    // Once the concurrent session commits RENAME+CREATE, the same ReadCommitted MySqlHandler txn sees 0 rows.
    db.commit_transaction_for_session(sid_ddl).unwrap();
    assert_eq!(
        mysql.query_rows("SELECT id FROM wire_d ORDER BY v LIMIT 5").await,
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        mysql.query_rows("SELECT * FROM wire_d LIMIT 5").await,
        Vec::<Vec<Option<String>>>::new()
    );
    assert_eq!(
        mysql.query_rows("SELECT COUNT(*) FROM wire_d").await,
        vec![vec![Some("0".to_string())]]
    );
    assert_eq!(
        mysql.query_rows("SELECT SUM(v), AVG(v) FROM wire_d").await,
        vec![vec![None, None]]
    );
    mysql.exec("COMMIT").await;

    // Own staged DML inside MySqlHandler ReadCommitted transaction must bypass fast paths (incl. LIMIT).
    mysql.exec("BEGIN").await;
    mysql.exec("INSERT INTO wire_d VALUES (3, 50)").await;
    assert_eq!(
        mysql.query_rows("SELECT id FROM wire_d ORDER BY v LIMIT 5").await,
        vec![vec![Some("3".to_string())]]
    );
    assert_eq!(mysql.query_rows("SELECT id FROM wire_d LIMIT 5").await.len(), 1);
    assert_eq!(
        mysql.query_rows("SELECT COUNT(*) FROM wire_d").await,
        vec![vec![Some("1".to_string())]]
    );
    assert_eq!(
        mysql.query_rows("SELECT SUM(v) FROM wire_d").await,
        vec![vec![Some("50".to_string())]]
    );
    mysql.exec("ROLLBACK").await;
    assert_eq!(
        mysql.query_rows("SELECT COUNT(*) FROM wire_d").await,
        vec![vec![Some("0".to_string())]]
    );
}

#[test]
fn default_table_rename_column_then_rename_table_and_chained_savepoint_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE rc_t (id INT PRIMARY KEY, v INT, w TEXT)");
        run(&db, "CREATE INDEX rc_t_v ON rc_t(v)");
        run(&db, "INSERT INTO rc_t VALUES (1, 10, 'a'), (2, 20, 'b')");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE rc_t RENAME COLUMN v TO v2");
        run(&db, "ALTER TABLE rc_t RENAME TO rc_u");
        run(&db, "COMMIT");

        assert!(db.query("SELECT id FROM rc_t", &[]).is_err());
        assert_eq!(ids(&db, "SELECT id FROM rc_u ORDER BY id"), [1, 2]);
        assert_eq!(ids(&db, "SELECT v2 FROM rc_u ORDER BY id"), [10, 20]);
        assert_eq!(ids(&db, "SELECT id FROM rc_u WHERE v2 = 20"), [2]);

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE rc_u RENAME COLUMN v2 TO v3");
        run(&db, "SAVEPOINT sp1");
        run(&db, "ALTER TABLE rc_u RENAME COLUMN v3 TO v4");
        run(&db, "ALTER TABLE rc_u RENAME TO rc_v");
        run(&db, "ROLLBACK TO SAVEPOINT sp1");
        run(&db, "ALTER TABLE rc_u RENAME COLUMN v3 TO v5");
        run(&db, "ALTER TABLE rc_u RENAME TO rc_w");
        run(&db, "COMMIT");

        assert_eq!(ids(&db, "SELECT v5 FROM rc_w ORDER BY id"), [10, 20]);
        assert_eq!(ids(&db, "SELECT id FROM rc_w WHERE v5 = 10"), [1]);

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE rc_w RENAME COLUMN v5 TO v_tmp");
        run(&db, "ALTER TABLE rc_w RENAME TO rc_tmp");
        run(&db, "ROLLBACK");
        assert_eq!(ids(&db, "SELECT v5 FROM rc_w ORDER BY id"), [10, 20]);
    }

    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(ids(&reopened, "SELECT v5 FROM rc_w ORDER BY id"), [10, 20]);
    assert_eq!(ids(&reopened, "SELECT id FROM rc_w WHERE v5 = 20"), [2]);
    assert_eq!(sorted_notes(&reopened, "SELECT w FROM rc_w"), vec!["a", "b"]);
}

#[allow(clippy::too_many_lines)]
#[test]
fn columnar_and_dictionary_rename_column_and_rename_table_interactions() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(
            &db,
            "CREATE TABLE col_empty (id INT PRIMARY KEY, c_col INT STORAGE COLUMNAR, c_dict TEXT STORAGE DICTIONARY)",
        );
        run(
            &db,
            "CREATE TABLE col_t (id INT PRIMARY KEY, c_col INT, c_dict TEXT, c_def INT)",
        );
        run(
            &db,
            "INSERT INTO col_t VALUES (1, 10, 'alpha', 100), (2, 20, 'beta', 200), (3, 30, 'alpha', 300)",
        );
        run(&db, "ALTER TABLE col_t ALTER COLUMN c_col SET STORAGE COLUMNAR");
        run(&db, "ALTER TABLE col_t ALTER COLUMN c_dict SET STORAGE DICTIONARY");
        assert!(
            db.storage.db().get(b"dict:col_t:c_dict").unwrap().is_some(),
            "dict:col_t:c_dict must be persisted"
        );
        assert!(
            db.storage.db().get(b"col:col_t:c_col:0").unwrap().is_some(),
            "col:col_t:c_col:0 must be persisted"
        );
        // Trigger columnar sidecar & zone-map scan (pure-columnar aggregate/projection
        // routes through `scan_column_batches_pruned` and backfills `colzm:`).
        assert_eq!(ids(&db, "SELECT SUM(c_col) FROM col_t WHERE c_col > 15"), [50]);
        assert_eq!(
            ids(&db, "SELECT c_col FROM col_t WHERE c_col > 15 ORDER BY c_col"),
            [20, 30]
        );
        assert_eq!(ids(&db, "SELECT id FROM col_t WHERE c_col > 15 ORDER BY id"), [2, 3]);
        assert!(
            db.storage.db().get(b"colzm:col_t:c_col").unwrap().is_some(),
            "colzm:col_t:c_col must be persisted after pruned scan"
        );
        assert_eq!(
            sorted_notes(&db, "SELECT c_dict FROM col_t"),
            vec!["alpha", "alpha", "beta"]
        );

        // 1. Empty Columnar/Dictionary table: RENAME COLUMN -> RENAME TO -> COMMIT.
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_empty RENAME COLUMN c_col TO c_col2");
        run(&db, "ALTER TABLE col_empty RENAME COLUMN c_dict TO c_dict2");
        run(&db, "ALTER TABLE col_empty RENAME TO col_empty2");
        run(&db, "COMMIT");
        run(&db, "INSERT INTO col_empty2 VALUES (1, 42, 'z')");
        assert_eq!(ids(&db, "SELECT c_col2 FROM col_empty2"), [42]);
        assert_eq!(sorted_notes(&db, "SELECT c_dict2 FROM col_empty2"), vec!["z"]);

        // 2. Populated Columnar/Dictionary table renaming a Default column then RENAME TO.
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_t RENAME COLUMN c_def TO c_def2");
        run(&db, "ALTER TABLE col_t RENAME TO col_t2");
        run(&db, "COMMIT");
        assert_eq!(ids(&db, "SELECT id FROM col_t2 WHERE c_col > 15 ORDER BY id"), [2, 3]);
        assert_eq!(ids(&db, "SELECT c_def2 FROM col_t2 ORDER BY id"), [100, 200, 300]);
        assert_eq!(
            sorted_notes(&db, "SELECT c_dict FROM col_t2"),
            vec!["alpha", "alpha", "beta"]
        );

        // 3. Chained RENAME COLUMN -> RENAME COLUMN on populated Columnar & Dictionary + SAVEPOINT.
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_col TO c_col2");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_col2 TO c_col3");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_dict TO c_dict2");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_dict2 TO c_dict3");
        run(&db, "SAVEPOINT sp");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_col3 TO c_col_bad");
        run(&db, "ROLLBACK TO SAVEPOINT sp");
        run(&db, "COMMIT");
        assert_eq!(ids(&db, "SELECT id FROM col_t2 WHERE c_col3 = 20"), [2]);
        assert_eq!(ids(&db, "SELECT SUM(c_col3) FROM col_t2 WHERE c_col3 > 15"), [50]);
        assert_eq!(
            sorted_notes(&db, "SELECT c_dict3 FROM col_t2"),
            vec!["alpha", "alpha", "beta"]
        );

        // 4. Populated non-default RENAME COLUMN + RENAME TO fails closed (0A000) in both orders.
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_col3 TO c_col4");
        let err_fwd = db
            .execute("ALTER TABLE col_t2 RENAME TO col_t3")
            .expect_err("RENAME TO after populated columnar RENAME COLUMN must refuse");
        assert_eq!(sqlstate_for_error(&err_fwd), "0A000", "{err_fwd}");
        run(&db, "ROLLBACK");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_t2 RENAME COLUMN c_dict3 TO c_dict4");
        let err_dict = db
            .execute("ALTER TABLE col_t2 RENAME TO col_t3")
            .expect_err("RENAME TO after populated dictionary RENAME COLUMN must refuse");
        assert_eq!(sqlstate_for_error(&err_dict), "0A000", "{err_dict}");
        run(&db, "ROLLBACK");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE col_t2 RENAME TO col_t3");
        let err_rev = db
            .execute("ALTER TABLE col_t3 RENAME COLUMN c_col3 TO c_col4")
            .expect_err("columnar RENAME COLUMN after RENAME TO must refuse");
        assert_eq!(sqlstate_for_error(&err_rev), "0A000", "{err_rev}");
        run(&db, "ROLLBACK");
    }

    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(ids(&reopened, "SELECT c_col2 FROM col_empty2"), [42]);
    assert_eq!(ids(&reopened, "SELECT id FROM col_t2 WHERE c_col3 = 20"), [2]);
    assert_eq!(ids(&reopened, "SELECT SUM(c_col3) FROM col_t2 WHERE c_col3 > 15"), [50]);
    assert_eq!(
        sorted_notes(&reopened, "SELECT c_dict3 FROM col_t2"),
        vec!["alpha", "alpha", "beta"]
    );
}

#[cfg(feature = "encryption")]
#[test]
fn tde_recreated_table_pk_unique_rename_column_cluster_and_reopen() {
    use heliosdb_nano::{Config, KeySource};

    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("tde_probe3.key");
    std::fs::write(&key_path, "0123456789abcdef".repeat(4)).unwrap();

    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().join("db"));
    cfg.encryption.enabled = true;
    cfg.encryption.key_source = KeySource::File(key_path);

    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        run(&db, "CREATE TABLE tde_u (id INT PRIMARY KEY, v TEXT)");
        run(&db, "INSERT INTO tde_u VALUES (1, 'old')");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE tde_u RENAME TO tde_u2");
        run(&db, "CREATE TABLE tde_u (id INT, v TEXT)");
        run(&db, "INSERT INTO tde_u VALUES (10, 'new')");
        run(&db, "ALTER TABLE tde_u ADD PRIMARY KEY (id)");
        run(&db, "CREATE UNIQUE INDEX tde_u_v_uq ON tde_u (v)");
        run(&db, "ALTER TABLE tde_u RENAME COLUMN v TO v2");
        run(&db, "CLUSTER tde_u USING tde_u_v_uq");
        run(&db, "COMMIT");

        let cross_err = db
            .execute("CLUSTER tde_u2 USING tde_u_v_uq")
            .expect_err("CLUSTER tde_u2 USING tde_u_v_uq must fail 42704");
        assert_eq!(sqlstate_for_error(&cross_err), "42704", "{cross_err}");

        let dup_err = db
            .execute("INSERT INTO tde_u VALUES (11, 'new')")
            .expect_err("tde_u_v_uq must enforce uniqueness");
        assert_eq!(sqlstate_for_error(&dup_err), "23505", "{dup_err}");

        assert_eq!(ids(&db, "SELECT id FROM tde_u ORDER BY id"), [10]);
        assert_eq!(sorted_notes(&db, "SELECT v2 FROM tde_u"), vec!["new"]);
        assert_eq!(ids(&db, "SELECT id FROM tde_u2 ORDER BY id"), [1]);
        assert_eq!(sorted_notes(&db, "SELECT v FROM tde_u2"), vec!["old"]);
    }

    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    assert_eq!(ids(&reopened, "SELECT id FROM tde_u ORDER BY id"), [10]);
    assert_eq!(sorted_notes(&reopened, "SELECT v2 FROM tde_u"), vec!["new"]);
    assert_eq!(ids(&reopened, "SELECT id FROM tde_u2 ORDER BY id"), [1]);
    let pk_dup = reopened
        .execute("INSERT INTO tde_u VALUES (10, 'other')")
        .expect_err("reopened PK must enforce uniqueness");
    assert_eq!(sqlstate_for_error(&pk_dup), "23505", "{pk_dup}");
    let uq_dup = reopened
        .execute("INSERT INTO tde_u VALUES (12, 'new')")
        .expect_err("reopened unique index must enforce uniqueness");
    assert_eq!(sqlstate_for_error(&uq_dup), "23505", "{uq_dup}");
    run(&reopened, "CLUSTER tde_u");
}

#[test]
fn add_foreign_key_then_rename_to_registers_and_backfills_correctly() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    // 1. Txn-created table: CREATE TABLE -> ADD FK -> RENAME TO -> COMMIT.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_new (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_new ADD CONSTRAINT c_new_pid_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ALTER TABLE c_new RENAME TO c_new2");
    run(&db, "COMMIT");
    assert!(
        db.storage.art_indexes().list_table_indexes("c_new").is_empty(),
        "old name must not retain stranded FK index"
    );
    assert!(
        db.storage
            .art_indexes()
            .list_table_indexes("c_new2")
            .iter()
            .any(|(n, _, _)| n == "c_new2_pid_fk"),
        "renamed table must own FK index"
    );
    run(&db, "INSERT INTO c_new2 VALUES (1, 10)");
    let fk_err = db
        .execute("INSERT INTO c_new2 VALUES (2, 999)")
        .expect_err("FK enforcement must reject missing parent");
    assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");
    assert_eq!(ids(&db, "SELECT id FROM c_new2 WHERE pid = 10"), [1]);

    // 2. Pre-existing committed table with rows: ADD FK -> RENAME TO -> recreate old -> COMMIT.
    run(&db, "CREATE TABLE c_old (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO c_old VALUES (1, 10), (2, 20)");
    run(&db, "BEGIN");
    run(
        &db,
        "ALTER TABLE c_old ADD CONSTRAINT c_old_pid_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ALTER TABLE c_old RENAME TO c_old2");
    run(&db, "CREATE TABLE c_old (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO c_old VALUES (50, 10)");
    run(&db, "COMMIT");
    assert_eq!(
        ids(&db, "SELECT id FROM c_old2 WHERE pid = 10 ORDER BY id"),
        [1],
        "FK index on c_old2 must contain c_old's pre-existing rows and NOT recreated c_old's rows"
    );
    assert_eq!(ids(&db, "SELECT id FROM c_old2 WHERE pid = 20"), [2]);
    let fk_err2 = db
        .execute("INSERT INTO c_old2 VALUES (3, 999)")
        .expect_err("FK enforcement must reject missing parent on c_old2");
    assert_eq!(sqlstate_for_error(&fk_err2), "23503", "{fk_err2}");

    // 3. Savepoint rollback of RENAME TO after ADD FK, and full ROLLBACK.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_sp (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_sp ADD CONSTRAINT c_sp_pid_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "SAVEPOINT sp1");
    run(&db, "ALTER TABLE c_sp RENAME TO c_sp2");
    run(&db, "ROLLBACK TO SAVEPOINT sp1");
    run(&db, "COMMIT");
    assert_eq!(db.storage.art_indexes().list_table_indexes("c_sp2"), Vec::new());
    assert!(db
        .storage
        .art_indexes()
        .list_table_indexes("c_sp")
        .iter()
        .any(|(n, _, _)| n == "c_sp_pid_fk"));

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_rb (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_rb ADD CONSTRAINT c_rb_pid_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ALTER TABLE c_rb RENAME TO c_rb2");
    run(&db, "ROLLBACK");
    assert_eq!(db.storage.art_indexes().list_table_indexes("c_rb"), Vec::new());
    assert_eq!(db.storage.art_indexes().list_table_indexes("c_rb2"), Vec::new());
}

#[test]
fn savepoint_rollback_after_staged_insert_and_add_fk_keeps_pk_and_unique_intact() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_sp_ins (id INT PRIMARY KEY, pid INT, u INT UNIQUE)");
    run(&db, "INSERT INTO c_sp_ins VALUES (1, 10, 100)");
    run(&db, "SAVEPOINT sp_before_fk");
    run(
        &db,
        "ALTER TABLE c_sp_ins ADD CONSTRAINT c_sp_ins_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ROLLBACK TO SAVEPOINT sp_before_fk");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM c_sp_ins WHERE id = 1"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM c_sp_ins WHERE u = 100"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM c_sp_ins ORDER BY id"), [1]);

    let pk_dup = db
        .execute("INSERT INTO c_sp_ins VALUES (1, 20, 200)")
        .expect_err("pre-savepoint PK must stay enforced");
    assert_eq!(sqlstate_for_error(&pk_dup), "23505", "{pk_dup}");
    let uq_dup = db
        .execute("INSERT INTO c_sp_ins VALUES (2, 20, 100)")
        .expect_err("pre-savepoint UNIQUE must stay enforced");
    assert_eq!(sqlstate_for_error(&uq_dup), "23505", "{uq_dup}");

    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("c_sp_ins")
            .iter()
            .any(|(n, _, _)| n == "c_sp_ins_fk"),
        "rolled-back FK index must not survive"
    );
}

#[test]
fn savepoint_rollback_after_staged_insert_and_add_pk_or_unique() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Subcase A: ADD PRIMARY KEY over staged INSERT with an existing UNIQUE index.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_pk (id INT, v INT UNIQUE)");
    run(&db, "INSERT INTO t_pk VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE t_pk ADD PRIMARY KEY (id)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM t_pk WHERE v = 10"), [1]);
    let uq_dup = db
        .execute("INSERT INTO t_pk VALUES (2, 10)")
        .expect_err("pre-savepoint UNIQUE must stay enforced");
    assert_eq!(sqlstate_for_error(&uq_dup), "23505", "{uq_dup}");
    run(&db, "INSERT INTO t_pk VALUES (1, 20)");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("t_pk")
            .iter()
            .any(|(n, _, _)| n == "t_pk_pkey"),
        "rolled-back PK index must not survive"
    );

    // Subcase B: ADD UNIQUE over staged INSERT with an existing PRIMARY KEY index.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_uq (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO t_uq VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE t_uq ADD CONSTRAINT t_uq_v UNIQUE (v)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM t_uq WHERE id = 1"), [1]);
    let pk_dup = db
        .execute("INSERT INTO t_uq VALUES (1, 20)")
        .expect_err("pre-savepoint PK must stay enforced");
    assert_eq!(sqlstate_for_error(&pk_dup), "23505", "{pk_dup}");
    run(&db, "INSERT INTO t_uq VALUES (2, 10)");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("t_uq")
            .iter()
            .any(|(n, _, _)| n == "t_uq_v"),
        "rolled-back UNIQUE index must not survive"
    );
}

#[allow(clippy::too_many_lines)]
#[test]
fn savepoint_nested_add_constraint_and_rename_column_over_staged_inserts() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    // 1. Nested savepoints rolled back all the way to sp1.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_nest (id INT PRIMARY KEY, v INT, pid INT)");
    run(&db, "INSERT INTO t_nest VALUES (1, 10, 10)");
    run(&db, "SAVEPOINT sp1");
    run(&db, "ALTER TABLE t_nest ADD CONSTRAINT t_nest_v_uq UNIQUE (v)");
    run(&db, "INSERT INTO t_nest VALUES (2, 20, 10)");
    run(&db, "SAVEPOINT sp2");
    run(
        &db,
        "ALTER TABLE t_nest ADD CONSTRAINT t_nest_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "INSERT INTO t_nest VALUES (3, 30, 10)");
    run(&db, "ROLLBACK TO SAVEPOINT sp2");
    run(&db, "ROLLBACK TO SAVEPOINT sp1");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM t_nest ORDER BY id"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM t_nest WHERE id = 1"), [1]);
    let pk_dup = db
        .execute("INSERT INTO t_nest VALUES (1, 99, 10)")
        .expect_err("PK must stay enforced");
    assert_eq!(sqlstate_for_error(&pk_dup), "23505", "{pk_dup}");
    let idxs = db.storage.art_indexes().list_table_indexes("t_nest");
    assert_eq!(idxs.len(), 1, "only PK must remain: {idxs:?}");

    // 2. Keep constraints across inner ROLLBACK TO sp2.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_keep (id INT PRIMARY KEY, v INT, pid INT)");
    run(&db, "INSERT INTO t_keep VALUES (1, 10, 10)");
    run(&db, "SAVEPOINT sp1");
    run(&db, "ALTER TABLE t_keep ADD CONSTRAINT t_keep_v_uq UNIQUE (v)");
    run(&db, "INSERT INTO t_keep VALUES (2, 20, 10)");
    run(&db, "SAVEPOINT sp2");
    run(
        &db,
        "ALTER TABLE t_keep ADD CONSTRAINT t_keep_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "INSERT INTO t_keep VALUES (3, 30, 10)");
    run(&db, "ROLLBACK TO SAVEPOINT sp2");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM t_keep ORDER BY id"), [1, 2]);
    let uq_dup = db
        .execute("INSERT INTO t_keep VALUES (4, 10, 10)")
        .expect_err("t_keep_v_uq must stay enforced");
    assert_eq!(sqlstate_for_error(&uq_dup), "23505", "{uq_dup}");
    run(&db, "INSERT INTO t_keep VALUES (4, 40, 20)");
    assert_eq!(ids(&db, "SELECT id FROM t_keep ORDER BY id"), [1, 2, 4]);
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("t_keep")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "rolled-back FK must remain absent"
    );

    // 3. RENAME COLUMN before ADD CONSTRAINT + SAVEPOINT.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_rc (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO t_rc VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE t_rc RENAME COLUMN v TO v2");
    run(&db, "ALTER TABLE t_rc ADD CONSTRAINT t_rc_uq UNIQUE (v2)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT v FROM t_rc WHERE id = 1"), [10]);
    assert_eq!(
        db.storage
            .art_indexes()
            .list_table_indexes("t_rc")
            .into_iter()
            .filter(|(_, k, _)| *k == ArtIndexType::Unique)
            .count(),
        0
    );

    // 4. ADD CONSTRAINT before RENAME COLUMN + SAVEPOINT.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t_rc2 (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO t_rc2 VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE t_rc2 ADD CONSTRAINT t_rc2_uq UNIQUE (v)");
    run(&db, "ALTER TABLE t_rc2 RENAME COLUMN v TO v2");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT v FROM t_rc2 WHERE id = 1"), [10]);
    assert_eq!(
        db.storage
            .art_indexes()
            .list_table_indexes("t_rc2")
            .into_iter()
            .filter(|(_, k, _)| *k == ArtIndexType::Unique)
            .count(),
        0
    );

    // 5. Committed row + staged INSERT/UPDATE + ADD UNIQUE + RENAME COLUMN + full ROLLBACK.
    run(&db, "CREATE TABLE t_rb (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO t_rb VALUES (0, 99)");
    run(&db, "BEGIN");
    run(&db, "INSERT INTO t_rb VALUES (1, 99)");
    run(&db, "UPDATE t_rb SET v = 10 WHERE id = 1");
    run(&db, "ALTER TABLE t_rb ADD CONSTRAINT t_rb_uq UNIQUE (v)");
    run(&db, "ALTER TABLE t_rb RENAME COLUMN v TO v2");
    run(&db, "ROLLBACK");

    assert_eq!(ids(&db, "SELECT id FROM t_rb ORDER BY id"), [0]);
    assert_eq!(ids(&db, "SELECT v FROM t_rb WHERE id = 0"), [99]);
    assert_eq!(
        db.storage
            .art_indexes()
            .list_table_indexes("t_rb")
            .into_iter()
            .filter(|(_, k, _)| *k == ArtIndexType::Unique)
            .count(),
        0
    );
}

#[allow(clippy::too_many_lines)]
#[test]
fn rename_create_same_fk_name_and_auto_fk_name_both_get_fk_indexes() {
    use heliosdb_nano::storage::ArtIndexType;

    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
        run(&db, "INSERT INTO p VALUES (10), (20)");

        run(&db, "CREATE TABLE c_rc (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c_rc ADD CONSTRAINT c_rc_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO c_rc VALUES (1, 10)");

        run(&db, "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)");
        run(&db, "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)");
        run(&db, "INSERT INTO c_auto VALUES (1, 10)");

        // RENAME + CREATE reusing both named FK and auto-named FK in the same txn.
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE c_rc RENAME TO c_rc2");
        run(&db, "CREATE TABLE c_rc (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c_rc ADD CONSTRAINT c_rc_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO c_rc VALUES (2, 20)");

        run(&db, "ALTER TABLE c_auto RENAME TO c_auto2");
        run(&db, "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)");
        run(&db, "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)");
        run(&db, "INSERT INTO c_auto VALUES (2, 20)");
        run(&db, "COMMIT");

        for tbl in ["c_rc", "c_rc2", "c_auto", "c_auto2"] {
            let idxs = db.storage.art_indexes().list_table_indexes(tbl);
            assert!(
                idxs.iter()
                    .any(|(_, kind, cols)| *kind == ArtIndexType::PrimaryKey && cols == &["id"]),
                "{tbl} missing PK index: {idxs:?}"
            );
            assert!(
                idxs.iter()
                    .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid"]),
                "{tbl} missing FK index: {idxs:?}"
            );
        }

        assert_eq!(ids(&db, "SELECT id FROM c_rc WHERE pid = 20"), [2]);
        assert_eq!(ids(&db, "SELECT id FROM c_rc2 WHERE pid = 10"), [1]);
        assert_eq!(ids(&db, "SELECT id FROM c_auto WHERE pid = 20"), [2]);
        assert_eq!(ids(&db, "SELECT id FROM c_auto2 WHERE pid = 10"), [1]);

        let fk_err = db
            .execute("INSERT INTO c_rc VALUES (3, 999)")
            .expect_err("recreated c_rc must enforce FK");
        assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");
        let del_err = db
            .execute("DELETE FROM p WHERE id = 20")
            .expect_err("parent delete referenced by c_rc must fail");
        assert_eq!(sqlstate_for_error(&del_err), "23503", "{del_err}");

        // Cross-table same FK constraint name.
        run(&db, "CREATE TABLE t1 (id INT PRIMARY KEY, pid INT)");
        run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE t1 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(
            &db,
            "ALTER TABLE t2 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        assert!(db
            .storage
            .art_indexes()
            .list_table_indexes("t1")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
        assert!(db
            .storage
            .art_indexes()
            .list_table_indexes("t2")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));

        // Savepoint rollback and full rollback of RENAME + CREATE + ADD FK.
        run(&db, "BEGIN");
        run(&db, "SAVEPOINT sp");
        run(&db, "ALTER TABLE t1 RENAME TO t1_old");
        run(&db, "CREATE TABLE t1 (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE t1 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "ROLLBACK TO SAVEPOINT sp");
        run(&db, "COMMIT");
        assert_eq!(db.storage.art_indexes().list_table_indexes("t1_old"), Vec::new());

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE t2 RENAME TO t2_old");
        run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE t2 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "ROLLBACK");
        assert_eq!(db.storage.art_indexes().list_table_indexes("t2_old"), Vec::new());
    }

    // Reopen must preserve and backfill FK indexes for both c_rc and c_rc2.
    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    for tbl in ["c_rc", "c_rc2", "c_auto", "c_auto2"] {
        assert!(
            reopened
                .storage
                .art_indexes()
                .list_table_indexes(tbl)
                .iter()
                .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid"]),
            "after reopen, {tbl} missing FK index"
        );
    }
    assert_eq!(ids(&reopened, "SELECT id FROM c_rc WHERE pid = 20"), [2]);
    assert_eq!(ids(&reopened, "SELECT id FROM c_rc2 WHERE pid = 10"), [1]);
}

#[allow(clippy::too_many_lines)]
#[test]
fn drop_constraint_fk_retires_art_index_across_rename_readd_and_savepoint() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p_dc (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p_dc VALUES (10), (20), (30)");

    // Case A: simple DROP CONSTRAINT retires the FK ART index.
    run(&db, "CREATE TABLE c_dc (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_dc ADD CONSTRAINT c_dc_fk FOREIGN KEY (pid) REFERENCES p_dc(id)",
    );
    run(&db, "ALTER TABLE c_dc DROP CONSTRAINT c_dc_fk");
    assert_eq!(
        db.storage.art_indexes().list_table_indexes("c_dc"),
        vec![(
            "c_dc_pkey".to_string(),
            ArtIndexType::PrimaryKey,
            vec!["id".to_string()]
        )]
    );
    run(&db, "INSERT INTO c_dc VALUES (1, 999)");

    // Case B: same-txn DROP + ADD under the same name on a different column, plus multi-clause & DROP->ADD->DROP.
    run(&db, "CREATE TABLE c_dc2 (id INT PRIMARY KEY, pid1 INT, pid2 INT)");
    run(
        &db,
        "ALTER TABLE c_dc2 ADD CONSTRAINT same_fk FOREIGN KEY (pid1) REFERENCES p_dc(id)",
    );
    run(&db, "INSERT INTO c_dc2 VALUES (1, 10, 20)");
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE c_dc2 DROP CONSTRAINT same_fk");
    run(
        &db,
        "ALTER TABLE c_dc2 ADD CONSTRAINT same_fk FOREIGN KEY (pid2) REFERENCES p_dc(id)",
    );
    run(&db, "COMMIT");

    let dc2_idxs = db.storage.art_indexes().list_table_indexes("c_dc2");
    assert_eq!(dc2_idxs.len(), 2, "expected PK + single FK: {dc2_idxs:?}");
    assert!(
        dc2_idxs
            .iter()
            .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid2"]),
        "expected FK on pid2: {dc2_idxs:?}"
    );
    assert!(
        !dc2_idxs
            .iter()
            .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid1"]),
        "old FK on pid1 leaked: {dc2_idxs:?}"
    );
    assert_eq!(ids(&db, "SELECT id FROM c_dc2 WHERE pid2 = 20"), [1]);
    run(&db, "DELETE FROM p_dc WHERE id = 10");
    run(&db, "INSERT INTO p_dc VALUES (10)");
    let del_err = db
        .execute("DELETE FROM p_dc WHERE id = 20")
        .expect_err("pid2 FK must prevent deleting parent 20");
    assert_eq!(sqlstate_for_error(&del_err), "23503", "{del_err}");

    // Multi-clause DROP + ADD in one ALTER TABLE, then DROP -> ADD -> DROP.
    run(
        &db,
        "ALTER TABLE c_dc2 DROP CONSTRAINT same_fk, ADD CONSTRAINT same_fk FOREIGN KEY (pid1) REFERENCES p_dc(id)",
    );
    let dc2_idxs2 = db.storage.art_indexes().list_table_indexes("c_dc2");
    assert!(dc2_idxs2
        .iter()
        .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid1"]));
    assert!(!dc2_idxs2
        .iter()
        .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid2"]));

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE c_dc2 DROP CONSTRAINT same_fk");
    run(
        &db,
        "ALTER TABLE c_dc2 ADD CONSTRAINT same_fk FOREIGN KEY (pid2) REFERENCES p_dc(id)",
    );
    run(&db, "ALTER TABLE c_dc2 DROP CONSTRAINT same_fk");
    run(&db, "COMMIT");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("c_dc2")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "DROP->ADD->DROP must leave zero FK indexes"
    );

    // Case C: DROP CONSTRAINT after RENAME TO + SAVEPOINT rollback.
    run(&db, "CREATE TABLE c_r (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c_r ADD CONSTRAINT c_r_fk FOREIGN KEY (pid) REFERENCES p_dc(id)",
    );
    run(&db, "INSERT INTO c_r VALUES (1, 20)");
    run(&db, "ALTER TABLE c_r RENAME TO c_r2");
    run(&db, "BEGIN");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE c_r2 DROP CONSTRAINT c_r_fk");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert!(
        db.storage
            .art_indexes()
            .list_table_indexes("c_r2")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "FK index must survive SAVEPOINT rollback of DROP CONSTRAINT"
    );
    let fk_err = db
        .execute("INSERT INTO c_r2 VALUES (2, 999)")
        .expect_err("FK must still enforce after SAVEPOINT rollback");
    assert_eq!(sqlstate_for_error(&fk_err), "23503", "{fk_err}");

    run(&db, "ALTER TABLE c_r2 DROP CONSTRAINT c_r_fk");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("c_r2")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "post-rename DROP CONSTRAINT must retire renamed FK index"
    );
    run(&db, "INSERT INTO c_r2 VALUES (2, 999)");

    // Case D: txn-created DROP+RENAME in both orders.
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t1 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE t1 ADD CONSTRAINT t1_fk FOREIGN KEY (pid) REFERENCES p_dc(id)",
    );
    run(&db, "ALTER TABLE t1 DROP CONSTRAINT t1_fk");
    run(&db, "ALTER TABLE t1 RENAME TO t1_b");
    run(&db, "COMMIT");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("t1_b")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "DROP before RENAME on txn-created table must not resurrect FK index"
    );

    run(&db, "BEGIN");
    run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE t2 ADD CONSTRAINT t2_fk FOREIGN KEY (pid) REFERENCES p_dc(id)",
    );
    run(&db, "ALTER TABLE t2 RENAME TO t2_b");
    run(&db, "ALTER TABLE t2_b DROP CONSTRAINT t2_fk");
    run(&db, "COMMIT");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("t2_b")
            .iter()
            .any(|(_, kind, _)| *kind == ArtIndexType::ForeignKey),
        "RENAME before DROP on txn-created table must not leak FK index"
    );
}

#[test]
fn escrow_update_before_drop_create_does_not_resurrect_session() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_same (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_same VALUES (1, 100)");
    run(&db, "CREATE TABLE esc_mis (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_mis VALUES (1, 100)");

    let sid = db.create_session("esc_sess", IsolationLevel::ReadCommitted).unwrap();

    // Variant A: same-schema DROP + CREATE after escrow UPDATE.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_same").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_same (id INT PRIMARY KEY, v INT)")
        .unwrap();
    assert_eq!(
        db.query_in_session(sid, "SELECT * FROM esc_same", &[]).unwrap(),
        Vec::new()
    );
    db.commit_transaction_for_session(sid).unwrap();

    assert_eq!(db.query("SELECT * FROM esc_same", &[]).unwrap(), Vec::new());
    assert_eq!(count(&db, "SELECT COUNT(*) FROM esc_same"), 0);
    run(&db, "INSERT INTO esc_same VALUES (1, 7)");
    assert_eq!(ids(&db, "SELECT v FROM esc_same WHERE id = 1"), [7]);

    // Variant B: mismatched-schema DROP + CREATE after escrow UPDATE.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_mis SET v = v + $1 WHERE id = $2",
        &[Value::Int4(25), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_mis").unwrap();
    db.execute_for_session(sid, "CREATE TABLE esc_mis (id INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();

    assert_eq!(db.query("SELECT * FROM esc_mis", &[]).unwrap(), Vec::new());
    assert_eq!(count(&db, "SELECT COUNT(*) FROM esc_mis"), 0);
    run(&db, "INSERT INTO esc_mis VALUES (1, 'fresh')");
    assert_eq!(sorted_notes(&db, "SELECT label FROM esc_mis"), vec!["fresh"]);

    // Variant C: SAVEPOINT around DROP TABLE preserves pre-savepoint escrow UPDATE on ROLLBACK TO.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(10), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp_drop").unwrap();
    db.execute_for_session(sid, "DROP TABLE esc_same").unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp_drop").unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM esc_same WHERE id = 1"), [17]);

    // Variant D: escrow UPDATE refuses RENAME TO and ADD CHECK with 0A000, and promotes on ADD COLUMN.
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    let ren_err = db
        .execute_for_session(sid, "ALTER TABLE esc_same RENAME TO esc_renamed")
        .expect_err("RENAME TO over staged escrow delta must be refused");
    assert_eq!(sqlstate_for_error(&ren_err), "0A000", "{ren_err}");
    assert!(
        ren_err.to_string().contains(heliosdb_nano::DDL_OVER_STAGED_ROWS_MARKER),
        "{ren_err}"
    );
    db.rollback_transaction_for_session(sid).unwrap();

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(5), Value::Int4(1)],
    )
    .unwrap();
    let chk_err = db
        .execute_for_session(sid, "ALTER TABLE esc_same ADD CONSTRAINT esc_chk CHECK (v > 0)")
        .expect_err("ADD CHECK over staged escrow delta must be refused");
    assert_eq!(sqlstate_for_error(&chk_err), "0A000", "{chk_err}");
    db.rollback_transaction_for_session(sid).unwrap();

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_same SET v = v + $1 WHERE id = $2",
        &[Value::Int4(3), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "ALTER TABLE esc_same ADD COLUMN extra INT DEFAULT 9")
        .unwrap();
    db.commit_transaction_for_session(sid).unwrap();
    assert_eq!(ids(&db, "SELECT v FROM esc_same WHERE id = 1"), [20]);
    assert_eq!(ids(&db, "SELECT extra FROM esc_same WHERE id = 1"), [9]);

    db.destroy_session(sid).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn escrow_update_before_drop_create_pg_wire() {
    use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
    use std::sync::Arc;

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE esc_pg (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_pg VALUES (1, 100)");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    let srv_task = tokio::spawn(async move { server.serve_with_listener(listener).await });

    tokio::time::timeout(Duration::from_secs(15), async {
        let conn_str = format!("host=127.0.0.1 port={} user=postgres", addr.port());
        let (client, conn) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls).await.unwrap();
        let conn_task = tokio::spawn(conn);

        client.batch_execute("BEGIN").await.unwrap();
        client
            .execute("UPDATE esc_pg SET v = v + $1 WHERE id = $2", &[&25i32, &1i32])
            .await
            .unwrap();
        client
            .batch_execute("DROP TABLE esc_pg; CREATE TABLE esc_pg (id INT PRIMARY KEY, label TEXT); COMMIT;")
            .await
            .unwrap();

        assert!(client
            .query("SELECT id, label FROM esc_pg", &[])
            .await
            .unwrap()
            .is_empty());
        let cnt: i64 = client
            .query_one("SELECT COUNT(*) FROM esc_pg", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(cnt, 0);

        client
            .execute("INSERT INTO esc_pg VALUES (1, 'ok')", &[])
            .await
            .unwrap();
        let row = client.query_one("SELECT id, label FROM esc_pg", &[]).await.unwrap();
        let id: i32 = row.get(0);
        let label: String = row.get(1);
        assert_eq!((id, label.as_str()), (1, "ok"));

        drop(client);
        let _ = conn_task.await;
    })
    .await
    .unwrap();
    srv_task.abort();
}

#[test]
fn scan_table_with_limit_and_offset_stop_at_prefix_end_when_masked_or_empty() {
    use heliosdb_nano::storage::ddl_journal::{self, DdlJournal, StatementRecord};
    use std::sync::Arc;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE z_empty (id INT PRIMARY KEY, v INT)");
    run(&db, "CREATE TABLE z_masked (id INT PRIMARY KEY, v INT)");
    let vals: String = (1..=10).map(|i| format!("({i}, {i})")).collect::<Vec<_>>().join(",");
    run(&db, &format!("INSERT INTO z_masked VALUES {vals}"));
    run(&db, "CREATE TABLE zz_after (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO zz_after VALUES (1, 100), (2, 200)");

    // 1. Direct storage scan under bound DdlJournal with row_mask covering all rows of z_masked.
    let journal = Arc::new(DdlJournal::new(1));
    journal
        .record_statement(
            &db.storage,
            StatementRecord {
                row_mask: Some(("z_masked".to_string(), 10)),
                ..Default::default()
            },
        )
        .unwrap();
    {
        let _guard = ddl_journal::bind(Arc::clone(&journal));
        assert_eq!(db.storage.scan_table_with_limit("z_empty", 5).unwrap(), Vec::new());
        assert_eq!(db.storage.scan_table_with_limit("z_masked", 5).unwrap(), Vec::new());
        assert_eq!(
            db.storage.scan_table_with_offset_limit("z_masked", 2, 5).unwrap(),
            Vec::new()
        );
    }

    // 2. Session SQL DROP+CREATE over z_masked + LIMIT/OFFSET queries.
    let sid = db.create_session("lim_sess", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(sid).unwrap();
    db.execute_for_session(sid, "DROP TABLE z_masked").unwrap();
    db.execute_for_session(sid, "CREATE TABLE z_masked (id INT PRIMARY KEY, v INT)")
        .unwrap();
    assert_eq!(
        db.query_in_session(sid, "SELECT * FROM z_empty LIMIT 5", &[]).unwrap(),
        Vec::new()
    );
    assert_eq!(
        db.query_in_session(sid, "SELECT * FROM z_masked LIMIT 5 OFFSET 2", &[])
            .unwrap(),
        Vec::new()
    );
    db.rollback_transaction_for_session(sid).unwrap();
    db.destroy_session(sid).unwrap();

    // 3. Partial mask (rows 1..=10 masked, rows 11..=15 visible).
    run(
        &db,
        "INSERT INTO z_masked VALUES (11, 11), (12, 12), (13, 13), (14, 14), (15, 15)",
    );
    let _guard = ddl_journal::bind(journal);
    assert_eq!(db.storage.scan_table_with_limit("z_masked", 2).unwrap().len(), 2);
    assert_eq!(
        db.storage.scan_table_with_offset_limit("z_masked", 2, 2).unwrap().len(),
        2
    );
    assert_eq!(
        db.storage.scan_table_with_offset_limit("z_masked", 10, 5).unwrap(),
        Vec::new()
    );
}

#[test]
fn probe_3e_add_fk_pk_unique_savepoint_and_nested() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    // 1a. ADD FK over staged insert -> SAVEPOINT -> ROLLBACK TO -> COMMIT
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_fk (id INT PRIMARY KEY, pid INT, u INT UNIQUE)");
    run(&db, "INSERT INTO c_fk VALUES (1, 10, 100)");
    run(&db, "SAVEPOINT sp");
    run(
        &db,
        "ALTER TABLE c_fk ADD CONSTRAINT c_fk_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM c_fk WHERE id = 1"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM c_fk WHERE u = 100"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM c_fk ORDER BY id"), [1]);
    let dup_pk = db.execute("INSERT INTO c_fk VALUES (1, 20, 200)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_pk), "23505", "{dup_pk}");
    let dup_uq = db.execute("INSERT INTO c_fk VALUES (2, 20, 100)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_uq), "23505", "{dup_uq}");

    // 1b. ADD PRIMARY KEY over staged insert (with pre-existing UNIQUE)
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_pk (id INT, u INT UNIQUE)");
    run(&db, "INSERT INTO c_pk VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE c_pk ADD PRIMARY KEY (id)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM c_pk WHERE u = 10"), [1]);
    let dup_uq2 = db.execute("INSERT INTO c_pk VALUES (2, 10)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_uq2), "23505", "{dup_uq2}");
    run(&db, "INSERT INTO c_pk VALUES (1, 20)");

    // 1c. ADD UNIQUE over staged insert (with pre-existing PK)
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE c_uq (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO c_uq VALUES (1, 10)");
    run(&db, "SAVEPOINT sp");
    run(&db, "ALTER TABLE c_uq ADD CONSTRAINT c_uq_v UNIQUE (v)");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM c_uq WHERE id = 1"), [1]);
    let dup_pk3 = db.execute("INSERT INTO c_uq VALUES (1, 20)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_pk3), "23505", "{dup_pk3}");
    run(&db, "INSERT INTO c_uq VALUES (2, 10)");

    // 1d. Pre-existing table with committed row + staged insert + SAVEPOINT + ADD FK + ROLLBACK TO
    run(&db, "CREATE TABLE pre_c (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO pre_c VALUES (1, 10)");
    run(&db, "BEGIN");
    run(&db, "INSERT INTO pre_c VALUES (2, 20)");
    run(&db, "SAVEPOINT sp");
    run(
        &db,
        "ALTER TABLE pre_c ADD CONSTRAINT pre_c_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT id FROM pre_c WHERE id = 1"), [1]);
    assert_eq!(ids(&db, "SELECT id FROM pre_c WHERE id = 2"), [2]);
    assert_eq!(ids(&db, "SELECT id FROM pre_c ORDER BY id"), [1, 2]);
    let dup_pre = db.execute("INSERT INTO pre_c VALUES (2, 10)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_pre), "23505", "{dup_pre}");

    // 1e. Nested savepoints + RENAME COLUMN + ADD FK + ROLLBACK TO
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE nest_rc (id INT PRIMARY KEY, pid INT, v INT)");
    run(&db, "INSERT INTO nest_rc VALUES (1, 10, 100)");
    run(&db, "SAVEPOINT sp1");
    run(&db, "ALTER TABLE nest_rc ADD CONSTRAINT nest_v_uq UNIQUE (v)");
    run(&db, "INSERT INTO nest_rc VALUES (2, 20, 200)");
    run(&db, "SAVEPOINT sp2");
    run(&db, "ALTER TABLE nest_rc RENAME COLUMN pid TO parent_id");
    run(
        &db,
        "ALTER TABLE nest_rc ADD CONSTRAINT nest_fk FOREIGN KEY (parent_id) REFERENCES p(id)",
    );
    run(&db, "INSERT INTO nest_rc VALUES (3, 10, 300)");
    run(&db, "ROLLBACK TO SAVEPOINT sp2");
    run(&db, "COMMIT");

    assert_eq!(ids(&db, "SELECT id FROM nest_rc ORDER BY id"), [1, 2]);
    assert_eq!(ids(&db, "SELECT pid FROM nest_rc WHERE id = 2"), [20]);
    let dup_v = db.execute("INSERT INTO nest_rc VALUES (4, 10, 200)").unwrap_err();
    assert_eq!(sqlstate_for_error(&dup_v), "23505", "{dup_v}");
    assert!(!db
        .storage
        .art_indexes()
        .list_table_indexes("nest_rc")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
}

#[test]
fn probe_3e_multi_clause_add_fk_and_drop_same_stmt_and_staged_update() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    // Multi-clause ADD CONSTRAINT ... , DROP CONSTRAINT ... in ONE ALTER TABLE
    run(&db, "CREATE TABLE mc (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO mc VALUES (1, 10)");
    run(
        &db,
        "ALTER TABLE mc ADD CONSTRAINT mc_fk FOREIGN KEY (pid) REFERENCES p(id), DROP CONSTRAINT mc_fk",
    );
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("mc")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "ADD+DROP in same ALTER TABLE must leave no FK ART index"
    );
    run(&db, "INSERT INTO mc VALUES (2, 999)");

    // Staged UPDATE of committed row + SAVEPOINT + ADD FK -> refused with 0A000 (not corrupting)
    run(&db, "CREATE TABLE upd_c (id INT PRIMARY KEY, pid INT)");
    run(&db, "INSERT INTO upd_c VALUES (1, 10)");
    run(&db, "BEGIN");
    run(&db, "UPDATE upd_c SET pid = 20 WHERE id = 1");
    run(&db, "SAVEPOINT sp");
    let err = db
        .execute("ALTER TABLE upd_c ADD CONSTRAINT upd_fk FOREIGN KEY (pid) REFERENCES p(id)")
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "0A000", "{err}");
    run(&db, "ROLLBACK TO SAVEPOINT sp");
    run(&db, "COMMIT");
    assert_eq!(ids(&db, "SELECT pid FROM upd_c WHERE id = 1"), [20]);
    assert_eq!(ids(&db, "SELECT id FROM upd_c WHERE id = 1"), [1]);
}

#[test]
#[allow(clippy::too_many_lines)]
fn probe_3c_rename_create_cross_table_and_reopen_inline_fk() {
    use heliosdb_nano::storage::ArtIndexType;

    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
        run(&db, "INSERT INTO p VALUES (10), (20)");

        // 2a. Explicit FK name + Auto-generated FK name across RENAME+CREATE
        run(&db, "CREATE TABLE c_rc (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c_rc ADD CONSTRAINT c_rc_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO c_rc VALUES (1, 10)");

        run(&db, "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)");
        run(&db, "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)");
        run(&db, "INSERT INTO c_auto VALUES (1, 10)");

        // 2b. Inline CREATE TABLE FK + RENAME+CREATE + reopen persistence
        run(
            &db,
            "CREATE TABLE c_inl (id INT PRIMARY KEY, pid INT, CONSTRAINT c_inl_fk FOREIGN KEY (pid) REFERENCES p(id))",
        );
        run(&db, "INSERT INTO c_inl VALUES (1, 10)");

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE c_rc RENAME TO c_rc2");
        run(&db, "CREATE TABLE c_rc (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c_rc ADD CONSTRAINT c_rc_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO c_rc VALUES (2, 20)");

        run(&db, "ALTER TABLE c_auto RENAME TO c_auto2");
        run(&db, "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)");
        run(&db, "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)");
        run(&db, "INSERT INTO c_auto VALUES (2, 20)");

        run(&db, "ALTER TABLE c_inl RENAME TO c_inl2");
        run(&db, "CREATE TABLE c_inl (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE c_inl ADD CONSTRAINT c_inl_fk FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO c_inl VALUES (2, 20)");
        run(&db, "COMMIT");

        for tbl in ["c_rc", "c_rc2", "c_auto", "c_auto2", "c_inl"] {
            let idxs = db.storage.art_indexes().list_table_indexes(tbl);
            assert!(
                idxs.iter()
                    .any(|(_, k, cols)| *k == ArtIndexType::ForeignKey && cols.as_slice() == ["pid"]),
                "{tbl} missing FK index before reopen: {idxs:?}"
            );
        }

        // 2c. Cross-table shared FK name + rename + drop
        run(&db, "CREATE TABLE t1 (id INT PRIMARY KEY, pid INT)");
        run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, pid INT)");
        run(
            &db,
            "ALTER TABLE t1 ADD CONSTRAINT fk_shared FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(
            &db,
            "ALTER TABLE t2 ADD CONSTRAINT fk_shared FOREIGN KEY (pid) REFERENCES p(id)",
        );
        run(&db, "INSERT INTO t1 VALUES (1, 10)");
        run(&db, "INSERT INTO t2 VALUES (1, 20)");

        run(&db, "ALTER TABLE t1 RENAME TO t1_ren");
        run(&db, "ALTER TABLE t2 DROP CONSTRAINT fk_shared");
        assert!(
            !db.storage
                .art_indexes()
                .list_table_indexes("t2")
                .iter()
                .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
            "t2 must have no FK index after DROP CONSTRAINT fk_shared"
        );
        assert!(
            db.storage
                .art_indexes()
                .list_table_indexes("t1_ren")
                .iter()
                .any(|(_, k, cols)| *k == ArtIndexType::ForeignKey && cols.as_slice() == ["pid"]),
            "t1_ren must keep its FK index when t2 drops fk_shared"
        );
        assert_eq!(ids(&db, "SELECT id FROM t1_ren WHERE pid = 10"), [1]);
    }

    // Reopen: all renamed/recreated tables + inline FK c_inl2 must own backfilled FK indexes
    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    for tbl in ["c_rc", "c_rc2", "c_auto", "c_auto2", "c_inl", "c_inl2", "t1_ren"] {
        let idxs = reopened.storage.art_indexes().list_table_indexes(tbl);
        assert!(
            idxs.iter()
                .any(|(_, k, cols)| *k == ArtIndexType::ForeignKey && cols.as_slice() == ["pid"]),
            "{tbl} missing FK index after reopen: {idxs:?}"
        );
    }
    assert!(
        !reopened
            .storage
            .art_indexes()
            .list_table_indexes("t2")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "t2 must still have no FK index after reopen"
    );
    assert_eq!(ids(&reopened, "SELECT id FROM c_inl2 WHERE pid = 10"), [1]);
    assert_eq!(ids(&reopened, "SELECT id FROM c_inl WHERE pid = 20"), [2]);
    assert_eq!(ids(&reopened, "SELECT id FROM c_rc WHERE pid = 20"), [2]);
    assert_eq!(ids(&reopened, "SELECT id FROM c_rc2 WHERE pid = 10"), [1]);
}

#[test]
fn probe_3d_drop_constraint_catalog_minted_and_savepoint() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    // 3a. Minted FK index dropped via SQL DROP CONSTRAINT and via Catalog::drop_constraint
    run(&db, "CREATE TABLE a1 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE a1 ADD CONSTRAINT dup_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "CREATE TABLE a2 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE a2 ADD CONSTRAINT dup_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    let a2_idxs = db.storage.art_indexes().list_table_indexes("a2");
    assert!(
        a2_idxs
            .iter()
            .any(|(n, k, _)| n == "dup_fk_2" && *k == ArtIndexType::ForeignKey),
        "expected minted dup_fk_2 on a2: {a2_idxs:?}"
    );
    assert!(db.storage.catalog().drop_constraint("a2", "dup_fk").unwrap());
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("a2")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "Catalog::drop_constraint must drop minted FK index on a2"
    );

    // 3b. Catalog::drop_constraint after RENAME TO
    run(&db, "ALTER TABLE a1 RENAME TO a1_ren");
    assert!(db.storage.catalog().drop_constraint("a1_ren", "dup_fk").unwrap());
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("a1_ren")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "Catalog::drop_constraint must drop renamed FK index on a1_ren"
    );

    // 3c. Txn-created DROP CONSTRAINT -> SAVEPOINT -> RENAME TO -> ROLLBACK TO SAVEPOINT -> COMMIT
    run(&db, "BEGIN");
    run(&db, "CREATE TABLE tx_sp (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE tx_sp ADD CONSTRAINT tx_sp_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ALTER TABLE tx_sp DROP CONSTRAINT tx_sp_fk");
    run(&db, "SAVEPOINT sp1");
    run(&db, "ALTER TABLE tx_sp RENAME TO tx_sp_ren");
    run(&db, "ROLLBACK TO SAVEPOINT sp1");
    run(&db, "COMMIT");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("tx_sp")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "tx_sp must not retain retired FK after rollback of RENAME TO"
    );
}

#[test]
fn probe_3d_parent_rename_then_drop_cascade_and_self_ref_fk() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO p VALUES (10), (20)");

    run(&db, "CREATE TABLE c1 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c1 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c2 ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );

    run(&db, "CREATE TABLE c3 (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE c3 ADD CONSTRAINT c3_fk FOREIGN KEY (pid) REFERENCES p(id)",
    );
    run(&db, "ALTER TABLE c3 RENAME TO c3_ren");

    run(&db, "ALTER TABLE p RENAME TO p2");
    run(&db, "DROP TABLE p2 CASCADE");

    for tbl in ["c1", "c2", "c3_ren"] {
        let idxs = db.storage.art_indexes().list_table_indexes(tbl);
        assert!(
            !idxs.iter().any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
            "DROP TABLE p2 CASCADE leaked FK ART index on {tbl}: {idxs:?}"
        );
    }

    run(&db, "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT)");
    run(&db, "INSERT INTO emp VALUES (1, 1)");
    run(
        &db,
        "ALTER TABLE emp ADD CONSTRAINT emp_self_fk FOREIGN KEY (mgr_id) REFERENCES emp(id)",
    );
    run(&db, "ALTER TABLE emp RENAME TO staff");
    run(&db, "ALTER TABLE staff DROP CONSTRAINT emp_self_fk");
    assert!(
        !db.storage
            .art_indexes()
            .list_table_indexes("staff")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "self-referencing FK ART index leaked after RENAME TO + DROP CONSTRAINT"
    );
}

#[test]
fn probe_escrow_savepoint_drop_and_promote() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE esc_t (id INT PRIMARY KEY, v INT)");
    run(&db, "INSERT INTO esc_t VALUES (1, 100)");

    let sid = db.create_session("esc_sp", IsolationLevel::ReadCommitted).unwrap();

    db.begin_transaction_for_session(sid).unwrap();
    db.execute_params_for_session(
        sid,
        "UPDATE esc_t SET v = v + $1 WHERE id = $2",
        &[Value::Int4(15), Value::Int4(1)],
    )
    .unwrap();
    db.execute_for_session(sid, "SAVEPOINT sp").unwrap();
    db.execute_for_session(sid, "ALTER TABLE esc_t ADD COLUMN extra INT DEFAULT 7")
        .unwrap();
    db.execute_for_session(sid, "ROLLBACK TO SAVEPOINT sp").unwrap();
    db.commit_transaction_for_session(sid).unwrap();

    assert_eq!(ids(&db, "SELECT v FROM esc_t WHERE id = 1"), [115]);
    assert!(db.query("SELECT extra FROM esc_t", &[]).is_err());

    db.destroy_session(sid).unwrap();
}

#[test]
fn transactional_parent_rename_create_drop_cascade_schema_chain_savepoint_and_col_rename() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // 1. Transactional RENAME+CREATE on parent p + column rename isolation:
    //    c references old p (renamed to p2, then code -> code2), while c2 references recreated p (still code).
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY, code INT UNIQUE)");
    run(&db, "INSERT INTO p VALUES (1, 100)");
    run(&db, "CREATE TABLE c (id INT PRIMARY KEY, pcode INT)");
    run(
        &db,
        "ALTER TABLE c ADD CONSTRAINT c_fk FOREIGN KEY (pcode) REFERENCES p(code)",
    );
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE p RENAME TO p2");
    run(&db, "CREATE TABLE p (id INT PRIMARY KEY, code INT UNIQUE)");
    run(&db, "INSERT INTO p VALUES (2, 200)");
    run(&db, "CREATE TABLE c2 (id INT PRIMARY KEY, pcode INT)");
    run(
        &db,
        "ALTER TABLE c2 ADD CONSTRAINT c2_fk FOREIGN KEY (pcode) REFERENCES p(code)",
    );
    run(&db, "ALTER TABLE p2 RENAME COLUMN code TO code2");
    run(&db, "COMMIT");

    let c_info = db
        .storage
        .art_indexes()
        .get_fk_info("c_fk")
        .expect("c_fk must exist after commit");
    assert_eq!(c_info.ref_table, "p2");
    assert_eq!(c_info.ref_columns, ["code2"]);
    let recreated_info = db
        .storage
        .art_indexes()
        .get_fk_info("c2_fk")
        .expect("c2_fk must exist after commit");
    assert_eq!(recreated_info.ref_table, "p");
    assert_eq!(recreated_info.ref_columns, ["code"]);

    // DROP TABLE p2 CASCADE retires ONLY c_fk (leaves c2_fk untouched!)
    run(&db, "DROP TABLE p2 CASCADE");
    assert!(!db
        .storage
        .art_indexes()
        .list_table_indexes("c")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
    assert!(db
        .storage
        .art_indexes()
        .list_table_indexes("c2")
        .iter()
        .any(|(n, k, _)| n == "c2_fk" && *k == ArtIndexType::ForeignKey));

    // DROP TABLE p CASCADE retires c2_fk
    run(&db, "DROP TABLE p CASCADE");
    assert!(!db
        .storage
        .art_indexes()
        .list_table_indexes("c2")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));

    // 2. Chained rename + SAVEPOINT + ROLLBACK TO + SET SCHEMA + DROP CASCADE
    run(&db, "CREATE SCHEMA s_alt");
    run(&db, "CREATE TABLE cp (id INT PRIMARY KEY)");
    run(&db, "INSERT INTO cp VALUES (10)");
    run(&db, "CREATE TABLE cc (id INT PRIMARY KEY, pid INT)");
    run(
        &db,
        "ALTER TABLE cc ADD CONSTRAINT cc_fk FOREIGN KEY (pid) REFERENCES cp(id)",
    );

    run(&db, "BEGIN");
    run(&db, "ALTER TABLE cp RENAME TO cp2");
    run(&db, "SAVEPOINT sp_ren");
    run(&db, "ALTER TABLE cp2 RENAME TO cp3");
    run(&db, "ROLLBACK TO SAVEPOINT sp_ren");
    run(&db, "ALTER TABLE cp2 RENAME TO cp_chain");
    run(&db, "ALTER TABLE cp_chain SET SCHEMA s_alt");
    run(&db, "COMMIT");

    let chain_info = db.storage.art_indexes().get_fk_info("cc_fk").expect("cc_fk must exist");
    assert_eq!(chain_info.ref_table, "s_alt.cp_chain");
    run(&db, "DROP TABLE s_alt.cp_chain CASCADE");
    assert!(!db
        .storage
        .art_indexes()
        .list_table_indexes("cc")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
}

#[test]
fn self_referencing_fk_rename_create_and_has_fk_index() {
    use heliosdb_nano::storage::ArtIndexType;

    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Autocommit self-ref RENAME + new CREATE + INSERT + DROP CONSTRAINT
    run(&db, "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT)");
    run(&db, "INSERT INTO emp VALUES (1, 1)");
    run(
        &db,
        "ALTER TABLE emp ADD CONSTRAINT emp_fk FOREIGN KEY (mgr_id) REFERENCES emp(id)",
    );
    run(&db, "ALTER TABLE emp RENAME TO staff");
    run(&db, "CREATE TABLE emp (id INT PRIMARY KEY, mgr_id INT)");
    run(&db, "INSERT INTO emp VALUES (10, 10)");
    run(
        &db,
        "ALTER TABLE emp ADD CONSTRAINT emp_fk FOREIGN KEY (mgr_id) REFERENCES emp(id)",
    );

    let staff_fk = db
        .storage
        .art_indexes()
        .list_table_indexes("staff")
        .into_iter()
        .find(|(_, k, _)| *k == ArtIndexType::ForeignKey)
        .expect("staff must own FK index");
    let staff_info = db.storage.art_indexes().get_fk_info(&staff_fk.0).unwrap();
    assert_eq!(staff_info.table, "staff");
    assert_eq!(staff_info.ref_table, "staff");
    assert!(db.storage.art_indexes().has_fk_index(
        "staff",
        "emp_fk",
        &["mgr_id".to_string()],
        "staff",
        &["id".to_string()],
    ));
    run(&db, "INSERT INTO staff VALUES (2, 1)");
    let err = db.execute("INSERT INTO staff VALUES (3, 999)").unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "23503", "{err}");

    let emp_fk = db
        .storage
        .art_indexes()
        .list_table_indexes("emp")
        .into_iter()
        .find(|(_, k, _)| *k == ArtIndexType::ForeignKey)
        .expect("new emp must own FK index");
    let emp_info = db.storage.art_indexes().get_fk_info(&emp_fk.0).unwrap();
    assert_eq!(emp_info.table, "emp");
    assert_eq!(emp_info.ref_table, "emp");
    run(&db, "INSERT INTO emp VALUES (20, 10)");

    // Transactional self-ref RENAME + CREATE (committed parent rows, then RENAME+CREATE in txn)
    run(&db, "CREATE TABLE tx_emp (id INT PRIMARY KEY, mgr_id INT)");
    run(&db, "INSERT INTO tx_emp VALUES (1, 1)");
    run(
        &db,
        "ALTER TABLE tx_emp ADD CONSTRAINT tx_emp_fk FOREIGN KEY (mgr_id) REFERENCES tx_emp(id)",
    );
    run(&db, "BEGIN");
    run(&db, "ALTER TABLE tx_emp RENAME TO tx_staff");
    run(&db, "CREATE TABLE tx_emp (id INT PRIMARY KEY, mgr_id INT)");
    run(&db, "INSERT INTO tx_emp VALUES (2, 2)");
    run(
        &db,
        "ALTER TABLE tx_emp ADD CONSTRAINT tx_emp_fk FOREIGN KEY (mgr_id) REFERENCES tx_emp(id)",
    );
    run(&db, "COMMIT");

    let tx_staff_fk = db
        .storage
        .art_indexes()
        .list_table_indexes("tx_staff")
        .into_iter()
        .find(|(_, k, _)| *k == ArtIndexType::ForeignKey)
        .expect("tx_staff must own FK index");
    let tx_staff_info = db.storage.art_indexes().get_fk_info(&tx_staff_fk.0).unwrap();
    assert_eq!(tx_staff_info.table, "tx_staff");
    assert_eq!(tx_staff_info.ref_table, "tx_staff");
    run(&db, "ALTER TABLE tx_staff DROP CONSTRAINT tx_emp_fk");
    assert!(!db
        .storage
        .art_indexes()
        .list_table_indexes("tx_staff")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
    assert!(db
        .storage
        .art_indexes()
        .list_table_indexes("tx_emp")
        .iter()
        .any(|(_, k, _)| *k == ArtIndexType::ForeignKey));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn probe_t4_c_mysql_wire_fk_unique_and_drop_constraint_codes() {
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run(&db, "CREATE TABLE my_p (id INT PRIMARY KEY, non_uq INT)");
    run(&db, "CREATE TABLE my_c (id INT PRIMARY KEY, pid INT)");

    let mut client = MiniMySqlClient::connect(std::sync::Arc::clone(&db)).await;

    let (code_fk, state_fk, msg_fk) = client
        .query_err("CREATE TABLE my_bad (id INT PRIMARY KEY, pid INT REFERENCES my_p(non_uq))")
        .await;
    assert_eq!(
        (code_fk, state_fk.as_str()),
        (1215, "HY000"),
        "got {code_fk}/{state_fk}: {msg_fk}"
    );

    let (code_drop, state_drop, msg_drop) = client.query_err("ALTER TABLE my_c DROP CONSTRAINT missing_fk").await;
    assert_eq!(
        (code_drop, state_drop.as_str()),
        (1091, "42000"),
        "got {code_drop}/{state_drop}: {msg_drop}"
    );
}

#[test]
fn pq_hnsw_adc_tie_exact_reranking_deterministic_post_commit() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE pq_tie (id BIGINT PRIMARY KEY, v VECTOR(16))");

    let collide_lit = literal(&[0.05; DIM]);
    let mut vals: Vec<String> = (1..=270).map(|i| format!("({i}, {collide_lit})")).collect();
    for i in 271..=300 {
        let bg = literal(&[10.0 + f32::from(u16::try_from(i - 270).unwrap()); DIM]);
        vals.push(format!("({i}, {bg})"));
    }
    for chunk in vals.chunks(250) {
        run(&db, &format!("INSERT INTO pq_tie VALUES {}", chunk.join(",")));
    }

    run(
        &db,
        "CREATE INDEX pq_tie_idx ON pq_tie USING hnsw (v vector_l2_ops) \
         WITH (quantization = 'product', pq_subquantizers = 4, pq_centroids = 16)",
    );

    let exact_vec = vec![0.0; DIM];
    let near_vec = vec![0.002; DIM];
    run(&db, "BEGIN");
    run(
        &db,
        &format!("INSERT INTO pq_tie VALUES (301, {})", literal(&exact_vec)),
    );
    run(&db, &format!("INSERT INTO pq_tie VALUES (302, {})", literal(&near_vec)));
    run(&db, "COMMIT");

    let q = literal(&exact_vec);
    assert_eq!(
        ids(&db, &format!("SELECT id FROM pq_tie ORDER BY v <-> {q} LIMIT 1")),
        [301],
        "PQ-HNSW must exact-rerank ADC ties deterministically after COMMIT"
    );
    let top2 = db
        .query(&format!("SELECT id FROM pq_tie ORDER BY v <-> {q} LIMIT 2"), &[])
        .unwrap()
        .into_iter()
        .map(|r| int(&r.values[0]))
        .collect::<Vec<_>>();
    assert_eq!(top2, [301, 302]);

    // C1 Finding 3: filtered PQ-HNSW with ADC ties (all 272 tied rows match id > 0).
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM pq_tie WHERE id > 0 ORDER BY v <-> {q} LIMIT 1")
        ),
        [301],
        "filtered PQ-HNSW must exact-rerank ADC ties deterministically (C1 Reproducer C)"
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM pq_tie WHERE id > 0 ORDER BY v <-> {q} LIMIT 2")
        ),
        [301, 302]
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM pq_tie WHERE id > 0 ORDER BY v <-> {q} LIMIT 1 OFFSET 1")
        ),
        [302]
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM pq_tie WHERE id >= 270 AND id < 301 ORDER BY v <-> {q} LIMIT 1")
        ),
        [270]
    );
    assert_eq!(
        ids(
            &db,
            &format!("SELECT id FROM pq_tie WHERE id > 301 ORDER BY v <-> {q} LIMIT 1")
        ),
        [302]
    );
}

#[test]
fn rename_create_same_txn_trigger_isolation_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(&db, "CREATE TABLE trg_audit (who TEXT)");
        run(
            &db,
            "CREATE FUNCTION old_bi_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'old-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE FUNCTION new_bi_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'new-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE FUNCTION new_ai_fn() RETURNS TRIGGER AS $$ BEGIN INSERT INTO trg_audit VALUES ('new-after'); RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE TRIGGER tr_same BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION old_bi_fn()",
        );

        // RENAME+CREATE with the SAME trigger name `tr_same` AND an exec trigger `tr_after`
        // inside a rolled-back SAVEPOINT then committed!
        run(&db, "BEGIN");
        run(&db, "ALTER TABLE trg_t RENAME TO trg_old");
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(&db, "SAVEPOINT sp_trg");
        run(
            &db,
            "CREATE TRIGGER tr_same BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION old_bi_fn()",
        );
        run(&db, "ROLLBACK TO SAVEPOINT sp_trg");
        run(
            &db,
            "CREATE TRIGGER tr_same BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION new_bi_fn()",
        );
        run(
            &db,
            "CREATE TRIGGER tr_after AFTER INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION new_ai_fn()",
        );
        run(&db, "COMMIT");

        run(&db, "INSERT INTO trg_old VALUES (1, 'orig')");
        run(&db, "INSERT INTO trg_t VALUES (2, 'orig')");
        let old_tag = db
            .query("SELECT tag FROM trg_old WHERE id = 1", &[])
            .unwrap()
            .into_iter()
            .map(|r| r.values[0].clone())
            .collect::<Vec<_>>();
        let new_tag = db
            .query("SELECT tag FROM trg_t WHERE id = 2", &[])
            .unwrap()
            .into_iter()
            .map(|r| r.values[0].clone())
            .collect::<Vec<_>>();
        let audit_rows = db
            .query("SELECT who FROM trg_audit", &[])
            .unwrap()
            .into_iter()
            .map(|r| r.values[0].clone())
            .collect::<Vec<_>>();
        assert_eq!(old_tag, vec![Value::String("old-trg".to_string())]);
        assert_eq!(new_tag, vec![Value::String("new-trg".to_string())]);
        assert_eq!(audit_rows, vec![Value::String("new-after".to_string())]);
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO trg_old VALUES (3, 'orig')");
    run(&db, "INSERT INTO trg_t VALUES (4, 'orig')");
    let old_tag = db
        .query("SELECT tag FROM trg_old WHERE id = 3", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.values[0].clone())
        .collect::<Vec<_>>();
    let new_tag = db
        .query("SELECT tag FROM trg_t WHERE id = 4", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.values[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(old_tag, vec![Value::String("old-trg".to_string())]);
    assert_eq!(new_tag, vec![Value::String("new-trg".to_string())]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mysql_implicit_statement_savepoint_preserves_prior_escrow_delta() {
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let mut client = MiniMySqlClient::connect(std::sync::Arc::clone(&db)).await;

    client
        .exec("CREATE TABLE mysql_esc (id INT PRIMARY KEY, v INT, tag INT UNIQUE)")
        .await;
    client
        .exec("INSERT INTO mysql_esc VALUES (1, 100, 10), (2, 200, 20), (3, 300, 30)")
        .await;

    let (stmt_id, num_params) = client.prepare_stmt("UPDATE mysql_esc SET v = v + ? WHERE id = ?").await;
    assert_eq!(num_params, 2);

    // Case A: COM_STMT_EXECUTE overflow after promote_escrow_for_row must preserve prior delta.
    client.exec("BEGIN").await;
    client.execute_stmt_i32(stmt_id, &[25, 1]).await.unwrap();
    let err_a = client.execute_stmt_i32(stmt_id, &[i32::MAX, 1]).await.unwrap_err();
    assert!(
        err_a.1 == "22003" || err_a.2.to_lowercase().contains("out of range"),
        "expected overflow error, got {err_a:?}"
    );
    let pre_commit = client.query_rows("SELECT v FROM mysql_esc WHERE id = 1").await;
    assert_eq!(pre_commit, vec![vec![Some("125".to_string())]]);
    client.exec("COMMIT").await;
    let post_commit = client.query_rows("SELECT v FROM mysql_esc WHERE id = 1").await;
    assert_eq!(post_commit, vec![vec![Some("125".to_string())]]);

    // Case B: COM_QUERY multi-row UNIQUE failure after promote_escrow_for_row must preserve prior delta.
    client.exec("BEGIN").await;
    client.execute_stmt_i32(stmt_id, &[10, 1]).await.unwrap();
    let err_b = client
        .query_err_ok("UPDATE mysql_esc SET tag = CASE WHEN id = 1 THEN 15 ELSE 30 END WHERE id IN (1, 2)")
        .await
        .unwrap_err();
    assert!(
        err_b.1 == "23000" || err_b.1 == "23505" || err_b.2.to_lowercase().contains("duplicate"),
        "expected duplicate key error, got {err_b:?}"
    );
    client.exec("COMMIT").await;
    let post_b = client.query_rows("SELECT v, tag FROM mysql_esc WHERE id = 1").await;
    assert_eq!(post_b, vec![vec![Some("135".to_string()), Some("10".to_string())]]);

    // Case C: Interaction with user SAVEPOINT + proving CREATE INDEX in txn still works (has_savepoints unchanged).
    client.exec("BEGIN").await;
    client.execute_stmt_i32(stmt_id, &[5, 1]).await.unwrap();
    client.exec("SAVEPOINT sp1").await;
    client.execute_stmt_i32(stmt_id, &[7, 1]).await.unwrap();
    let _err_c = client.execute_stmt_i32(stmt_id, &[i32::MAX, 1]).await.unwrap_err();
    client.exec("ROLLBACK TO SAVEPOINT sp1").await;
    client.exec("COMMIT").await;
    let post_c = client.query_rows("SELECT v FROM mysql_esc WHERE id = 1").await;
    assert_eq!(post_c, vec![vec![Some("140".to_string())]]);

    client.exec("BEGIN").await;
    client.exec("CREATE INDEX idx_mysql_v ON mysql_esc (v)").await;
    client.exec("COMMIT").await;

    client.close_stmt(stmt_id).await;
}

#[test]
fn vacated_by_rename_pre_commit_dml_without_new_triggers_reproducer_a1() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(&db, "CREATE TABLE trg_audit (who TEXT)");
        run(
            &db,
            "CREATE FUNCTION old_bi_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'old-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE FUNCTION old_ai_fn() RETURNS TRIGGER AS $$ BEGIN INSERT INTO trg_audit VALUES ('old-after'); RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE TRIGGER tr_bi BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION old_bi_fn()",
        );
        run(
            &db,
            "CREATE TRIGGER tr_ai AFTER INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION old_ai_fn()",
        );

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE trg_t RENAME TO trg_old");
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(&db, "INSERT INTO trg_t VALUES (1, 'orig')");
        db.execute_params(
            "INSERT INTO trg_t VALUES ($1, $2)",
            &[Value::Int4(2), Value::String("orig2".into())],
        )
        .unwrap();

        // Pre-commit: new trg_t must NOT fire old trg_t's triggers.
        let tags: Vec<String> = db
            .query("SELECT tag FROM trg_t ORDER BY id", &[])
            .unwrap()
            .into_iter()
            .map(|r| match &r.values[0] {
                Value::String(s) => s.clone(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(tags, vec!["orig", "orig2"]);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM trg_audit"), 0);
        run(&db, "COMMIT");

        // Post-commit: trg_old still fires old triggers; trg_t has none.
        run(&db, "INSERT INTO trg_old VALUES (3, 'orig3')");
        let old_tag = db.query("SELECT tag FROM trg_old WHERE id = 3", &[]).unwrap();
        assert_eq!(old_tag[0].values[0], Value::String("old-trg".into()));
        assert_eq!(count(&db, "SELECT COUNT(*) FROM trg_audit"), 1);
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO trg_t VALUES (4, 'orig4')");
    run(&db, "INSERT INTO trg_old VALUES (5, 'orig5')");
    assert_eq!(
        db.query("SELECT tag FROM trg_t WHERE id = 4", &[]).unwrap()[0].values[0],
        Value::String("orig4".into())
    );
    assert_eq!(
        db.query("SELECT tag FROM trg_old WHERE id = 5", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM trg_audit"), 2);
}

#[test]
fn vacated_by_rename_pre_commit_dml_with_new_triggers_from_zero_exec_reproducer_a2() {
    let dir = tempfile::tempdir().unwrap();
    {
        // Start with ZERO committed exec triggers (exercises FrameGuard::open has_exec_triggers()).
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(&db, "CREATE TABLE trg_audit (who TEXT)");
        run(
            &db,
            "CREATE FUNCTION new_bi_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'new-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE FUNCTION new_ai_fn() RETURNS TRIGGER AS $$ BEGIN INSERT INTO trg_audit VALUES ('new-after'); RETURN NEW; END $$ LANGUAGE plpgsql",
        );

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE trg_t RENAME TO trg_old");
        run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
        run(
            &db,
            "CREATE TRIGGER tr_new_bi BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION new_bi_fn()",
        );
        run(
            &db,
            "CREATE TRIGGER tr_new_ai AFTER INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION new_ai_fn()",
        );
        run(&db, "INSERT INTO trg_t VALUES (1, 'orig')");

        assert_eq!(
            db.query("SELECT tag FROM trg_t WHERE id = 1", &[]).unwrap()[0].values[0],
            Value::String("new-trg".into())
        );
        assert_eq!(count(&db, "SELECT COUNT(*) FROM trg_audit"), 1);
        run(&db, "COMMIT");
    }

    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO trg_t VALUES (2, 'orig')");
    assert_eq!(
        db.query("SELECT tag FROM trg_t WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::String("new-trg".into())
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM trg_audit"), 2);
}

#[test]
fn vacated_by_rename_trigger_admin_drop_function_and_two_session_isolation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)");
    run(&db, "CREATE TABLE trg_iso (id INT PRIMARY KEY, tag TEXT)");
    run(
        &db,
        "CREATE FUNCTION old_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'old-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
    );
    run(
        &db,
        "CREATE FUNCTION new_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'new-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
    );
    run(
        &db,
        "CREATE TRIGGER tr_old BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION old_fn()",
    );
    run(
        &db,
        "CREATE TRIGGER tr_iso BEFORE INSERT ON trg_iso FOR EACH ROW EXECUTE FUNCTION old_fn()",
    );

    let s1 = db.create_session("trig_s1", IsolationLevel::ReadCommitted).unwrap();
    let s2 = db.create_session("trig_s2", IsolationLevel::ReadCommitted).unwrap();
    db.begin_transaction_for_session(s1).unwrap();
    db.execute_for_session(s1, "ALTER TABLE trg_t RENAME TO trg_old")
        .unwrap();
    db.execute_for_session(s1, "CREATE TABLE trg_t (id INT PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute_for_session(
        s1,
        "CREATE TRIGGER tr_new BEFORE INSERT ON trg_t FOR EACH ROW EXECUTE FUNCTION new_fn()",
    )
    .unwrap();

    // Session 2 must still see only committed triggers (not s1's TriggerOverlay)
    // and can run DML on unrelated table `trg_iso` unaffected by s1's overlay.
    let s2_trigs = db
        .query_in_session(
            s2,
            "SELECT tgname FROM pg_trigger WHERE tgname IN ('tr_old', 'tr_new') ORDER BY tgname",
            &[],
        )
        .unwrap();
    assert_eq!(s2_trigs.len(), 1);
    assert_eq!(s2_trigs[0].values[0], Value::String("tr_old".into()));
    db.execute_for_session(s2, "INSERT INTO trg_iso VALUES (1, 'orig')")
        .unwrap();
    assert_eq!(
        db.query_in_session(s2, "SELECT tag FROM trg_iso WHERE id = 1", &[])
            .unwrap()[0]
            .values[0],
        Value::String("old-trg".into())
    );

    // Pre-commit trigger admin on s1's recreated trg_t: DISABLE / ENABLE / RENAME / DROP without ON.
    db.execute_for_session(s1, "ALTER TABLE trg_t DISABLE TRIGGER tr_new")
        .unwrap();
    db.execute_for_session(s1, "INSERT INTO trg_t VALUES (10, 'disabled')")
        .unwrap();
    assert_eq!(
        db.query_in_session(s1, "SELECT tag FROM trg_t WHERE id = 10", &[])
            .unwrap()[0]
            .values[0],
        Value::String("disabled".into())
    );

    db.execute_for_session(s1, "ALTER TABLE trg_t ENABLE TRIGGER tr_new")
        .unwrap();
    db.execute_for_session(s1, "ALTER TRIGGER tr_new ON trg_t RENAME TO tr_renamed")
        .unwrap();
    db.execute_for_session(s1, "INSERT INTO trg_t VALUES (11, 'orig')")
        .unwrap();
    assert_eq!(
        db.query_in_session(s1, "SELECT tag FROM trg_t WHERE id = 11", &[])
            .unwrap()[0]
            .values[0],
        Value::String("new-trg".into())
    );

    // DROP FUNCTION new_fn without CASCADE must fail 2BP01; DROP FUNCTION old_fn without CASCADE must fail 2BP01 naming trg_old.
    db.execute_for_session(s1, "SAVEPOINT sp_fn").unwrap();
    let err_new = db.execute_for_session(s1, "DROP FUNCTION new_fn").unwrap_err();
    assert_eq!(sqlstate_for_error(&err_new), "2BP01", "{err_new}");
    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp_fn").unwrap();

    let err_old = db.execute_for_session(s1, "DROP FUNCTION old_fn").unwrap_err();
    assert_eq!(sqlstate_for_error(&err_old), "2BP01", "{err_old}");
    assert!(
        err_old.to_string().contains("trg_old"),
        "expected trg_old in error: {err_old}"
    );
    db.execute_for_session(s1, "ROLLBACK TO SAVEPOINT sp_fn").unwrap();

    // DROP TRIGGER without ON resolves uniquely in overlay, and frees new_fn.
    db.execute_for_session(s1, "DROP TRIGGER tr_renamed").unwrap();
    db.execute_for_session(s1, "DROP FUNCTION new_fn").unwrap();
    db.execute_for_session(s1, "INSERT INTO trg_t VALUES (12, 'after-drop')")
        .unwrap();
    assert_eq!(
        db.query_in_session(s1, "SELECT tag FROM trg_t WHERE id = 12", &[])
            .unwrap()[0]
            .values[0],
        Value::String("after-drop".into())
    );

    db.commit_transaction_for_session(s1).unwrap();
    db.destroy_session(s1).unwrap();
    db.destroy_session(s2).unwrap();
}

#[test]
fn rename_then_drop_table_does_not_leak_live_trigger_reproducer_b() {
    for recreate_t2 in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)");
            run(
                &db,
                "CREATE FUNCTION old_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'leaked'; RETURN NEW; END $$ LANGUAGE plpgsql",
            );
            run(
                &db,
                "CREATE TRIGGER tr_old BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION old_fn()",
            );

            run(&db, "BEGIN");
            run(&db, "ALTER TABLE t RENAME TO t2");
            run(&db, "DROP TABLE t2");
            if recreate_t2 {
                run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, tag TEXT)");
            }
            run(&db, "COMMIT");

            if !recreate_t2 {
                run(&db, "CREATE TABLE t2 (id INT PRIMARY KEY, tag TEXT)");
            }
            run(&db, "INSERT INTO t2 VALUES (1, 'clean')");
            assert_eq!(
                db.query("SELECT tag FROM t2 WHERE id = 1", &[]).unwrap()[0].values[0],
                Value::String("clean".into()),
                "recreate_t2={recreate_t2}: old trigger leaked onto t2"
            );
            run(
                &db,
                "CREATE TRIGGER tr_old BEFORE INSERT ON t2 FOR EACH ROW EXECUTE FUNCTION old_fn()",
            );
        }
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "INSERT INTO t2 VALUES (2, 'clean')");
        assert_eq!(
            db.query("SELECT tag FROM t2 WHERE id = 2", &[]).unwrap()[0].values[0],
            Value::String("leaked".into())
        );
    }
}

#[test]
fn rename_create_trigger_then_drop_table_does_not_orphan_trigger_reproducer_3() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)");
        run(
            &db,
            "CREATE FUNCTION old_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'old-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE FUNCTION new_fn() RETURNS TRIGGER AS $$ BEGIN NEW.tag = 'new-trg'; RETURN NEW; END $$ LANGUAGE plpgsql",
        );
        run(
            &db,
            "CREATE TRIGGER tr_old BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION old_fn()",
        );

        run(&db, "BEGIN");
        run(&db, "ALTER TABLE t RENAME TO t2");
        run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)");
        run(
            &db,
            "CREATE TRIGGER tr_new BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION new_fn()",
        );
        run(&db, "DROP TABLE t");
        run(&db, "COMMIT");

        run(&db, "CREATE TABLE t (id INT PRIMARY KEY, tag TEXT)");
        run(
            &db,
            "CREATE TRIGGER tr_new BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION new_fn()",
        );
        run(&db, "INSERT INTO t2 VALUES (1, 'orig')");
        run(&db, "INSERT INTO t VALUES (1, 'orig')");
        assert_eq!(
            db.query("SELECT tag FROM t2 WHERE id = 1", &[]).unwrap()[0].values[0],
            Value::String("old-trg".into())
        );
        assert_eq!(
            db.query("SELECT tag FROM t WHERE id = 1", &[]).unwrap()[0].values[0],
            Value::String("new-trg".into())
        );
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO t2 VALUES (2, 'orig')");
    assert_eq!(
        db.query("SELECT tag FROM t2 WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::String("old-trg".into())
    );
}
