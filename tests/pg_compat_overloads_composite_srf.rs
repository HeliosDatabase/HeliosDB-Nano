#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Compatibility tests for function/procedure overloading, polymorphic pseudotypes,
//! non-public schema search_path routine/trigger/sequence resolution, composite
//! CREATE TYPE / view rowtypes (`RETURNS SETOF <type>`, bare `DECLARE r <type>`),
//! delegate `RETURN NEXT child_srf(...)`, numeric `FOR` loop bounds, routine/DB
//! admin statements, `to_char` ISO tokens, `@@` / range-multirange / `^` overflow,
//! and comma-join HashJoin pushdown.

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn scalar_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        Value::Numeric(s) => s.trim().parse::<i64>().unwrap(),
        other => panic!("`{sql}`: expected integer, got {other:?}"),
    }
}

fn scalar_str(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("`{sql}`: expected string, got {other:?}"),
    }
}

fn scalar_bool(db: &EmbeddedDatabase, sql: &str) -> bool {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::Boolean(b) => *b,
        other => panic!("`{sql}`: expected bool, got {other:?}"),
    }
}

#[test]
fn routine_overloads_and_polymorphic_pseudotypes() {
    let d = db();

    // 1. Overloading by parameter signature (e.g. `gc(varchar, int)` vs `gc(varchar, varchar)`)
    d.execute(
        "CREATE FUNCTION compat_gc(p_key VARCHAR, p_def INTEGER) RETURNS INTEGER LANGUAGE plpgsql AS $$ \
         BEGIN RETURN p_def + 100; END $$",
    )
    .unwrap();
    d.execute(
        "CREATE FUNCTION compat_gc(p_key VARCHAR, p_def VARCHAR) RETURNS VARCHAR LANGUAGE plpgsql AS $$ \
         BEGIN RETURN p_key || ':' || p_def; END $$",
    )
    .unwrap();

    assert_eq!(scalar_i64(&d, "SELECT compat_gc('k', 5)"), 105);
    assert_eq!(scalar_str(&d, "SELECT compat_gc('k', 'val')"), "k:val");

    // Date vs Timestamptz overload
    d.execute(
        "CREATE FUNCTION compat_fmt(d DATE, fmt VARCHAR) RETURNS TEXT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN 'D:' || to_char(d, 'IY-ID'); END $$",
    )
    .unwrap();
    d.execute(
        "CREATE FUNCTION compat_fmt(d TIMESTAMPTZ, fmt VARCHAR) RETURNS TEXT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN 'TS:' || to_char(d, 'IYY-I'); END $$",
    )
    .unwrap();
    assert!(scalar_str(&d, "SELECT compat_fmt(DATE '2026-01-05', 'x')").starts_with("D:"));
    assert!(scalar_str(&d, "SELECT compat_fmt(TIMESTAMPTZ '2026-01-05 12:00:00Z', 'x')").starts_with("TS:"));

    // Overloaded CALL procedures
    d.execute("CREATE TABLE compat_call_log (tag TEXT)").unwrap();
    d.execute(
        "CREATE PROCEDURE compat_log(v INT) LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO compat_call_log VALUES ('int:' || v); END $$",
    )
    .unwrap();
    d.execute(
        "CREATE PROCEDURE compat_log(v TEXT) LANGUAGE plpgsql AS $$ \
         BEGIN INSERT INTO compat_call_log VALUES ('txt:' || v); END $$",
    )
    .unwrap();
    d.execute("CALL compat_log(7)").unwrap();
    d.execute("CALL compat_log('ok')").unwrap();
    let tags: Vec<String> = d
        .query("SELECT tag FROM compat_call_log ORDER BY tag", &[])
        .unwrap()
        .into_iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(tags, vec!["int:7", "txt:ok"]);

    // 2. Polymorphic PL/pgSQL with local polymorphic `DECLARE`
    d.execute(
        "CREATE FUNCTION compat_echo_plus(a anyelement) RETURNS anyelement LANGUAGE plpgsql AS $$ \
         DECLARE tmp anyelement := a; \
         BEGIN RETURN tmp; END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT compat_echo_plus(42)"), 42);
    assert_eq!(scalar_str(&d, "SELECT compat_echo_plus('hi'::text)"), "hi");

    // Returning polymorphic type without any polymorphic IN/INOUT param raises 42P13
    let err = d
        .execute("CREATE FUNCTION compat_bad_poly() RETURNS anyelement AS $$ SELECT 1 $$ LANGUAGE sql")
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "42P13");
}

#[test]
fn non_public_schema_search_path_routines_triggers_sequences_and_admin() {
    let d = db();
    d.execute("CREATE USER app_owner WITH LOGIN SUPERUSER NOCREATEDB CREATEROLE INHERIT REPLICATION CONNECTION LIMIT -1")
        .unwrap();
    d.execute(
        "CREATE DATABASE compat_db WITH OWNER = app_owner ENCODING = 'UTF8' TABLESPACE = pg_default CONNECTION LIMIT = -1",
    )
    .unwrap();
    d.execute("CREATE SCHEMA u1 AUTHORIZATION app_owner").unwrap();
    d.execute("SET search_path TO u1").unwrap();

    d.execute("CREATE SEQUENCE u1.item_seq START 10").unwrap();
    assert_eq!(scalar_i64(&d, "SELECT nextval('u1.item_seq')"), 10);
    d.execute("ALTER SEQUENCE u1.item_seq RESTART WITH 50").unwrap();
    assert_eq!(scalar_i64(&d, "SELECT nextval('u1.item_seq')"), 50);

    d.execute("CREATE TABLE items (id INT PRIMARY KEY, v INT, note TEXT)")
        .unwrap();
    d.execute(
        "CREATE FUNCTION bump(x INT) RETURNS INT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN x + 1; END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT bump(5)"), 6);
    assert_eq!(scalar_i64(&d, "SELECT u1.bump(9)"), 10);

    d.execute(
        "CREATE FUNCTION u1.stamp_note() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN NEW.note := 'v=' || NEW.v; RETURN NEW; END $$",
    )
    .unwrap();
    d.execute(
        "CREATE TRIGGER items_stamp BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION u1.stamp_note()",
    )
    .unwrap();
    d.execute("INSERT INTO items (id, v, note) VALUES (1, 77, '')").unwrap();
    assert_eq!(scalar_str(&d, "SELECT note FROM items WHERE id = 1"), "v=77");

    // Routine admin & comment-prefixed ACL + DROP ROUTINE
    d.execute("ALTER FUNCTION u1.bump(INT) RENAME TO bump2").unwrap();
    assert_eq!(scalar_i64(&d, "SELECT u1.bump2(4)"), 5);
    d.execute("-- comment header\nREVOKE ALL ON SCHEMA u1 FROM PUBLIC;")
        .unwrap();
    d.execute("DROP ROUTINE u1.bump2(INT)").unwrap();
    assert!(d.query("SELECT u1.bump2(4)", &[]).is_err());

    // Foreign key with MATCH FULL
    d.execute("CREATE TABLE parent_t (pid INT PRIMARY KEY)").unwrap();
    d.execute("CREATE TABLE child_t (cid INT PRIMARY KEY, pid INT REFERENCES parent_t(pid) MATCH FULL)")
        .unwrap();
}

#[test]
fn composite_types_views_delegate_return_next_and_numeric_for_bounds() {
    let d = db();
    d.execute("CREATE SCHEMA u1").unwrap();
    d.execute("SET search_path TO u1").unwrap();

    d.execute("CREATE TYPE u1.node_row AS (id INT, label TEXT, score NUMERIC)")
        .unwrap();
    d.execute("CREATE VIEW u1.node_view AS SELECT 1 AS id, 'root'::text AS label, 10::numeric AS score")
        .unwrap();

    d.execute(
        "CREATE FUNCTION u1.leaf_srf(p_id INT, p_lbl TEXT) RETURNS SETOF u1.node_row LANGUAGE plpgsql AS $$ \
         DECLARE r u1.node_row; \
         BEGIN \
           r.id := p_id; \
           r.label := p_lbl; \
           r.score := p_id * 10; \
           RETURN NEXT r; \
           RETURN; \
         END $$",
    )
    .unwrap();

    d.execute(
        "CREATE FUNCTION u1.tree_srf(p_start NUMERIC, p_end NUMERIC) RETURNS SETOF u1.node_row LANGUAGE plpgsql AS $$ \
         DECLARE v u1.node_view; \
         BEGIN \
           v.id := 0; v.label := 'head'; v.score := 0; \
           RETURN NEXT v; \
           FOR i IN p_start..p_end LOOP \
             RETURN NEXT leaf_srf(i, 'lvl-' || i); \
           END LOOP; \
           v := NULL; \
           v.score := 99; \
           v.label := 'after-null'; \
           v.id := 42; \
           RETURN NEXT v; \
           RETURN; \
         END $$",
    )
    .unwrap();

    let rows = d
        .query("SELECT id, label, score FROM tree_srf(1, 3) ORDER BY id", &[])
        .unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].values[1], Value::String("head".into()));
    assert_eq!(rows[1].values[1], Value::String("lvl-1".into()));
    assert_eq!(rows[3].values[1], Value::String("lvl-3".into()));
    assert_eq!(rows[4].values[0], Value::Int4(42));
    assert_eq!(rows[4].values[1], Value::String("after-null".into()));
    assert_eq!(rows[4].values[2], Value::Numeric("99".into()));
}

#[test]
fn scalar_operators_iso_to_char_and_comma_join_hash_plan() {
    let d = db();

    // DateStyle DMY input parsing for DATE and TIMESTAMPTZ
    d.execute("SET datestyle = \"ISO, DMY\"").unwrap();
    let dmy_rows = d
        .query("SELECT '18-12-2013'::timestamptz::date::text, '04-08-2014'::date::text", &[])
        .unwrap();
    assert_eq!(dmy_rows[0].values[0], Value::String("2013-12-18".into()));
    assert_eq!(dmy_rows[0].values[1], Value::String("2014-08-04".into()));

    // ISO week/year/day tokens
    let iso = scalar_str(&d, "SELECT to_char(DATE '2026-01-05', 'IYYY-IYY-IY-I-IW-ID')");
    assert_eq!(iso, "2026-026-26-6-02-1");

    // Both FTS @@ and JSONB @@ jsonpath work properly
    assert!(scalar_bool(
        &d,
        "SELECT to_tsvector('english', 'helios fast database') @@ to_tsquery('english', 'database')"
    ));
    assert!(scalar_bool(
        &d,
        "SELECT '{\"x\": 42}'::jsonb @@ '$.x == 42'::jsonpath"
    ));

    // range && multirange + non-literal ARRAY[...]
    assert!(scalar_bool(
        &d,
        "SELECT int4range(5, 10) && int4multirange(int4range(1, 3), int4range(8, 12))"
    ));
    assert!(!d
        .query("SELECT ARRAY[int4multirange(int4range(1, 4))]", &[])
        .unwrap()
        .is_empty());

    // Float power overflow raises SQLSTATE 22003
    let err = d.query("SELECT 2.0::float8 ^ 2000.0", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&err), "22003");

    // Comma join with equality predicate upgrades CrossJoin -> Inner/HashJoin
    d.execute("CREATE TABLE j_a (k INT PRIMARY KEY, av TEXT)").unwrap();
    d.execute("CREATE TABLE j_b (k INT PRIMARY KEY, bv TEXT)").unwrap();
    let plan = d
        .query("EXPLAIN SELECT j_a.av, j_b.bv FROM j_a, j_b WHERE j_a.k = j_b.k", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.values[0].to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("HashJoin") || plan.contains("Inner"),
        "expected comma join with equality predicate to avoid bare CrossJoin:\n{plan}"
    );

    // Schema-qualified overloaded scalar SRF resolves bare routine column name
    d.execute("CREATE SCHEMA srf_ns").unwrap();
    d.execute(
        "CREATE FUNCTION srf_ns.roots(p_n INT) RETURNS SETOF TEXT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN NEXT 'a-'; RETURN; END $$",
    )
    .unwrap();
    d.execute(
        "CREATE FUNCTION srf_ns.roots(p_n INT, p_tag TEXT) RETURNS SETOF TEXT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN NEXT p_tag || '-'; RETURN; END $$",
    )
    .unwrap();
    assert_eq!(scalar_str(&d, "SELECT rtrim(roots, '-') FROM srf_ns.roots(1)"), "a");
    assert_eq!(scalar_str(&d, "SELECT rtrim(roots, '-') FROM srf_ns.roots(1, 'b')"), "b");

    // DISTINCT ON referencing SELECT output alias with positional ORDER BY
    d.execute("CREATE TABLE tree_edges (leaf TEXT, score INT)").unwrap();
    d.execute(
        "INSERT INTO tree_edges VALUES ('a-b', 5), ('a-b', 20), ('c-d-e', 10)",
    )
    .unwrap();
    let distinct_rows = d
        .query(
            "SELECT DISTINCT ON (eff_lvl, leaf) \
             (length(leaf) - length(replace(leaf, '-', '')) + 1) AS eff_lvl, leaf, score \
             FROM tree_edges ORDER BY 1, 2, score DESC",
            &[],
        )
        .unwrap();
    assert_eq!(distinct_rows.len(), 2);
    assert_eq!(distinct_rows[0].values[0], Value::Int4(2));
    assert_eq!(distinct_rows[0].values[1], Value::String("a-b".into()));
    assert_eq!(distinct_rows[0].values[2], Value::Int4(20));
    assert_eq!(distinct_rows[1].values[0], Value::Int4(3));
    assert_eq!(distinct_rows[1].values[1], Value::String("c-d-e".into()));
    assert_eq!(distinct_rows[1].values[2], Value::Int4(10));
}

#[test]
fn select_into_fewer_cols_composite_return_and_overload_type_inference() {
    let d = db();

    // 1. PostgreSQL parity: `SELECT 1 INTO a, b` sets trailing target `b` to NULL.
    d.execute(
        "CREATE FUNCTION few_into() RETURNS TEXT LANGUAGE plpgsql AS $$ \
         DECLARE a INT := 9; b TEXT := 'keep'; \
         BEGIN SELECT 1 INTO a, b; RETURN a || ':' || coalesce(b, 'NULL'); END $$",
    )
    .unwrap();
    assert_eq!(scalar_str(&d, "SELECT few_into()"), "1:NULL");

    // 2. Non-SETOF composite return (`RETURNS tr_pair`) in SQL and PL/pgSQL functions.
    d.execute("CREATE TYPE tr_pair AS (total NUMERIC, peak INT)").unwrap();
    d.execute("CREATE TABLE pair_src (k INT PRIMARY KEY, v INT)").unwrap();
    d.execute("INSERT INTO pair_src VALUES (1, 10), (2, 30)").unwrap();

    d.execute(
        "CREATE FUNCTION pair_sql(min_k INT) RETURNS tr_pair LANGUAGE sql AS $$ \
         SELECT sum(v), max(v) FROM pair_src WHERE k >= $1 $$",
    )
    .unwrap();
    let tbl_rows = d.query("SELECT total, peak FROM pair_sql(1)", &[]).unwrap();
    assert_eq!(tbl_rows.len(), 1);
    assert_eq!(tbl_rows[0].values[0], Value::Numeric("40".into()));
    assert_eq!(tbl_rows[0].values[1], Value::Int4(30));
    assert_eq!(scalar_str(&d, "SELECT pair_sql(1)"), "(40,30)");

    d.execute(
        "CREATE FUNCTION pair_pl(min_k INT) RETURNS tr_pair LANGUAGE plpgsql AS $$ \
         BEGIN RETURN '(99,77)'; END $$",
    )
    .unwrap();
    let pl_rows = d.query("SELECT total, peak FROM pair_pl(1)", &[]).unwrap();
    assert_eq!(pl_rows.len(), 1);
    assert_eq!(pl_rows[0].values[0], Value::Numeric("99".into()));
    assert_eq!(pl_rows[0].values[1], Value::Int4(77));

    // 3. Overloaded scalar return type inference chooses matching argument types.
    d.execute(
        "CREATE FUNCTION ov_gc(k TEXT, v INT) RETURNS BOOLEAN LANGUAGE plpgsql AS $$ BEGIN RETURN v > 0; END $$",
    )
    .unwrap();
    d.execute(
        "CREATE FUNCTION ov_gc(k TEXT, scope TEXT) RETURNS NUMERIC LANGUAGE plpgsql AS $$ BEGIN RETURN 2; END $$",
    )
    .unwrap();
    d.execute("CREATE TABLE ov_schema_probe AS SELECT ov_gc('a', 1) AS b_col, ov_gc('a', 's1') AS n_col")
        .unwrap();
    let probe_schema = d.storage.catalog().get_table_schema("ov_schema_probe").unwrap();
    assert_eq!(probe_schema.columns[0].data_type, heliosdb_nano::DataType::Boolean);
    assert_eq!(probe_schema.columns[1].data_type, heliosdb_nano::DataType::Numeric);
}

#[test]
fn plpgsql_trace_guc_streams_call_exception_and_trigger_execution() {
    let d = db();

    d.execute("CREATE TABLE tr_items (id INT PRIMARY KEY, qty INT, tag TEXT)").unwrap();
    d.execute(
        "CREATE FUNCTION tr_items_guard() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF NEW.qty < 0 THEN NEW.qty := 0; NEW.tag := 'clamped'; END IF; \
           RETURN NEW; \
         END $$",
    )
    .unwrap();
    d.execute(
        "CREATE TRIGGER tr_items_biu BEFORE UPDATE ON tr_items FOR EACH ROW EXECUTE PROCEDURE tr_items_guard()",
    )
    .unwrap();
    d.execute(
        "CREATE FUNCTION upsert_item(p_id INT, p_qty INT) RETURNS VOID LANGUAGE plpgsql AS $$ \
         BEGIN \
           INSERT INTO tr_items VALUES (p_id, p_qty, 'ins'); \
         EXCEPTION WHEN unique_violation THEN \
           UPDATE tr_items SET qty = p_qty WHERE id = p_id; \
         END $$",
    )
    .unwrap();

    // Seed first row with tracing off -> 0 trace notices.
    assert_eq!(scalar_str(&d, "SHOW plpgsql.trace"), "off");
    d.execute("SELECT upsert_item(1, 10)").unwrap();
    assert!(d.take_embedded_notices().is_empty());

    // Invalid value rejected with SQLSTATE 22023.
    let bad = d.execute("SET plpgsql.trace = 'bogus'").unwrap_err();
    assert_eq!(sqlstate_for_error(&bad), "22023");

    // Full trace (`all`) captures call entry/exit, SQL, exception catch, trigger firing & NEW assignment.
    d.execute("SET plpgsql.trace = 'all'").unwrap();
    assert_eq!(scalar_str(&d, "SHOW plpgsql.trace"), "all");
    d.execute("SELECT upsert_item(1, -5)").unwrap();
    let all_notices: Vec<String> = d
        .take_embedded_notices()
        .into_iter()
        .map(|n| n.message)
        .collect();
    assert!(
        all_notices.iter().any(|m| m.contains("[TRACE d=1] -> CALL FUNCTION upsert_item")),
        "missing d=1 call trace: {all_notices:?}"
    );
    assert!(
        all_notices.iter().any(|m| m.contains("EXCEPTION CAUGHT:")),
        "missing exception catch trace: {all_notices:?}"
    );
    assert!(
        all_notices.iter().any(|m| m.contains("[TRACE d=2]") && m.contains("FIRE TRIGGER tr_items_biu")),
        "missing d=2 trigger trace: {all_notices:?}"
    );
    assert!(
        all_notices.iter().any(|m| m.contains("TRIGGER SET NEW.qty := 0")),
        "missing NEW.qty assignment trace: {all_notices:?}"
    );
    assert!(
        all_notices
            .iter()
            .any(|m| m.contains("EXIT TRIGGER tr_items_biu => RETURN NEW (modified_cols=[qty, tag])")),
        "missing trigger summary with modified_cols: {all_notices:?}"
    );

    // Calls-only trace (`calls`) omits statement lines while preserving hierarchy.
    d.execute("SET plpgsql.trace = 'calls'").unwrap();
    assert_eq!(scalar_str(&d, "SHOW plpgsql.trace"), "calls");
    d.execute("SELECT upsert_item(1, -2)").unwrap();
    let calls_notices: Vec<String> = d
        .take_embedded_notices()
        .into_iter()
        .map(|n| n.message)
        .collect();
    assert!(calls_notices.iter().any(|m| m.contains("CALL FUNCTION upsert_item")));
    assert!(calls_notices.iter().any(|m| m.contains("FIRE TRIGGER tr_items_biu")));
    assert!(
        !calls_notices.iter().any(|m| m.contains("TRIGGER SET NEW.qty")),
        "calls-only mode should omit statement-level lines: {calls_notices:?}"
    );

    // RESET turns tracing off again.
    d.execute("RESET plpgsql.trace").unwrap();
    assert_eq!(scalar_str(&d, "SHOW plpgsql.trace"), "off");
    d.execute("SELECT upsert_item(1, 20)").unwrap();
    assert!(d.take_embedded_notices().is_empty());
}
