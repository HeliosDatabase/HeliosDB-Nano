#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Wave 3 (`pg18-types` + `pg18-icu` + RFC-9535 `jsonpath`) pure-Rust tests.

use heliosdb_nano::{DataType, EmbeddedDatabase, Value};
use tempfile::TempDir;

#[test]
fn wave3_value_size_invariant_and_oid_money_lsn_temporal() {
    assert_eq!(std::mem::size_of::<Value>(), 40);

    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // OID, MONEY, PG_LSN arithmetic & casts
    let rows = db
        .query(
            "SELECT 42::oid, pg_typeof(42::oid), \
             ('$12.50'::money + '$7.50'::money)::text, \
             ('$10.00'::money * 2)::text, \
             ('0/16B3748'::pg_lsn - '0/16B3700'::pg_lsn)::numeric::int8",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0].data_type(), DataType::Oid);
    assert_eq!(rows[0].values[1], Value::String("oid".to_string()));
    assert_eq!(rows[0].values[2], Value::String("$20.00".to_string()));
    assert_eq!(rows[0].values[3], Value::String("$20.00".to_string()));
    assert_eq!(rows[0].values[4], Value::Int8(72));

    // Temporal special literals & Interval * Float8
    let t_rows = db
        .query(
            "SELECT 'epoch'::date::text, 'infinity'::date = 'infinity'::date, \
             '-infinity'::date < 'epoch'::date, \
             'infinity'::timestamptz = 'infinity'::timestamptz, \
             INTERVAL '10 seconds' * 2.5",
            &[],
        )
        .unwrap();
    assert_eq!(t_rows[0].values[0], Value::String("1970-01-01".to_string()));
    assert_eq!(t_rows[0].values[1], Value::Boolean(true));
    assert_eq!(t_rows[0].values[2], Value::Boolean(true));
    assert_eq!(t_rows[0].values[3], Value::Boolean(true));
    assert_eq!(t_rows[0].values[4], Value::Interval(25_000_000));
}

#[test]
fn wave3_ranges_and_multiranges_canonicalization_ops_and_persistence() {
    let dir = TempDir::new().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("CREATE TABLE reservations (id INT PRIMARY KEY, span INT4RANGE, ms INT4MULTIRANGE)")
            .unwrap();
        db.execute(
            "INSERT INTO reservations VALUES \
             (1, '[1,4]'::int4range, '{[1,4],[8,10]}'::int4multirange), \
             (2, '[10,20)'::int4range, multirange('[10,15)'::int4range))",
        )
        .unwrap();

        let eq = db.query("SELECT '[1,4]'::int4range = '[1,5)'::int4range", &[]).unwrap();
        assert_eq!(eq[0].values[0], Value::Boolean(true));

        let ops = db
            .query(
                "SELECT '[1,5)'::int4range @> 3, \
                 3 <@ '[1,5)'::int4range, \
                 '[1,5)'::int4range && '[4,8)'::int4range, \
                 ('[1,4]'::int4range + '[5,8]'::int4range)::text, \
                 ('[1,6)'::int4range * '[4,9)'::int4range)::text, \
                 ('[1,8)'::int4range - '[3,10)'::int4range)::text, \
                 ('{[1,8)}'::int4multirange - '{[3,5)}'::int4multirange)::text, \
                 '[1,4)'::int4range -|- '[4,8)'::int4range, \
                 lower('[1,4]'::int4range), \
                 upper('[1,4]'::int4range), \
                 lower_inc('[1,5)'::int4range), \
                 upper_inc('[1,5)'::int4range), \
                 lower_inf('(,5)'::int4range), \
                 upper_inf('[1,)'::int4range), \
                 isempty('empty'::int4range), \
                 range_merge('[1,3)'::int4range, '[6,9)'::int4range)::text, \
                 pg_input_is_valid('[1,10]', 'int4range'), \
                 pg_input_is_valid('bad', 'int4range')",
                &[],
            )
            .unwrap();
        let v = &ops[0].values;
        assert_eq!(v[0], Value::Boolean(true));
        assert_eq!(v[1], Value::Boolean(true));
        assert_eq!(v[2], Value::Boolean(true));
        assert_eq!(v[3], Value::String("[1,9)".to_string()));
        assert_eq!(v[4], Value::String("[4,6)".to_string()));
        assert_eq!(v[5], Value::String("[1,3)".to_string()));
        assert_eq!(v[6], Value::String("{[1,3),[5,8)}".to_string()));
        assert_eq!(v[7], Value::Boolean(true));
        assert_eq!(v[8], Value::Int4(1));
        assert_eq!(v[9], Value::Int4(5));
        assert_eq!(v[10], Value::Boolean(true));
        assert_eq!(v[11], Value::Boolean(false));
        assert_eq!(v[12], Value::Boolean(true));
        assert_eq!(v[13], Value::Boolean(true));
        assert_eq!(v[14], Value::Boolean(true));
        assert_eq!(v[15], Value::String("[1,9)".to_string()));
        assert_eq!(v[16], Value::Boolean(true));
        assert_eq!(v[17], Value::Boolean(false));

        // Non-contiguous single-range subtraction raises SQLSTATE 22000 (PG parity)
        let non_contig = db
            .query("SELECT '[1,8)'::int4range - '[3,5)'::int4range", &[])
            .unwrap_err();
        assert_eq!(non_contig.raised_sqlstate(), Some("22000"));
    }

    // Reopen durable DB to verify prefix_decode / bincode Value::PgScalar tag 21 round-trip
    let reopened = EmbeddedDatabase::new(dir.path()).unwrap();
    let rows = reopened
        .query(
            "SELECT id, span::text, ms::text FROM reservations WHERE span @> 3 ORDER BY id",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0], Value::Int4(1));
    assert_eq!(rows[0].values[1], Value::String("[1,5)".to_string()));
    assert_eq!(rows[0].values[2], Value::String("{[1,5),[8,11)}".to_string()));
}

#[test]
fn wave3_network_and_2d_geometry_types_operators_and_functions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // INET / CIDR / MACADDR / MACADDR8
    let net = db
        .query(
            "SELECT '192.168.1.5/24'::inet << '192.168.0.0/16'::cidr, \
             '192.168.1.0/24'::cidr <<= '192.168.1.0/24'::cidr, \
             '192.168.0.0/16'::cidr >> '192.168.1.5/24'::inet, \
             '192.168.1.5/24'::inet && '192.168.1.0/24'::cidr, \
             host('192.168.1.5/24'::inet), \
             network('192.168.1.5/24'::inet)::text, \
             broadcast('192.168.1.5/24'::inet)::text, \
             netmask('192.168.1.5/24'::inet)::text, \
             hostmask('192.168.1.5/24'::inet)::text, \
             masklen('192.168.1.5/24'::inet), \
             family('192.168.1.5/24'::inet), \
             set_masklen('192.168.1.5/24'::inet, 16)::text, \
             '08:00:2b:01:02:03'::macaddr::text, \
             '08:00:2b:01:02:03'::macaddr::macaddr8::text, \
             ('192.168.1.10'::inet + 5)::text, \
             ('192.168.1.10'::inet - '192.168.1.2'::inet), \
             pg_input_is_valid('192.168.1.5/24', 'inet'), \
             pg_input_is_valid('999.1.1.1', 'inet')",
            &[],
        )
        .unwrap();
    let nv = &net[0].values;
    assert_eq!(nv[0], Value::Boolean(true));
    assert_eq!(nv[1], Value::Boolean(true));
    assert_eq!(nv[2], Value::Boolean(true));
    assert_eq!(nv[3], Value::Boolean(true));
    assert_eq!(nv[4], Value::String("192.168.1.5".to_string()));
    assert_eq!(nv[5], Value::String("192.168.1.0/24".to_string()));
    assert_eq!(nv[6], Value::String("192.168.1.255/24".to_string()));
    assert_eq!(nv[7], Value::String("255.255.255.0".to_string()));
    assert_eq!(nv[8], Value::String("0.0.0.255".to_string()));
    assert_eq!(nv[9], Value::Int4(24));
    assert_eq!(nv[10], Value::Int4(4));
    assert_eq!(nv[11], Value::String("192.168.1.5/16".to_string()));
    assert_eq!(nv[12], Value::String("08:00:2b:01:02:03".to_string()));
    assert_eq!(nv[13], Value::String("08:00:2b:ff:fe:01:02:03".to_string()));
    assert_eq!(nv[14], Value::String("192.168.1.15".to_string()));
    assert_eq!(nv[15], Value::Int8(8));
    assert_eq!(nv[16], Value::Boolean(true));
    assert_eq!(nv[17], Value::Boolean(false));

    // 2D Geometry
    let geo = db
        .query(
            "SELECT point(0, 0) <-> point(3, 4), \
             '(10,10),(0,0)'::box @> point(5, 5), \
             '<(0,0),5>'::circle @> point(3, 4), \
             area('(10,4),(0,0)'::box), \
             center('(10,4),(0,0)'::box)::text, \
             npoints('((0,0),(1,0),(1,1),(0,1))'::polygon), \
             diameter('<(0,0),5>'::circle), \
             width('(10,4),(0,0)'::box), \
             height('(10,4),(0,0)'::box), \
             isclosed('((0,0),(1,1))'::path), \
             isopen('[(0,0),(1,1)]'::path), \
             (point(1, 2) + point(3, 4))::text",
            &[],
        )
        .unwrap();
    let gv = &geo[0].values;
    assert_eq!(gv[0], Value::Float8(5.0));
    assert_eq!(gv[1], Value::Boolean(true));
    assert_eq!(gv[2], Value::Boolean(true));
    assert_eq!(gv[3], Value::Float8(40.0));
    assert_eq!(gv[4], Value::String("(5,2)".to_string()));
    assert_eq!(gv[5], Value::Int4(4));
    assert_eq!(gv[6], Value::Float8(10.0));
    assert_eq!(gv[7], Value::Float8(10.0));
    assert_eq!(gv[8], Value::Float8(4.0));
    assert_eq!(gv[9], Value::Boolean(true));
    assert_eq!(gv[10], Value::Boolean(true));
    assert_eq!(gv[11], Value::String("(4,6)".to_string()));
}

#[test]
fn wave3_jsonpath_rfc9535_subqueries_and_icu_collations() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // ::jsonpath syntax validation + pg_input_is_valid
    assert!(db.query("SELECT '$.items[*].price'::jsonpath", &[]).is_ok());
    assert!(db.query("SELECT '$.['::jsonpath", &[]).is_err());
    assert_eq!(
        db.query(
            "SELECT pg_input_is_valid('$.a[*]', 'jsonpath'), pg_input_is_valid('$.[', 'jsonpath')",
            &[]
        )
        .unwrap()[0]
            .values,
        vec![Value::Boolean(true), Value::Boolean(false)]
    );

    // .keyvalue(), like_regex, arithmetic, @?, @@
    let jp = db
        .query(
            r#"SELECT
                jsonb_path_query_array('{"a": 10, "b": 20}'::jsonb, '$.keyvalue()'::jsonpath)::text,
                '{"name": "HeliosDB"}'::jsonb @? '$.name like_regex "^helios" flag "i"',
                '{"name": "HeliosDB"}'::jsonb @@ '$.name like_regex "^helios" flag "i"',
                jsonb_path_query_first('{"x": 4, "y": 3}'::jsonb, '($.x + $.y) * 2'::jsonpath)::text,
                jsonb_path_query_first('{"x": 4, "y": 3}'::jsonb, '$.x + $.y * 2'::jsonpath)::text"#,
            &[],
        )
        .unwrap();
    assert!(matches!(&jp[0].values[0], Value::String(s) if s.contains("\"key\":\"a\"") && s.contains("\"value\":10")));
    assert_eq!(jp[0].values[1], Value::Boolean(true));
    assert_eq!(jp[0].values[2], Value::Boolean(true));
    assert_eq!(jp[0].values[3], Value::String("14".to_string()));
    assert_eq!(jp[0].values[4], Value::String("10".to_string()));

    // General scalar subqueries in WHERE (`1 = (SELECT ...)` and `1 IN (SELECT ...)`) + 21000
    db.execute("CREATE TABLE jt_src (id INT PRIMARY KEY, doc JSONB)")
        .unwrap();
    db.execute(r#"INSERT INTO jt_src VALUES (1, '{"tags":["alpha","beta"]}'), (2, '{"tags":["gamma"]}')"#)
        .unwrap();
    let eq_sub = db
        .query("SELECT id FROM jt_src WHERE 'alpha' = (SELECT 'alpha')", &[])
        .unwrap();
    assert_eq!(eq_sub.len(), 2);
    let in_sub = db
        .query(
            "SELECT id FROM jt_src WHERE id IN (SELECT id FROM jt_src WHERE id = 2)",
            &[],
        )
        .unwrap();
    assert_eq!(in_sub.len(), 1);
    assert_eq!(in_sub[0].values[0], Value::Int4(2));
    let multi_err = db.query("SELECT (SELECT id FROM jt_src)", &[]).unwrap_err();
    assert_eq!(multi_err.raised_sqlstate(), Some("21000"));

    // pg18-icu collations
    db.execute("CREATE COLLATION nd_ci (provider = icu, locale = 'en-u-ks-level1', deterministic = false)")
        .unwrap();
    let icu = db
        .query(
            "SELECT 'Apple' = 'apple' COLLATE \"C\", \
             'apple' < 'Banana' COLLATE \"en-u-ks-level1\", \
             'café' = 'cafe' COLLATE nd_ci, \
             'item2' < 'item10' COLLATE \"en-u-kn-true\", \
             'item10' < 'item2' COLLATE \"C\", \
             'Apple' = 'apple' COLLATE nd_ci",
            &[],
        )
        .unwrap();
    assert_eq!(icu[0].values[0], Value::Boolean(false));
    assert_eq!(icu[0].values[1], Value::Boolean(true));
    assert_eq!(icu[0].values[2], Value::Boolean(true));
    assert_eq!(icu[0].values[3], Value::Boolean(true));
    assert_eq!(icu[0].values[4], Value::Boolean(true));
    assert_eq!(icu[0].values[5], Value::Boolean(true));

    // Collation mismatch SQLSTATE 42P21
    let mismatch = db
        .query("SELECT 'a' COLLATE \"C\" < 'b' COLLATE \"en-u-ks-level1\"", &[])
        .unwrap_err();
    assert_eq!(mismatch.raised_sqlstate(), Some("42P21"));
}

/// The conditions, sums and brackets of a path are levels of a tree. A path with
/// more of them than the running thread can go down is refused with 54001, as in
/// PostgreSQL 18, and one of a usual length works.
#[test]
fn a_path_deeper_than_the_stack_is_refused() {
    let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024).spawn(|| {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let exists = |path: String| {
            db.query(&format!("SELECT jsonb_path_exists('{{\"a\":1}}', '{path}')"), &[])
                .map(|rows| rows[0].values[0].clone())
        };
        for path in [
            format!("$ ? (@.a == 1{})", " && @.a == 1".repeat(20)),
            format!("$ ? (@.a == 41{})", " - 1".repeat(40)),
            format!("$ ? ({}@.a == 1{})", "(".repeat(20), ")".repeat(20)),
        ] {
            assert_eq!(exists(path.clone()).unwrap(), Value::Boolean(true), "{path}");
        }
        for path in [
            format!("$ ? (@.a == 1{})", " && @.a == 1".repeat(50_000)),
            format!("$ ? (@.a == 1{})", " + 1".repeat(50_000)),
            format!("$ ? ({}@.a == 1{})", "(".repeat(50_000), ")".repeat(50_000)),
            format!("$ ? ({}(@.a == 1))", "!".repeat(50_000)),
            format!("{}$.a", "-".repeat(50_000)),
        ] {
            let start: String = path.chars().take(30).collect();
            let error = exists(path).unwrap_err();
            assert_eq!(error.raised_sqlstate(), Some("54001"), "{start}: {error}");
        }
        assert_eq!(exists("$.a".to_string()).unwrap(), Value::Boolean(true));
    });
    thread.unwrap().join().unwrap();
}
