#![allow(clippy::unwrap_used, clippy::expect_used)]

use heliosdb_nano::{Config, EmbeddedDatabase, Value};

const _: () = assert!(std::mem::size_of::<Value>() == 40);

#[test]
fn test_pg18_wave1_typed_literals_operators_and_isnull() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // PG typed literals + OPERATOR(pg_catalog.op) + pg_catalog."char" + interval preservation
    let rows = db
        .query(
            "SELECT bool 't', boolean 'false', int4 '42', numeric(10, 2) '12.34'::numeric, \
             pg_catalog.\"char\" 'abcdef', 65::int4::\"char\", \
             1 OPERATOR(pg_catalog.+) 2 OPERATOR(pg_catalog.*) 3, \
             INTERVAL '1 day' > INTERVAL '1 hour'",
            &[],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0].values;
    assert_eq!(r[0], Value::Boolean(true));
    assert_eq!(r[1], Value::Boolean(false));
    assert_eq!(r[2], Value::Int4(42));
    assert_eq!(r[3], Value::Numeric("12.34".to_string()));
    assert_eq!(r[4], Value::String("a".to_string()));
    assert_eq!(r[5], Value::String("A".to_string()));
    assert_eq!(r[6], Value::Int4(7));
    assert_eq!(r[7], Value::Boolean(true));

    // Temporal special literals
    let trows = db
        .query(
            "SELECT date 'epoch', time 'allballs', \
             date 'tomorrow' > date 'yesterday', \
             timestamptz 'today' <= timestamptz 'now', \
             date '-infinity' < date '1900-01-01', \
             date 'infinity' > date '2100-01-01'",
            &[],
        )
        .unwrap();
    let tr = &trows[0].values;
    assert_eq!(tr[0].to_string(), "'1970-01-01'");
    assert_eq!(tr[1].to_string(), "'00:00:00'");
    assert_eq!(tr[2], Value::Boolean(true));
    assert_eq!(tr[3], Value::Boolean(true));
    assert_eq!(tr[4], Value::Boolean(true));
    assert_eq!(tr[5], Value::Boolean(true));

    // Postfix isnull / notnull in SQL and PL/pgSQL triggers
    let irows = db
        .query("SELECT NULL isnull, 1 notnull, 1 isnull, NULL notnull", &[])
        .unwrap();
    assert_eq!(
        irows[0].values.as_slice(),
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(false)
        ]
    );

    db.execute("CREATE TABLE w1_trig_t (id INT, note TEXT)").unwrap();
    db.execute(
        "CREATE FUNCTION w1_fill_note() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF NEW.note isnull THEN \
             NEW.note := 'was_null'; \
           ELSIF NEW.note notnull THEN \
             NEW.note := NEW.note || '_ok'; \
           END IF; \
           RETURN NEW; \
         END; \
         $$",
    )
    .unwrap();
    db.execute("CREATE TRIGGER tr_w1_fill BEFORE INSERT ON w1_trig_t FOR EACH ROW EXECUTE FUNCTION w1_fill_note()")
        .unwrap();
    db.execute("INSERT INTO w1_trig_t VALUES (1, NULL), (2, 'hi')").unwrap();
    let tcheck = db.query("SELECT note FROM w1_trig_t ORDER BY id", &[]).unwrap();
    assert_eq!(tcheck[0].values[0], Value::String("was_null".to_string()));
    assert_eq!(tcheck[1].values[0], Value::String("hi_ok".to_string()));
}

#[test]
fn test_pg18_wave1_sql_dialect_and_json_operators() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE w1_items (id INT PRIMARY KEY, doc JSONB)")
        .unwrap();
    db.execute("INSERT INTO w1_items VALUES (1, '{\"a\":1,\"b\":2,\"wait\":null}'), (2, '{\"c\":3}')")
        .unwrap();

    // Default embedded polyglot mode keeps ? as positional placeholder
    let poly_rows = db
        .query_params("SELECT id FROM w1_items WHERE id = ?", &[Value::Int4(2)])
        .unwrap();
    assert_eq!(poly_rows[0].values[0], Value::Int4(2));

    // Multi-char PG JSON operators always preserved even in polyglot mode
    let multi = db
        .query(
            "SELECT doc ?| ARRAY['a', 'z'], doc ?& ARRAY['a', 'b'], \
             doc @? '$.wait ? (@ == null)', doc @@ '$.a == 1' FROM w1_items WHERE id = 1",
            &[],
        )
        .unwrap();
    assert_eq!(
        multi[0].values.as_slice(),
        &[
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true),
            Value::Boolean(true)
        ]
    );

    // Switching sql_dialect to 'postgres' preserves standalone ? as JSONB key-exists operator
    db.execute("SET sql_dialect = 'postgres'").unwrap();
    let show_dial = db.query("SHOW sql_dialect", &[]).unwrap();
    assert_eq!(show_dial[0].values[0], Value::String("postgres".to_string()));

    let pg_op = db
        .query("SELECT doc ? 'a', doc ? 'z' FROM w1_items WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        pg_op[0].values.as_slice(),
        &[Value::Boolean(true), Value::Boolean(false)]
    );

    // Parameterized $1/$2 query on embedded with ? operator ALSO keeps ? as operator!
    let pg_param = db
        .query_params(
            "SELECT $1::jsonb ? $2",
            &[Value::Json("{\"k\":1}".to_string()), Value::String("k".to_string())],
        )
        .unwrap();
    assert_eq!(pg_param[0].values[0], Value::Boolean(true));

    // Embedded query with non-empty params and NO $N still treats ? as placeholder even after SET sql_dialect = 'postgres'
    let compat_q = db
        .query_params("SELECT id FROM w1_items WHERE id = ?", &[Value::Int4(1)])
        .unwrap();
    assert_eq!(compat_q[0].values[0], Value::Int4(1));
}

#[test]
fn test_pg18_wave1_column_headers_named_args_json_scale_and_input_validation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE w1_hdr (id INT, name TEXT)").unwrap();
    db.execute("INSERT INTO w1_hdr VALUES (1, 'Alice')").unwrap();

    // PG FigureColnameInternal column headers on casts
    let (_, cols) = db
        .query_with_columns(
            "SELECT 0::boolean, bool 't', 'a'::\"char\", 'abc'::char(3), id::text, upper(name)::varchar FROM w1_hdr",
        )
        .unwrap();
    assert_eq!(cols, vec!["bool", "bool", "char", "bpchar", "id", "upper"]);

    // Named function arguments (=> and :=)
    let named = db
        .query(
            "SELECT parse_ident('foo.boo[]', strict => false), \
             parse_ident(strict := true, qualified_identifier => 'public.users'), \
             regexp_instr('hello world', 'world', subexpr => 0)",
            &[],
        )
        .unwrap();
    assert_eq!(
        named[0].values[0],
        Value::Array(vec![Value::String("foo".into()), Value::String("boo".into())])
    );
    assert_eq!(
        named[0].values[1],
        Value::Array(vec![Value::String("public".into()), Value::String("users".into())])
    );
    assert_eq!(named[0].values[2], Value::Int4(7));

    // UDF named arguments
    db.execute("CREATE FUNCTION w1_sub(a INT, b INT) RETURNS INT LANGUAGE sql AS 'SELECT $1 - $2'")
        .unwrap();
    let udf_named = db.query("SELECT w1_sub(b => 3, a => 10)", &[]).unwrap();
    assert_eq!(udf_named[0].values[0], Value::Int4(7));

    // JSON scalar functions accept TEXT literals directly (and reject invalid JSON cleanly)
    let jrows = db
        .query(
            "SELECT json_extract_path('{\"f2\":{\"f3\":1},\"f4\":{\"f5\":99,\"f6\":\"stringy\"}}', 'f4', 'f6'), \
             jsonb_extract_path_text('{\"a\":{\"b\":\"hi\"}}', 'a', 'b'), \
             jsonb_typeof('123'), jsonb_array_length('[1,2,3]'), jsonb_strip_nulls('{\"a\":1,\"b\":null}')",
            &[],
        )
        .unwrap();
    assert_eq!(jrows[0].values[0], Value::Json("\"stringy\"".to_string()));
    assert_eq!(jrows[0].values[1], Value::String("hi".to_string()));
    assert_eq!(jrows[0].values[2], Value::String("number".to_string()));
    assert_eq!(jrows[0].values[3], Value::Int4(3));
    assert_eq!(jrows[0].values[4], Value::Json("{\"a\":1}".to_string()));

    let bad_json = db.query("SELECT json_extract_path('{bad', 'a')", &[]).unwrap_err();
    assert_eq!(bad_json.raised_sqlstate(), Some("22P02"));

    // Numeric ROUND / TRUNC scale & MidpointAwayFromZero
    let nrows = db
        .query(
            "SELECT ROUND(1.200::numeric, 2)::text, ROUND(2.5::numeric, 0)::text, \
             ROUND(-2.5::numeric, 0)::text, ROUND(1234::numeric, -2)::text, \
             TRUNC(1.999::numeric, 2)::text, TRUNC(1.2::numeric, 3)::text",
            &[],
        )
        .unwrap();
    assert_eq!(
        nrows[0].values.as_slice(),
        &[
            Value::String("1.20".to_string()),
            Value::String("3".to_string()),
            Value::String("-3".to_string()),
            Value::String("1200".to_string()),
            Value::String("1.99".to_string()),
            Value::String("1.200".to_string()),
        ]
    );

    // pg_input_is_valid + pg_input_error_info SRF
    let vrows = db
        .query(
            "SELECT pg_input_is_valid('42', 'int4'), pg_input_is_valid('abc', 'int4'), \
             pg_input_is_valid('99999', 'int2'), pg_input_is_valid(NULL, 'int4'), \
             pg_input_is_valid(type_name => 'uuid', str => '550e8400-e29b-41d4-a716-446655440000')",
            &[],
        )
        .unwrap();
    assert_eq!(
        vrows[0].values.as_slice(),
        &[
            Value::Boolean(true),
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Null,
            Value::Boolean(true),
        ]
    );

    let erows = db
        .query("SELECT sql_error_code FROM pg_input_error_info('nope', 'int4')", &[])
        .unwrap();
    assert_eq!(erows[0].values[0], Value::String("22P02".to_string()));

    let oob_rows = db
        .query("SELECT sql_error_code FROM pg_input_error_info('99999', 'int2')", &[])
        .unwrap();
    assert_eq!(oob_rows[0].values[0], Value::String("22003".to_string()));

    let bad_ty = db
        .query("SELECT pg_input_is_valid('1', 'nonexistent_type')", &[])
        .unwrap_err();
    assert_eq!(bad_ty.raised_sqlstate(), Some("42704"));
}

#[test]
fn test_pg18_wave1_copy_file_sandbox_and_transactionality() {
    let dir = tempfile::tempdir().unwrap();
    let allowed_dir = dir.path().join("allowed");
    let forbidden_dir = dir.path().join("forbidden");
    std::fs::create_dir_all(&allowed_dir).unwrap();
    std::fs::create_dir_all(&forbidden_dir).unwrap();

    let allowed_csv = allowed_dir.join("in.csv");
    std::fs::write(&allowed_csv, "id,name\n1,Alice\n2,\"Bob, Jr.\"\n3,\n").unwrap();
    let allowed_out = allowed_dir.join("out.csv");
    let forbidden_csv = forbidden_dir.join("secret.csv");
    std::fs::write(&forbidden_csv, "1,x\n").unwrap();

    // 1. Default config refuses COPY FROM '/path' with 42501
    let db_default = EmbeddedDatabase::new_in_memory().unwrap();
    db_default.execute("CREATE TABLE t (id INT, name TEXT)").unwrap();
    let e_def = db_default
        .execute(&format!("COPY t FROM '{}' CSV HEADER", allowed_csv.display()))
        .unwrap_err();
    assert_eq!(e_def.raised_sqlstate(), Some("42501"));

    // 2. Configured sandbox allows inside allowed_dir and rejects outside allowed_dir
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().join("db"));
    cfg.security.copy_server_allowed_dirs = vec![allowed_dir.clone()];
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    db.execute("CREATE TABLE w1_copy (id INT, name TEXT)").unwrap();

    let e_out_sandbox = db
        .execute(&format!("COPY w1_copy FROM '{}'", forbidden_csv.display()))
        .unwrap_err();
    assert_eq!(e_out_sandbox.raised_sqlstate(), Some("42501"));

    let e_prog = db.execute("COPY w1_copy FROM PROGRAM 'id'").unwrap_err();
    assert_eq!(e_prog.raised_sqlstate(), Some("42501"));

    // Transactional rollback of COPY FROM
    db.execute("BEGIN").unwrap();
    let count = db
        .execute(&format!("COPY w1_copy FROM '{}' CSV HEADER", allowed_csv.display()))
        .unwrap();
    assert_eq!(count, 3);
    db.execute("ROLLBACK").unwrap();
    let after_rb = db.query("SELECT count(*) FROM w1_copy", &[]).unwrap();
    assert_eq!(after_rb[0].values[0], Value::Int8(0));

    // Commit COPY FROM + COPY (query) TO
    let committed = db
        .execute(&format!("COPY w1_copy FROM '{}' CSV HEADER", allowed_csv.display()))
        .unwrap();
    assert_eq!(committed, 3);
    let rows = db.query("SELECT id, name FROM w1_copy ORDER BY id", &[]).unwrap();
    assert_eq!(
        rows[0].values.as_slice(),
        &[Value::Int4(1), Value::String("Alice".into())]
    );
    assert_eq!(
        rows[1].values.as_slice(),
        &[Value::Int4(2), Value::String("Bob, Jr.".into())]
    );
    assert_eq!(rows[2].values.as_slice(), &[Value::Int4(3), Value::Null]);

    db.execute(&format!(
        "COPY (SELECT id, name FROM w1_copy WHERE id <= 2 ORDER BY id) TO '{}' WITH (FORMAT csv, HEADER true)",
        allowed_out.display()
    ))
    .unwrap();
    let exported = std::fs::read_to_string(&allowed_out).unwrap();
    assert_eq!(exported, "id,name\n1,Alice\n2,\"Bob, Jr.\"\n");
}
