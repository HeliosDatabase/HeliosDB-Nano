//! Wave P4 (Gap L): PostgreSQL 18 hash partition compatibility (`partition_hash_mode = 'postgres'`),
//! pinned bit-for-bit against live PostgreSQL 18.4 `hash*extended` and `satisfies_hash_partition()`
//! vectors, while keeping legacy `helios_v1` (XXH64 seed 0) untouched on existing tables.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::sql::partition::{
    partition_hash, partition_hash_with_mode, pg_hash_bytes_extended, pg_hash_int64_extended,
    pg_hash_numeric_extended, pg_hash_uint32_extended, KeyDatum, PartitionHashMode, PG_HASH_PARTITION_SEED,
};
use heliosdb_nano::{DataType, EmbeddedDatabase, Value};
use std::str::FromStr;

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn sat_rem(db: &EmbeddedDatabase, table: &str, modulus: i64, args_sql: &str) -> i64 {
    for r in 0..modulus {
        let rows = db
            .query(
                &format!("SELECT satisfies_hash_partition('{table}', {modulus}, {r}, {args_sql})"),
                &[],
            )
            .unwrap();
        if rows[0].values[0] == Value::Boolean(true) {
            return r;
        }
    }
    panic!("no matching remainder for {table} mod {modulus} ({args_sql})");
}

#[test]
fn pg18_extended_hash_primitives_match_live_pg18_4_vectors() {
    // int4
    for (v, exp) in [
        (0u32, -4_403_592_609_991_167_795i64),
        (1, 5_968_994_663_651_403_477),
        (42, 7_363_975_540_656_877_951),
        (u32::MAX, -5_017_072_347_659_237_694),
        (i32::MAX as u32, -6_050_265_599_104_649_060),
        (i32::MIN.cast_unsigned(), 4_938_542_303_000_433_043),
    ] {
        assert_eq!(
            pg_hash_uint32_extended(v, PG_HASH_PARTITION_SEED).cast_signed(),
            exp,
            "int4 {v}"
        );
    }
    // int8
    for (v, exp) in [
        (0i64, -4_403_592_609_991_167_795i64),
        (42, 7_363_975_540_656_877_951),
        (1_000_000_000_000, -3_183_190_251_791_293_774),
        (-1, -5_017_072_347_659_237_694),
    ] {
        assert_eq!(
            pg_hash_int64_extended(v, PG_HASH_PARTITION_SEED).cast_signed(),
            exp,
            "int8 {v}"
        );
    }
    // text / bytea (including len 0, 9, 10, 11, 12, 24)
    for (bytes, exp) in [
        (b"".as_slice(), -5_700_645_584_453_517_373i64),
        (b"hello".as_slice(), -2_635_279_551_741_001_039),
        (b"HeliosDB-Nano".as_slice(), -401_945_931_855_349_425),
        (&[1u8, 2, 3, 4][..], 3_615_124_004_552_634_958),
    ] {
        assert_eq!(
            pg_hash_bytes_extended(bytes, PG_HASH_PARTITION_SEED).cast_signed(),
            exp
        );
    }
    // numeric
    for (s, exp) in [
        ("0", 8_816_678_312_871_386_364i64),
        ("42", -7_332_158_384_892_760_140),
        ("123.45", 2_906_717_616_349_633_485),
        ("-0.005", 1_595_039_525_895_296_799),
        ("1234567890.12345", -1_991_244_485_197_144_289),
    ] {
        let d = rust_decimal::Decimal::from_str(s).unwrap();
        assert_eq!(
            pg_hash_numeric_extended(&d, PG_HASH_PARTITION_SEED).cast_signed(),
            exp,
            "numeric {s}"
        );
    }
    // bytea lengths 0..24 tail checks from live PG 18.4
    let mk = |n: usize| -> Vec<u8> {
        (0..n)
            .map(|j| u8::try_from((j * 7 + 3) & 0xFF).unwrap())
            .collect()
    };
    for (n, exp) in [
        (0, -5_700_645_584_453_517_373i64),
        (1, 6_507_924_860_658_878_591),
        (8, -106_746_783_744_858_372),
        (9, 576_302_803_640_477_438),
        (10, 1_987_977_844_810_809_812),
        (11, 1_831_850_226_374_328_573),
        (12, 7_305_522_038_270_120_080),
        (13, 4_672_797_499_224_790_303),
        (24, -5_611_274_606_773_588_148),
    ] {
        assert_eq!(
            pg_hash_bytes_extended(&mk(n), PG_HASH_PARTITION_SEED).cast_signed(),
            exp,
            "bytea len={n}"
        );
    }
}

#[test]
fn satisfies_hash_partition_matches_live_pg18_4_and_preserves_helios_v1() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    // Default mode is helios_v1: persisted on creation.
    db.execute("CREATE TABLE hv (k INT NOT NULL) PARTITION BY HASH (k)")
        .unwrap();
    db.execute("CREATE TABLE hv_0 PARTITION OF hv FOR VALUES WITH (MODULUS 4, REMAINDER 0)")
        .unwrap();
    db.execute("CREATE TABLE hv_1 PARTITION OF hv FOR VALUES WITH (MODULUS 4, REMAINDER 1)")
        .unwrap();
    db.execute("CREATE TABLE hv_2 PARTITION OF hv FOR VALUES WITH (MODULUS 4, REMAINDER 2)")
        .unwrap();
    db.execute("CREATE TABLE hv_3 PARTITION OF hv FOR VALUES WITH (MODULUS 4, REMAINDER 3)")
        .unwrap();
    let expected_v1 = (partition_hash(&[KeyDatum::Int(42)]) % 4).cast_signed();
    assert_eq!(sat_rem(&db, "hv", 4, "42"), expected_v1);

    // Switch session GUC to 'postgres' for newly created tables.
    db.execute("SET partition_hash_mode = 'postgres'").unwrap();
    db.execute("CREATE TABLE hp_i4 (k INT) PARTITION BY HASH (k)").unwrap();
    db.execute("CREATE TABLE hp_i8 (k BIGINT) PARTITION BY HASH (k)").unwrap();
    db.execute("CREATE TABLE hp_txt (k TEXT) PARTITION BY HASH (k)").unwrap();
    db.execute("CREATE TABLE hp_comp (a INT, b TEXT) PARTITION BY HASH (a, b)").unwrap();
    db.execute("CREATE TABLE hp_ii (a INT, b INT) PARTITION BY HASH (a, b)").unwrap();
    db.execute("CREATE TABLE hp_num (k NUMERIC) PARTITION BY HASH (k)").unwrap();
    db.execute("CREATE TABLE hp_d (k DATE) PARTITION BY HASH (k)").unwrap();
    db.execute("CREATE TABLE hp_u (k UUID) PARTITION BY HASH (k)").unwrap();

    // Existing hv keeps HeliosV1 even after switching the GUC to postgres!
    assert_eq!(sat_rem(&db, "hv", 4, "42"), expected_v1);

    // Live PG 18.4 satisfies_hash_partition vectors (mod 16 and mod 100):
    assert_eq!(sat_rem(&db, "hp_i4", 16, "42"), 2);
    assert_eq!(sat_rem(&db, "hp_i4", 16, "NULL"), 0);
    assert_eq!(sat_rem(&db, "hp_i8", 16, "42"), 2);
    assert_eq!(sat_rem(&db, "hp_txt", 16, "'hello'"), 4);
    assert_eq!(sat_rem(&db, "hp_comp", 16, "42, 'hello'"), 10);
    assert_eq!(sat_rem(&db, "hp_comp", 16, "NULL, 'hello'"), 4);
    assert_eq!(sat_rem(&db, "hp_comp", 16, "42, NULL"), 2);
    assert_eq!(sat_rem(&db, "hp_comp", 16, "NULL, NULL"), 0);
    assert_eq!(sat_rem(&db, "hp_num", 16, "123.45"), 0);
    assert_eq!(sat_rem(&db, "hp_d", 16, "DATE '2026-01-15'"), 1);
    assert_eq!(
        sat_rem(&db, "hp_u", 16, "'550e8400-e29b-41d4-a716-446655440000'"),
        9
    );

    // mod 100 composite vectors from live PG 18.4:
    assert_eq!(sat_rem(&db, "hp_comp", 100, "42, 'hello'"), 58);
    assert_eq!(sat_rem(&db, "hp_comp", 100, "1, 'a'"), 17);
    assert_eq!(sat_rem(&db, "hp_comp", 100, "2, 'b'"), 94);
    assert_eq!(sat_rem(&db, "hp_comp", 100, "0, ''"), 45);
    assert_eq!(sat_rem(&db, "hp_comp", 100, "999, 'HeliosDB-Nano'"), 90);
    assert_eq!(sat_rem(&db, "hp_ii", 100, "0, 0"), 75);
    assert_eq!(sat_rem(&db, "hp_ii", 100, "1, 2"), 77);
    assert_eq!(sat_rem(&db, "hp_ii", 100, "42, 7"), 65);
    assert_eq!(sat_rem(&db, "hp_i4", 100, "0"), 68);
    assert_eq!(sat_rem(&db, "hp_i4", 100, "1"), 40);
    assert_eq!(sat_rem(&db, "hp_i4", 100, "42"), 14);
    assert_eq!(sat_rem(&db, "hp_i4", 100, "-1"), 69);

    // Routing into actual PG-mode child partitions matches satisfies_hash_partition!
    for r in 0..4 {
        db.execute(&format!(
            "CREATE TABLE hp_i4_{r} PARTITION OF hp_i4 FOR VALUES WITH (MODULUS 4, REMAINDER {r})"
        ))
        .unwrap();
    }
    db.execute("INSERT INTO hp_i4 VALUES (42)").unwrap();
    let expected_child = partition_hash_with_mode(&[KeyDatum::Int(42)], &[DataType::Int4], PartitionHashMode::Postgres) % 4;
    assert_eq!(expected_child, 2);
    let rows = db.query("SELECT k FROM hp_i4_2", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(int(&rows[0].values[0]), 42);
}

#[test]
fn attach_checks_rows_with_the_hash_functions_of_the_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "SET partition_hash_mode = 'postgres'",
        "CREATE TABLE h (k INT, v TEXT) PARTITION BY HASH (k)",
        "CREATE TABLE h_0 PARTITION OF h FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
        "CREATE TABLE h_1 PARTITION OF h FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
        "INSERT INTO h SELECT i, 'x' FROM generate_series(1, 50) AS i",
        // The mode of the session no longer matters: the table keeps its own.
        "RESET partition_hash_mode",
        "ALTER TABLE h DETACH PARTITION h_1",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let attach = |table: &str| {
        db.execute(&format!(
            "ALTER TABLE h ATTACH PARTITION {table} FOR VALUES WITH (MODULUS 2, REMAINDER 1)"
        ))
    };
    db.execute("CREATE TABLE stranger (k INT, v TEXT)").unwrap();
    db.execute("INSERT INTO stranger SELECT * FROM h_1").unwrap();
    db.execute("INSERT INTO stranger SELECT * FROM h_0 LIMIT 1").unwrap();
    let e = attach("stranger").unwrap_err().to_string();
    assert!(e.contains("partition constraint"), "{e}");
    attach("h_1").unwrap();
    let count = db.query("SELECT count(*) FROM h", &[]).unwrap();
    assert_eq!(count[0].values[0], Value::Int8(50));
}
