//! After the review of the MySQL session work: `foreign_key_checks = 0` holds
//! for UPDATE (text and prepared) and for DROP TABLE, other sessions stay
//! checked, and a refused DROP has MySQL's own error number.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use mysql_wire_client::*;

const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const MYSQL_TYPE_LONGLONG: u8 = 0x08;

type Conn = Client<tokio::io::DuplexStream>;

async fn fk_tables(c: &mut Conn) {
    c.ok("CREATE TABLE fx_parent (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_child (id INT PRIMARY KEY, parent_id INT, \
          FOREIGN KEY (parent_id) REFERENCES fx_parent (id))")
        .await;
    c.ok("INSERT INTO fx_parent VALUES (1), (2)").await;
    c.ok("INSERT INTO fx_child VALUES (10, 1)").await;
}

/// Prepare `sql`, run it once with `params` bound as BIGINT; the first answer packet.
async fn prepare_and_execute(c: &mut Conn, sql: &str, params: &[i64]) -> Vec<u8> {
    let mut prepare = vec![COM_STMT_PREPARE];
    prepare.extend_from_slice(sql.as_bytes());
    c.write_packet(0, &prepare).await;
    let prepared = c.read_packet().await;
    assert_eq!(prepared[0], 0x00, "COM_STMT_PREPARE of `{sql}`: {prepared:?}");
    let statement_id = [prepared[1], prepared[2], prepared[3], prepared[4]];
    let num_columns = u16::from_le_bytes([prepared[5], prepared[6]]);
    let num_params = u16::from_le_bytes([prepared[7], prepared[8]]);
    assert_eq!(usize::from(num_params), params.len(), "parameters of `{sql}`");
    if num_params > 0 {
        for _ in 0..num_params {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }
    if num_columns > 0 {
        for _ in 0..num_columns {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }
    let mut execute = vec![COM_STMT_EXECUTE];
    execute.extend_from_slice(&statement_id);
    execute.push(0);
    execute.extend_from_slice(&1u32.to_le_bytes());
    if !params.is_empty() {
        execute.extend_from_slice(&vec![0u8; params.len().div_ceil(8)]);
        execute.push(1);
        for _ in params {
            execute.push(MYSQL_TYPE_LONGLONG);
            execute.push(0);
        }
        for value in params {
            execute.extend_from_slice(&value.to_le_bytes());
        }
    }
    c.write_packet(0, &execute).await;
    c.read_packet().await
}

// ---------------------------------------------------------------------------
// foreign_key_checks = 0: UPDATE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn fk_off_update_of_a_child_is_accepted_and_only_for_this_session() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;

    let (code, _) = c.err("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    assert_eq!(code, 1452, "checked by default");

    c.ok("SET foreign_key_checks = 0").await;
    c.ok("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "999");
    // Another session is held to the checks meanwhile.
    let (code, _) = other.err("UPDATE fx_child SET parent_id = 998 WHERE id = 10").await;
    assert_eq!(code, 1452, "the setting is this session's");

    // Turned back on, the session is checked again.
    c.ok("SET foreign_key_checks = 1").await;
    let (code, _) = c.err("UPDATE fx_child SET parent_id = 997 WHERE id = 10").await;
    assert_eq!(code, 1452, "checks back on");
}

#[tokio::test]
async fn fk_off_update_of_a_parent_key_neither_refuses_nor_cascades() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let _ = c.err("UPDATE fx_parent SET id = 50 WHERE id = 1").await;
    c.ok("SET foreign_key_checks = 0").await;
    c.ok("UPDATE fx_parent SET id = 50 WHERE id = 1").await;
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "1");
}

#[tokio::test]
async fn fk_off_update_holds_for_a_prepared_update_with_parameters() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let refused = prepare_and_execute(&mut c, "UPDATE fx_child SET parent_id = ? WHERE id = ?", &[999, 10]).await;
    assert_eq!(refused[0], 0xFF, "checked by default: {refused:?}");
    c.ok("SET foreign_key_checks = 0").await;
    let accepted = prepare_and_execute(&mut c, "UPDATE fx_child SET parent_id = ? WHERE id = ?", &[999, 10]).await;
    assert_eq!(
        accepted[0],
        0x00,
        "prepared UPDATE with the checks off: {:?}",
        String::from_utf8_lossy(&accepted)
    );
    assert_eq!(c.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await, "999");
}

#[tokio::test]
async fn fk_off_update_inside_a_transaction_commits() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    c.ok("SET foreign_key_checks = 0").await;
    c.ok("SET autocommit = 0").await;
    c.ok("UPDATE fx_child SET parent_id = 999 WHERE id = 10").await;
    c.ok("COMMIT").await;
    let mut other = trust_session(&db, CAPS).await;
    assert_eq!(
        other.scalar("SELECT parent_id FROM fx_child WHERE id = 10").await,
        "999"
    );
}

// ---------------------------------------------------------------------------
// foreign_key_checks = 0: DROP TABLE
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_refused_drop_of_a_referenced_parent_is_error_3730() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    let (code, message) = c.err("DROP TABLE fx_parent").await;
    assert_eq!(
        code, 3730,
        "ER_FK_CANNOT_DROP_PARENT, not the row-level 1452: {message}"
    );
    assert_eq!(
        c.scalar("SELECT COUNT(*) FROM fx_parent").await,
        "2",
        "nothing was dropped"
    );
}

#[tokio::test]
async fn fk_off_drop_of_a_referenced_parent_works_for_this_session_only() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let mut other = trust_session(&db, CAPS).await;
    fk_tables(&mut c).await;
    c.ok("CREATE TABLE fx_other (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_other_child (id INT PRIMARY KEY, o INT, FOREIGN KEY (o) REFERENCES fx_other (id))")
        .await;

    c.ok("SET foreign_key_checks = 0").await;
    c.ok("DROP TABLE IF EXISTS fx_parent").await;
    let (code, _) = c.err("SELECT * FROM fx_parent").await;
    assert_eq!(code, 1146, "the parent is gone");
    // The child and its rows stay.
    assert_eq!(c.scalar("SELECT COUNT(*) FROM fx_child").await, "1");

    // Another session is still refused for a referenced table.
    let (code, _) = other.err("DROP TABLE fx_other").await;
    assert_eq!(code, 3730);

    // What a dump restore does next: the tables come back and rows load.
    c.ok("DROP TABLE IF EXISTS fx_child").await;
    c.ok("CREATE TABLE fx_parent (id INT PRIMARY KEY)").await;
    c.ok("CREATE TABLE fx_child (id INT PRIMARY KEY, parent_id INT, \
          FOREIGN KEY (parent_id) REFERENCES fx_parent (id))")
        .await;
    c.ok("INSERT INTO fx_child VALUES (1, 5)").await;
    c.ok("INSERT INTO fx_parent VALUES (5)").await;
    c.ok("SET foreign_key_checks = 1").await;
    let (code, _) = c.err("INSERT INTO fx_child VALUES (2, 6)").await;
    assert_eq!(code, 1452, "the recreated child is checked again");
}

enum PreparedOutcome {
    Err { code: u16, state: String },
    Rows(Vec<Vec<Option<i64>>>),
}

async fn send_prepare_and_execute_int(
    c: &mut Conn,
    sql: &str,
    params: &[i32],
) -> std::result::Result<Vec<u8>, PreparedOutcome> {
    const MYSQL_TYPE_LONG: u8 = 0x03;
    let mut prepare = vec![COM_STMT_PREPARE];
    prepare.extend_from_slice(sql.as_bytes());
    c.write_packet(0, &prepare).await;
    let prepared = c.read_packet().await;
    if prepared[0] == 0xFF {
        let Answer::Err { code, state, .. } = decode_err(&prepared) else {
            unreachable!()
        };
        return Err(PreparedOutcome::Err { code, state });
    }
    assert_eq!(prepared[0], 0x00, "COM_STMT_PREPARE of `{sql}`: {prepared:?}");
    let statement_id = [prepared[1], prepared[2], prepared[3], prepared[4]];
    let num_columns = u16::from_le_bytes([prepared[5], prepared[6]]);
    let num_params = u16::from_le_bytes([prepared[7], prepared[8]]);
    assert_eq!(usize::from(num_params), params.len(), "parameters of `{sql}`");
    if num_params > 0 {
        for _ in 0..num_params {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }
    if num_columns > 0 {
        for _ in 0..num_columns {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }

    let mut execute = vec![COM_STMT_EXECUTE];
    execute.extend_from_slice(&statement_id);
    execute.push(0);
    execute.extend_from_slice(&1u32.to_le_bytes());
    if !params.is_empty() {
        execute.extend_from_slice(&vec![0u8; params.len().div_ceil(8)]);
        execute.push(1);
        for _ in params {
            execute.push(MYSQL_TYPE_LONG);
            execute.push(0);
        }
        for value in params {
            execute.extend_from_slice(&value.to_le_bytes());
        }
    }
    c.write_packet(0, &execute).await;

    let first = c.read_packet().await;
    if first[0] == 0xFF {
        let Answer::Err { code, state, .. } = decode_err(&first) else {
            unreachable!()
        };
        return Err(PreparedOutcome::Err { code, state });
    }
    Ok(first)
}

async fn read_binary_int_rows(c: &mut Conn, first: &[u8]) -> PreparedOutcome {
    let mut pos = 0usize;
    let ncols = usize::try_from(read_lenenc_u64(first, &mut pos))
        .expect("column count fits in usize");
    let mut col_types = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let def = c.read_packet().await;
        let mut dp = 0usize;
        for _ in 0..6 {
            let _ = read_lenenc_str(&def, &mut dp);
        }
        let _fixed_len = read_lenenc_u64(&def, &mut dp);
        dp += 2 + 4;
        col_types.push(def[dp]);
    }
    let eof = c.read_packet().await;
    assert_eq!(eof[0], 0xFE, "expected EOF after column definitions");

    let mut rows = Vec::new();
    loop {
        let pkt = c.read_packet().await;
        if pkt[0] == 0xFF {
            let Answer::Err { code, state, .. } = decode_err(&pkt) else {
                unreachable!()
            };
            return PreparedOutcome::Err { code, state };
        }
        if pkt[0] == 0xFE && pkt.len() < 9 {
            break;
        }
        assert_eq!(pkt[0], 0x00, "binary row must start with 0x00");
        let bitmap_len = (ncols + 7 + 2) / 8;
        let bitmap = &pkt[1..=bitmap_len];
        let mut vp = 1 + bitmap_len;
        let mut row = Vec::with_capacity(ncols);
        for (i, &ty) in col_types.iter().enumerate() {
            let bit = i + 2;
            if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
                row.push(None);
                continue;
            }
            let val = match ty {
                0x03 => {
                    let v = i32::from_le_bytes([pkt[vp], pkt[vp + 1], pkt[vp + 2], pkt[vp + 3]]);
                    vp += 4;
                    i64::from(v)
                }
                0x08 => {
                    let mut b = [0u8; 8];
                    b.copy_from_slice(&pkt[vp..vp + 8]);
                    vp += 8;
                    i64::from_le_bytes(b)
                }
                other => panic!("unexpected MySQL binary column type 0x{other:02x}"),
            };
            row.push(Some(val));
        }
        rows.push(row);
    }
    PreparedOutcome::Rows(rows)
}

async fn prepare_and_execute_int_rows(c: &mut Conn, sql: &str, params: &[i32]) -> PreparedOutcome {
    match send_prepare_and_execute_int(c, sql, params).await {
        Ok(first) => read_binary_int_rows(c, &first).await,
        Err(err) => err,
    }
}

#[tokio::test]
async fn mysql_prepared_deep_set_ops_and_54001_recovery() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;

    // 1. 3000-way EXCEPT (literal)
    let sql_3000_except = (0..3000_i32)
        .map(|i| format!("SELECT {i} AS v"))
        .collect::<Vec<_>>()
        .join(" EXCEPT ");
    let PreparedOutcome::Rows(rows) = prepare_and_execute_int_rows(&mut c, &sql_3000_except, &[]).await else {
        panic!("3000-way EXCEPT must succeed");
    };
    assert_eq!(rows, vec![vec![Some(0)]]);

    // 2. 3000-way EXCEPT with ? parameter
    let mut parts = Vec::with_capacity(3000);
    parts.push("SELECT ? AS v".to_string());
    for i in 1..3000_i32 {
        parts.push(format!("SELECT {i} AS v"));
    }
    let sql_3000_param = parts.join(" EXCEPT ");
    let PreparedOutcome::Rows(rows0) = prepare_and_execute_int_rows(&mut c, &sql_3000_param, &[0]).await else {
        panic!("3000-way parameterized EXCEPT (0) must succeed");
    };
    assert_eq!(rows0, vec![vec![Some(0)]]);
    let PreparedOutcome::Rows(rows1) = prepare_and_execute_int_rows(&mut c, &sql_3000_param, &[1]).await else {
        panic!("3000-way parameterized EXCEPT (1) must succeed");
    };
    assert_eq!(rows1, [] as [Vec<Option<i64>>; 0]);

    // 3. 4098-way UNION ALL
    let sql_4098_union = (0..4098_i32)
        .map(|i| format!("SELECT {i} AS v"))
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let PreparedOutcome::Rows(urows) = prepare_and_execute_int_rows(&mut c, &sql_4098_union, &[]).await else {
        panic!("4098-way UNION ALL must succeed");
    };
    assert_eq!(urows.len(), 4098);
    assert_eq!(urows[0], vec![Some(0)]);
    assert_eq!(urows[4097], vec![Some(4097)]);

    // 4. 4098-way EXCEPT maps SQLSTATE 54001 explicitly (non-1105) & keeps session alive
    let sql_4098_except = (0..4098_i32)
        .map(|i| format!("SELECT {i} AS v"))
        .collect::<Vec<_>>()
        .join(" EXCEPT ");
    let PreparedOutcome::Err { code, state } = prepare_and_execute_int_rows(&mut c, &sql_4098_except, &[]).await
    else {
        panic!("4098-way EXCEPT must error cleanly");
    };
    assert_eq!(code, 1436, "54001 must not degrade to generic 1105");
    assert_eq!(state, "HY000");

    assert_eq!(c.scalar("SELECT 1").await, "1");
}

async fn prepare_and_execute_typed(
    c: &mut Conn,
    sql: &str,
    type_code: u8,
    value_bytes: &[u8],
) -> PreparedOutcome {
    let mut prepare = vec![COM_STMT_PREPARE];
    prepare.extend_from_slice(sql.as_bytes());
    c.write_packet(0, &prepare).await;
    let prepared = c.read_packet().await;
    if prepared[0] == 0xFF {
        let Answer::Err { code, state, .. } = decode_err(&prepared) else {
            unreachable!()
        };
        return PreparedOutcome::Err { code, state };
    }
    assert_eq!(prepared[0], 0x00, "COM_STMT_PREPARE of `{sql}`: {prepared:?}");
    let statement_id = [prepared[1], prepared[2], prepared[3], prepared[4]];
    let num_columns = u16::from_le_bytes([prepared[5], prepared[6]]);
    let num_params = u16::from_le_bytes([prepared[7], prepared[8]]);
    assert_eq!(num_params, 1);
    for _ in 0..num_params {
        let _ = c.read_packet().await;
    }
    assert_eq!(c.read_packet().await[0], 0xFE);
    if num_columns > 0 {
        for _ in 0..num_columns {
            let _ = c.read_packet().await;
        }
        assert_eq!(c.read_packet().await[0], 0xFE);
    }

    let mut execute = vec![COM_STMT_EXECUTE];
    execute.extend_from_slice(&statement_id);
    execute.push(0);
    execute.extend_from_slice(&1u32.to_le_bytes());
    execute.push(0); // null bitmap
    execute.push(1); // new_params_bound
    execute.push(type_code);
    execute.push(0);
    execute.extend_from_slice(value_bytes);
    c.write_packet(0, &execute).await;

    let first = c.read_packet().await;
    if first[0] == 0xFF {
        let Answer::Err { code, state, .. } = decode_err(&first) else {
            unreachable!()
        };
        return PreparedOutcome::Err { code, state };
    }
    read_binary_int_rows(c, &first).await
}

#[tokio::test]
async fn mysql_prepared_numeric_width_set_ops_parity() {
    const MYSQL_TYPE_SHORT: u8 = 0x02;
    const MYSQL_TYPE_DOUBLE: u8 = 0x05;

    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;

    // 1. MYSQL_TYPE_LONGLONG (0x08) EXCEPT / UNION / INTERSECT vs Int4 literal 1
    let PreparedOutcome::Rows(exc1) = prepare_and_execute_typed(
        &mut c,
        "SELECT ? AS v EXCEPT SELECT 1 AS v",
        MYSQL_TYPE_LONGLONG,
        &1_i64.to_le_bytes(),
    )
    .await
    else {
        panic!("LONGLONG EXCEPT (1) must succeed");
    };
    assert_eq!(exc1, [] as [Vec<Option<i64>>; 0]);

    let PreparedOutcome::Rows(exc0) = prepare_and_execute_typed(
        &mut c,
        "SELECT ? AS v EXCEPT SELECT 1 AS v",
        MYSQL_TYPE_LONGLONG,
        &0_i64.to_le_bytes(),
    )
    .await
    else {
        panic!("LONGLONG EXCEPT (0) must succeed");
    };
    assert_eq!(exc0, vec![vec![Some(0)]]);

    let PreparedOutcome::Rows(uni1) = prepare_and_execute_typed(
        &mut c,
        "SELECT ? AS v UNION SELECT 1 AS v",
        MYSQL_TYPE_LONGLONG,
        &1_i64.to_le_bytes(),
    )
    .await
    else {
        panic!("LONGLONG UNION (1) must succeed");
    };
    assert_eq!(uni1, vec![vec![Some(1)]]);

    let PreparedOutcome::Rows(int1) = prepare_and_execute_typed(
        &mut c,
        "SELECT ? AS v INTERSECT SELECT 1 AS v",
        MYSQL_TYPE_LONGLONG,
        &1_i64.to_le_bytes(),
    )
    .await
    else {
        panic!("LONGLONG INTERSECT (1) must succeed");
    };
    assert_eq!(int1, vec![vec![Some(1)]]);

    // 2. 3000-way EXCEPT with MYSQL_TYPE_LONGLONG (0x08)
    let mut parts = Vec::with_capacity(3000);
    parts.push("SELECT ? AS v".to_string());
    for i in 1..3000_i32 {
        parts.push(format!("SELECT {i} AS v"));
    }
    let sql_3000_param = parts.join(" EXCEPT ");
    let PreparedOutcome::Rows(deep1) =
        prepare_and_execute_typed(&mut c, &sql_3000_param, MYSQL_TYPE_LONGLONG, &1_i64.to_le_bytes()).await
    else {
        panic!("3000-way LONGLONG EXCEPT (1) must succeed");
    };
    assert_eq!(deep1, [] as [Vec<Option<i64>>; 0]);

    let PreparedOutcome::Rows(deep0) =
        prepare_and_execute_typed(&mut c, &sql_3000_param, MYSQL_TYPE_LONGLONG, &0_i64.to_le_bytes()).await
    else {
        panic!("3000-way LONGLONG EXCEPT (0) must succeed");
    };
    assert_eq!(deep0, vec![vec![Some(0)]]);

    // 3. MYSQL_TYPE_SHORT (0x02) & MYSQL_TYPE_DOUBLE (0x05)
    let PreparedOutcome::Rows(short1) =
        prepare_and_execute_typed(&mut c, "SELECT ? AS v EXCEPT SELECT 1 AS v", MYSQL_TYPE_SHORT, &1_i16.to_le_bytes())
            .await
    else {
        panic!("SHORT EXCEPT (1) must succeed");
    };
    assert_eq!(short1, [] as [Vec<Option<i64>>; 0]);

    let PreparedOutcome::Rows(dbl1) = prepare_and_execute_typed(
        &mut c,
        "SELECT ? AS v EXCEPT SELECT 1 AS v",
        MYSQL_TYPE_DOUBLE,
        &1.0_f64.to_le_bytes(),
    )
    .await
    else {
        panic!("DOUBLE EXCEPT (1.0) must succeed");
    };
    assert_eq!(dbl1, [] as [Vec<Option<i64>>; 0]);
}
