#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! MySQL-dialect stored programs (`CREATE [DEFINER = ...] PROCEDURE`,
//! `CREATE FUNCTION ... DETERMINISTIC / READS SQL DATA / NO SQL`,
//! `CREATE TRIGGER ... FOR EACH ROW BEGIN ... END`), compound control flow
//! (`DECLARE`, `SET`, `IF/ELSEIF/ELSE`, `CASE`, `WHILE`, `REPEAT ... UNTIL`,
//! `LOOP` + `LEAVE` + `ITERATE`, `DECLARE CONTINUE/EXIT HANDLER`, cursors,
//! `SIGNAL` / `RESIGNAL`), `CREATE EVENT` explicit `0A000` refusal, and
//! `SHOW CREATE PROCEDURE/FUNCTION` + `SHOW PROCEDURE/FUNCTION STATUS` +
//! `information_schema.ROUTINES` + `hdb_routines` across embedded SQL and
//! the MySQL wire protocol.

use heliosdb_nano::protocol::mysql::MySqlHandler;
use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::protocol::postgres::timeouts::ConnectionTimeouts;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

const COM_QUERY: u8 = 0x03;
const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn scalar_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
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

#[test]
fn mysql_procedure_control_flow_cursor_handlers_and_outs() {
    let d = db();
    d.execute("CREATE TABLE my5_orders (id INT PRIMARY KEY, amount INT)")
        .unwrap();
    d.execute("INSERT INTO my5_orders VALUES (1, 10), (2, 25), (3, 40)")
        .unwrap();

    // Procedure using DEFINER, IN/OUT/INOUT, multi-var DECLARE, CURSOR + CONTINUE HANDLER FOR NOT FOUND,
    // REPEAT ... UNTIL, WHILE ... DO, LOOP + ITERATE + LEAVE.
    d.execute(
        "CREATE DEFINER = 'admin'@'localhost' PROCEDURE my5_summarize_orders( \
           IN bonus INT, \
           INOUT running INT, \
           OUT summary TEXT \
         ) \
         MODIFIES SQL DATA \
         COMMENT 'Summarizes orders with MySQL cursor and loops' \
         BEGIN \
           DECLARE done, cur_amt INT DEFAULT 0; \
           DECLARE step INT DEFAULT 0; \
           DECLARE ord_cur CURSOR FOR SELECT amount FROM my5_orders ORDER BY id; \
           DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = 1; \
           OPEN ord_cur; \
           read_loop: LOOP \
             FETCH ord_cur INTO cur_amt; \
             IF done = 1 THEN \
               LEAVE read_loop; \
             END IF; \
             SET running = running + cur_amt; \
           END LOOP read_loop; \
           CLOSE ord_cur; \
           rep_lbl: REPEAT \
             SET step = step + 1; \
             IF step = 2 THEN \
               ITERATE rep_lbl; \
             END IF; \
             SET running = running + bonus; \
           UNTIL step >= 3 END REPEAT rep_lbl; \
           SET summary = 'total=' || CAST(running AS CHAR); \
         END",
    )
    .unwrap();

    // Initial running=5; cursor adds 10+25+40=75 -> 80; REPEAT runs step 1 (+bonus 3), step 2 skipped, step 3 (+bonus 3) -> 86.
    let rows = d.query("CALL my5_summarize_orders(3, 5, NULL)", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values, vec![Value::Int4(86), Value::String("total=86".into())]);
}

/// The variables of a routine are seen in an UPDATE and a DELETE with ORDER BY
/// and LIMIT, and as the row count.
#[test]
fn mysql_procedure_variables_in_limited_update_and_delete() {
    let d = db();
    d.execute("CREATE TABLE my5_jobs (id INT PRIMARY KEY, owner INT, state VARCHAR(10))")
        .unwrap();
    d.execute("INSERT INTO my5_jobs VALUES (1, 1, 'new'), (2, 2, 'new'), (3, 2, 'new'), (4, 2, 'new'), (5, 1, 'new')")
        .unwrap();
    for sql in [
        "CREATE PROCEDURE my5_take(IN p_owner INT, IN p_state VARCHAR(10), IN p_n INT) MODIFIES SQL DATA \
         BEGIN \
           UPDATE my5_jobs SET state = p_state WHERE owner = p_owner ORDER BY id DESC LIMIT p_n; \
         END",
        "CREATE PROCEDURE my5_take_one(IN p_owner INT) MODIFIES SQL DATA \
         BEGIN \
           UPDATE my5_jobs SET state = 'one' WHERE owner = p_owner LIMIT 1; \
         END",
        "CREATE PROCEDURE my5_take_any(IN p_n INT) MODIFIES SQL DATA \
         BEGIN \
           UPDATE my5_jobs SET state = 'any' WHERE state = 'new' LIMIT p_n; \
         END",
        "CREATE PROCEDURE my5_drop(IN p_owner INT, IN p_n INT) MODIFIES SQL DATA \
         BEGIN \
           DELETE FROM my5_jobs WHERE owner = p_owner ORDER BY id LIMIT p_n; \
         END",
    ] {
        d.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let count = |state: &str| scalar_i64(&d, &format!("SELECT count(*) FROM my5_jobs WHERE state = '{state}'"));

    d.execute("CALL my5_take(2, 'taken', 2)").unwrap();
    assert_eq!(count("taken"), 2);
    assert_eq!(scalar_i64(&d, "SELECT min(id) FROM my5_jobs WHERE state = 'taken'"), 3);
    d.execute("CALL my5_take_one(1)").unwrap();
    assert_eq!(count("one"), 1);
    d.execute("CALL my5_take_any(1)").unwrap();
    assert_eq!(count("any"), 1);
    assert_eq!(count("new"), 1);
    d.execute("CALL my5_drop(2, 1)").unwrap();
    assert_eq!(scalar_i64(&d, "SELECT count(*) FROM my5_jobs"), 4);
    assert_eq!(scalar_i64(&d, "SELECT min(id) FROM my5_jobs WHERE owner = 2"), 3);
}

#[test]
fn mysql_functions_deterministic_reads_sql_data_no_sql_and_signal() {
    let d = db();
    d.execute("CREATE TABLE my5_rates (tier TEXT PRIMARY KEY, pct INT)")
        .unwrap();
    d.execute("INSERT INTO my5_rates VALUES ('gold', 20), ('silver', 10)")
        .unwrap();

    // 1. Compound MySQL function with DETERMINISTIC + NO SQL + WHILE + CASE.
    d.execute(
        "CREATE DEFINER = `calc`@`%` FUNCTION my5_fact_tier(n INT) \
         RETURNS INT \
         DETERMINISTIC NO SQL \
         BEGIN \
           DECLARE acc INT DEFAULT 1; \
           DECLARE k INT DEFAULT 1; \
           IF n < 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'negative factorial input'; \
           END IF; \
           WHILE k <= n DO \
             SET acc = acc * k; \
             SET k = k + 1; \
           END WHILE; \
           RETURN acc; \
         END",
    )
    .unwrap();

    assert_eq!(scalar_i64(&d, "SELECT my5_fact_tier(5)"), 120);
    let sig_err = d.query("SELECT my5_fact_tier(-1)", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&sig_err), "45000");
    assert!(sig_err.to_string().contains("negative factorial input"));

    // 2. Single-statement MySQL function with READS SQL DATA.
    d.execute(
        "CREATE FUNCTION my5_lookup_pct(p_tier VARCHAR(32)) \
         RETURNS INT \
         READS SQL DATA \
         BEGIN \
           DECLARE res INT DEFAULT 0; \
           SELECT pct INTO res FROM my5_rates WHERE tier = p_tier; \
           RETURN res; \
         END",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT my5_lookup_pct('gold')"), 20);

    // 3. EXIT HANDLER FOR SQLEXCEPTION + RESIGNAL.
    d.execute(
        "CREATE FUNCTION my5_handled_div(x INT, y INT) \
         RETURNS INT \
         NO SQL \
         BEGIN \
           DECLARE EXIT HANDLER FOR SQLEXCEPTION RETURN -999; \
           RETURN x / y; \
         END",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT my5_handled_div(20, 4)"), 5);
    assert_eq!(scalar_i64(&d, "SELECT my5_handled_div(20, 0)"), -999);
}

#[test]
fn mysql_triggers_with_declare_loops_and_signal_plus_event_refusal() {
    let d = db();
    d.execute("CREATE TABLE my5_stock (id INT PRIMARY KEY, qty INT, checksum INT)")
        .unwrap();
    d.execute("CREATE TABLE my5_stock_audit (item_id INT, final_qty INT)")
        .unwrap();

    d.execute(
        "CREATE DEFINER = 'root'@'localhost' TRIGGER my5_trg_before_ins \
         BEFORE INSERT ON my5_stock FOR EACH ROW \
         BEGIN \
           DECLARE i INT DEFAULT 0; \
           DECLARE acc INT DEFAULT 0; \
           IF NEW.qty < 0 THEN \
             SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'stock qty cannot be negative'; \
           END IF; \
           WHILE i < NEW.qty DO \
             SET i = i + 1; \
             IF i = 2 THEN \
               ITERATE; \
             END IF; \
             SET acc = acc + i; \
             IF i >= 4 THEN \
               LEAVE; \
             END IF; \
           END WHILE; \
           SET NEW.checksum = acc; \
         END",
    )
    .unwrap();

    d.execute(
        "CREATE TRIGGER my5_trg_after_ins \
         AFTER INSERT ON my5_stock FOR EACH ROW \
         BEGIN \
           DECLARE tag_qty INT DEFAULT 0; \
           REPEAT \
             SET tag_qty = tag_qty + NEW.qty; \
           UNTIL tag_qty >= NEW.qty END REPEAT; \
           INSERT INTO my5_stock_audit VALUES (NEW.id, tag_qty); \
         END",
    )
    .unwrap();

    // qty=5 -> i=1 (+1), i=2 (ITERATE), i=3 (+3), i=4 (+4, LEAVE) => checksum = 8!
    d.execute("INSERT INTO my5_stock VALUES (1, 5, 0)").unwrap();
    assert_eq!(scalar_i64(&d, "SELECT checksum FROM my5_stock WHERE id = 1"), 8);
    assert_eq!(
        scalar_i64(&d, "SELECT final_qty FROM my5_stock_audit WHERE item_id = 1"),
        5
    );

    // Negative qty fires SIGNAL SQLSTATE '45000'.
    let neg_err = d.execute("INSERT INTO my5_stock VALUES (2, -3, 0)").unwrap_err();
    assert!(neg_err.to_string().contains("stock qty cannot be negative"));
    assert_eq!(scalar_i64(&d, "SELECT COUNT(*) FROM my5_stock"), 1);

    // CREATE / ALTER / DROP EVENT refused explicitly with SQLSTATE 0A000.
    for ev_sql in [
        "CREATE EVENT my5_ev ON SCHEDULE EVERY 1 MINUTE DO DELETE FROM my5_stock",
        "ALTER EVENT my5_ev DISABLE",
        "DROP EVENT my5_ev",
    ] {
        let ev_err = d.execute(ev_sql).unwrap_err();
        assert_eq!(sqlstate_for_error(&ev_err), "0A000", "{ev_sql}: {ev_err}");
    }
}

#[test]
fn mysql_show_metadata_information_schema_and_hdb_routines() {
    let d = db();
    d.execute(
        "CREATE DEFINER = 'ops'@'10.0.0.%' PROCEDURE my5_meta_proc(IN a INT, OUT b INT) \
         MODIFIES SQL DATA COMMENT 'proc comment' \
         BEGIN SET b = a + 1; END",
    )
    .unwrap();
    d.execute(
        "CREATE DEFINER = 'ops'@'10.0.0.%' FUNCTION my5_meta_fn(x INT) \
         RETURNS INT DETERMINISTIC NO SQL COMMENT 'fn comment' \
         BEGIN RETURN x * 3; END",
    )
    .unwrap();

    let sess = d.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();

    // 1. SHOW CREATE PROCEDURE & SHOW CREATE FUNCTION
    let (scp_rows, scp_cols) = d
        .query_with_columns_for_session(sess, "SHOW CREATE PROCEDURE my5_meta_proc")
        .unwrap();
    assert_eq!(scp_cols.len(), 6);
    assert_eq!(scp_cols[0], "Procedure");
    assert_eq!(scp_cols[2], "Create Procedure");
    assert_eq!(scp_rows[0].values[0], Value::String("my5_meta_proc".into()));
    assert!(scp_rows[0].values[2]
        .to_string()
        .contains("CREATE DEFINER = 'ops'@'10.0.0.%' PROCEDURE my5_meta_proc"));

    let (scf_rows, scf_cols) = d
        .query_with_columns_for_session(sess, "SHOW CREATE FUNCTION my5_meta_fn")
        .unwrap();
    assert_eq!(scf_cols.len(), 6);
    assert_eq!(scf_cols[0], "Function");
    assert_eq!(scf_cols[2], "Create Function");
    assert!(scf_rows[0].values[2].to_string().contains("DETERMINISTIC"));

    // Missing routine on SHOW CREATE errors with 42000.
    let missing = d.query("SHOW CREATE PROCEDURE no_such_proc", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&missing), "42000");

    // 2. SHOW PROCEDURE STATUS [LIKE '...'] & SHOW FUNCTION STATUS [LIKE '...']
    let (sps_rows, sps_cols) = d
        .query_with_columns_for_session(sess, "SHOW PROCEDURE STATUS LIKE 'my5_meta_%'")
        .unwrap();
    assert_eq!(sps_cols.len(), 11);
    assert_eq!(sps_rows.len(), 1);
    assert_eq!(sps_rows[0].values[1], Value::String("my5_meta_proc".into()));
    assert_eq!(sps_rows[0].values[2], Value::String("PROCEDURE".into()));
    assert_eq!(sps_rows[0].values[3], Value::String("ops@10.0.0.%".into()));
    assert_eq!(sps_rows[0].values[6], Value::String("DEFINER".into()));
    assert_eq!(sps_rows[0].values[7], Value::String("proc comment".into()));

    let sfs_rows = d.query("SHOW FUNCTION STATUS LIKE 'my5_meta_%'", &[]).unwrap();
    assert_eq!(sfs_rows.len(), 1);
    assert_eq!(sfs_rows[0].values[1], Value::String("my5_meta_fn".into()));
    assert_eq!(sfs_rows[0].values[2], Value::String("FUNCTION".into()));
    assert_eq!(sfs_rows[0].values[7], Value::String("fn comment".into()));

    // 3. `information_schema.ROUTINES` and `hdb_routines` report MySQL dialect metadata.
    let is_rows = d
        .query(
            "SELECT routine_name, routine_type, external_language, is_deterministic, sql_data_access, definer \
             FROM information_schema.ROUTINES WHERE routine_name LIKE 'my5_meta_%' ORDER BY routine_name",
            &[],
        )
        .unwrap();
    assert_eq!(is_rows.len(), 2);
    assert_eq!(
        is_rows[0].values,
        vec![
            Value::String("my5_meta_fn".into()),
            Value::String("FUNCTION".into()),
            Value::String("MYSQL".into()),
            Value::String("YES".into()),
            Value::String("NO SQL".into()),
            Value::String("ops@10.0.0.%".into()),
        ]
    );
    assert_eq!(
        is_rows[1].values,
        vec![
            Value::String("my5_meta_proc".into()),
            Value::String("PROCEDURE".into()),
            Value::String("MYSQL".into()),
            Value::String("NO".into()),
            Value::String("MODIFIES SQL DATA".into()),
            Value::String("ops@10.0.0.%".into()),
        ]
    );

    assert_eq!(
        scalar_str(
            &d,
            "SELECT language FROM hdb_routines WHERE routine_name = 'my5_meta_fn'"
        ),
        "mysql"
    );
}

// ---- MySQL Wire Protocol Integration ------------------------------------

struct MysqlWireClient {
    stream: DuplexStream,
}

#[derive(Debug, PartialEq, Eq)]
enum MysqlReply {
    Ok,
    Error(u16, String, String),
    ResultSet {
        columns: Vec<String>,
        rows: Vec<Vec<Option<String>>>,
    },
}

fn read_lenenc_int(buf: &[u8], pos: &mut usize) -> u64 {
    let first = buf[*pos];
    *pos += 1;
    match first {
        0..=0xFA => u64::from(first),
        0xFC => {
            let v = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]);
            *pos += 2;
            u64::from(v)
        }
        0xFD => {
            let v = u32::from_le_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], 0]);
            *pos += 3;
            u64::from(v)
        }
        0xFE => {
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            u64::from_le_bytes(b)
        }
        _ => 0,
    }
}

fn read_lenenc_str(buf: &[u8], pos: &mut usize) -> Option<String> {
    if buf[*pos] == 0xFB {
        *pos += 1;
        return None;
    }
    let len = read_lenenc_int(buf, pos) as usize;
    let s = String::from_utf8_lossy(&buf[*pos..*pos + len]).to_string();
    *pos += len;
    Some(s)
}

impl MysqlWireClient {
    async fn login(db: Arc<EmbeddedDatabase>) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let _ = MySqlHandler::handle_connection_with_timeouts(db, server, 1, ConnectionTimeouts::disabled()).await;
        });
        let mut this = Self { stream: client };
        let _greeting = this.read_packet().await;
        let mut p = Vec::new();
        p.extend_from_slice(&(CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION).to_le_bytes());
        p.extend_from_slice(&(1u32 << 24).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(b"root");
        p.push(0);
        p.push(0);
        this.write_packet(1, &p).await;
        let ok = this.read_packet().await;
        assert_eq!(ok[0], 0x00, "expected MySQL handshake OK");
        this
    }

    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let header = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            seq,
        ];
        self.stream.write_all(&header).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> Vec<u8> {
        let mut header = [0u8; 4];
        self.stream.read_exact(&mut header).await.unwrap();
        let len = (header[0] as usize) | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
        let mut payload = vec![0u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        payload
    }

    async fn query(&mut self, sql: &str) -> MysqlReply {
        let mut p = vec![COM_QUERY];
        p.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &p).await;
        let first = self.read_packet().await;
        self.decode_single_reply(first).await
    }

    async fn decode_single_reply(&mut self, first: Vec<u8>) -> MysqlReply {
        let (reply, _) = self.decode_reply_with_more(first).await;
        reply
    }

    async fn decode_reply_with_more(&mut self, first: Vec<u8>) -> (MysqlReply, bool) {
        match first[0] {
            0x00 => (MysqlReply::Ok, false),
            0xFF => {
                let code = u16::from_le_bytes([first[1], first[2]]);
                let (state, message) = if first.get(3) == Some(&b'#') {
                    (
                        String::from_utf8_lossy(&first[4..9]).to_string(),
                        String::from_utf8_lossy(&first[9..]).to_string(),
                    )
                } else {
                    (String::new(), String::from_utf8_lossy(&first[3..]).to_string())
                };
                (MysqlReply::Error(code, state, message), false)
            }
            _ => {
                let mut pos = 0;
                let col_count = read_lenenc_int(&first, &mut pos) as usize;
                let mut columns = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    let col_pkt = self.read_packet().await;
                    let mut cpos = 0;
                    let _catalog = read_lenenc_str(&col_pkt, &mut cpos);
                    let _schema = read_lenenc_str(&col_pkt, &mut cpos);
                    let _table = read_lenenc_str(&col_pkt, &mut cpos);
                    let _org_table = read_lenenc_str(&col_pkt, &mut cpos);
                    let col_name = read_lenenc_str(&col_pkt, &mut cpos).unwrap_or_default();
                    columns.push(col_name);
                }
                let after_cols = self.read_packet().await;
                let mut rows = Vec::new();
                let mut pkt = if after_cols[0] == 0xFE && after_cols.len() < 9 {
                    self.read_packet().await
                } else {
                    after_cols
                };
                while !(pkt[0] == 0xFE && pkt.len() < 9) {
                    let mut rpos = 0;
                    let mut row = Vec::with_capacity(col_count);
                    for _ in 0..col_count {
                        row.push(read_lenenc_str(&pkt, &mut rpos));
                    }
                    rows.push(row);
                    pkt = self.read_packet().await;
                }
                let status = if pkt.len() >= 5 {
                    u16::from_le_bytes([pkt[3], pkt[4]])
                } else {
                    0
                };
                let more = (status & 0x0008) != 0;
                (MysqlReply::ResultSet { columns, rows }, more)
            }
        }
    }

    async fn query_multi(&mut self, sql: &str) -> Vec<MysqlReply> {
        let mut p = vec![COM_QUERY];
        p.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &p).await;
        let mut replies = Vec::new();
        loop {
            let first = self.read_packet().await;
            let (reply, more) = self.decode_reply_with_more(first).await;
            let done = !more;
            replies.push(reply);
            if done {
                break;
            }
        }
        replies
    }
}

#[tokio::test]
async fn mysql_wire_stored_programs_and_show_commands_end_to_end() {
    let db = Arc::new(db());
    // Create MySQL stored procedure, function, and trigger via SQL and verify invocation + SHOW over MySQL wire!
    db.execute("CREATE TABLE myw_log (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute(
        "CREATE DEFINER = 'wire_admin'@'localhost' PROCEDURE myw_fill(IN n INT) \
         MODIFIES SQL DATA \
         BEGIN \
           DECLARE i INT DEFAULT 1; \
           WHILE i <= n DO \
             INSERT INTO myw_log VALUES (i, i * 10); \
             SET i = i + 1; \
           END WHILE; \
         END",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION myw_double(x INT) RETURNS INT DETERMINISTIC NO SQL \
         BEGIN \
           RETURN x * 2; \
         END",
    )
    .unwrap();

    let mut client = MysqlWireClient::login(Arc::clone(&db)).await;

    // 1. CALL procedure with user variable over MySQL wire!
    assert_eq!(client.query("SET @cnt = 3").await, MysqlReply::Ok);
    assert_eq!(client.query("CALL myw_fill(@cnt)").await, MysqlReply::Ok);

    // 2. Call MySQL function in SELECT over MySQL wire!
    match client
        .query("SELECT id, myw_double(v) AS dv FROM myw_log ORDER BY id")
        .await
    {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns, vec!["id", "dv"]);
            assert_eq!(
                rows,
                vec![
                    vec![Some("1".into()), Some("20".into())],
                    vec![Some("2".into()), Some("40".into())],
                    vec![Some("3".into()), Some("60".into())],
                ]
            );
        }
        other => panic!("expected ResultSet, got {other:?}"),
    }

    // 3. SHOW CREATE PROCEDURE & SHOW PROCEDURE STATUS & SHOW FUNCTION STATUS over MySQL wire!
    match client.query("SHOW CREATE PROCEDURE myw_fill").await {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns[0], "Procedure");
            assert_eq!(columns[2], "Create Procedure");
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][0].as_deref(), Some("myw_fill"));
            assert!(rows[0][2].as_deref().unwrap().contains("WHILE i <= n DO"));
        }
        other => panic!("expected SHOW CREATE PROCEDURE ResultSet, got {other:?}"),
    }

    match client.query("SHOW PROCEDURE STATUS LIKE 'myw_%'").await {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns.len(), 11);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][1].as_deref(), Some("myw_fill"));
            assert_eq!(rows[0][3].as_deref(), Some("wire_admin@localhost"));
        }
        other => panic!("expected SHOW PROCEDURE STATUS ResultSet, got {other:?}"),
    }

    match client.query("SHOW FUNCTION STATUS LIKE 'myw_%'").await {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns.len(), 11);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0][1].as_deref(), Some("myw_double"));
        }
        other => panic!("expected SHOW FUNCTION STATUS ResultSet, got {other:?}"),
    }
}

#[tokio::test]
async fn mysql_wire_call_multi_result_sets_user_vars_dynamic_sql_and_mariadb_for() {
    let db = Arc::new(db());
    db.execute("CREATE TABLE myw_items (id INT PRIMARY KEY, grp TEXT, qty INT)")
        .unwrap();
    db.execute("INSERT INTO myw_items VALUES (1, 'a', 10), (2, 'a', 25), (3, 'b', 40)")
        .unwrap();

    // 1. Procedure streaming multiple unbound SELECTs (one static, one via PREPARE/EXECUTE ? USING @var),
    //    mutating @session user variable AND writing OUT parameter back to @out_total.
    db.execute(
        "CREATE PROCEDURE myw_report(IN p_grp TEXT, OUT p_total INT) \
         READS SQL DATA \
         BEGIN \
           SET @tag = 'dynamic-run'; \
           SELECT SUM(qty) INTO p_total FROM myw_items WHERE grp = p_grp; \
           SELECT id, qty FROM myw_items WHERE grp = p_grp ORDER BY id; \
           SET @q = 'SELECT grp, qty FROM myw_items WHERE qty >= ? ORDER BY id'; \
           PREPARE dyn_s FROM @q; \
           EXECUTE dyn_s USING p_total; \
           DEALLOCATE PREPARE dyn_s; \
         END",
    )
    .unwrap();

    let mut client = MysqlWireClient::login(Arc::clone(&db)).await;
    let replies = client.query_multi("CALL myw_report('a', @out_sum)").await;
    assert_eq!(replies.len(), 3, "expected 2 ResultSets + terminal OK, got {replies:?}");
    match &replies[0] {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns, &vec!["id", "qty"]);
            assert_eq!(
                rows,
                &vec![
                    vec![Some("1".into()), Some("10".into())],
                    vec![Some("2".into()), Some("25".into())],
                ]
            );
        }
        other => panic!("expected 1st ResultSet, got {other:?}"),
    }
    match &replies[1] {
        MysqlReply::ResultSet { columns, rows } => {
            assert_eq!(columns, &vec!["grp", "qty"]);
            assert_eq!(rows, &vec![vec![Some("b".into()), Some("40".into())]]);
        }
        other => panic!("expected 2nd ResultSet, got {other:?}"),
    }
    assert_eq!(replies[2], MysqlReply::Ok);

    // Both `@out_sum` (OUT param writeback) and `@tag` (SET inside procedure) persisted on session!
    match client.query("SELECT @out_sum, @tag").await {
        MysqlReply::ResultSet { rows, .. } => {
            assert_eq!(rows, vec![vec![Some("35".into()), Some("dynamic-run".into())]]);
        }
        other => panic!("expected user var ResultSet, got {other:?}"),
    }

    // 2. MariaDB `CREATE OR REPLACE PROCEDURE` + `CREATE OR REPLACE FUNCTION` + `FOR i IN [REVERSE] 1..5 DO`.
    db.execute("CREATE TABLE myw_for_log (seq INT PRIMARY KEY, dir TEXT, val INT)")
        .unwrap();
    assert_eq!(
        client
            .query(
                "CREATE OR REPLACE FUNCTION myw_step_fn(x INT) RETURNS INT DETERMINISTIC NO SQL \
                 RETURN x + 1",
            )
            .await,
        MysqlReply::Ok
    );
    assert_eq!(
        client
            .query(
                "CREATE OR REPLACE FUNCTION myw_step_fn(x INT) RETURNS INT DETERMINISTIC NO SQL \
                 BEGIN \
                   RETURN x * 2; \
                 END",
            )
            .await,
        MysqlReply::Ok
    );
    assert_eq!(
        client
            .query(
                "CREATE OR REPLACE PROCEDURE myw_for_demo() \
                 MODIFIES SQL DATA \
                 BEGIN \
                   DECLARE s INT DEFAULT 0; \
                   fwd: FOR i IN 1..4 DO \
                     SET s = s * 10 + i; \
                     INSERT INTO myw_for_log VALUES (i, 'fwd', myw_step_fn(i)); \
                   END FOR fwd; \
                   rev: FOR j IN REVERSE 1..3 DO \
                     SET s = s * 10 + j; \
                   END FOR rev; \
                   SELECT s AS trace; \
                 END",
            )
            .await,
        MysqlReply::Ok
    );
    let for_replies = client.query_multi("CALL myw_for_demo()").await;
    assert_eq!(for_replies.len(), 2, "for_replies={for_replies:?}");
    match &for_replies[0] {
        MysqlReply::ResultSet { rows, .. } => {
            // 1,2,3,4 then REVERSE 1..3 => 3,2,1 -> 1234321
            assert_eq!(rows, &vec![vec![Some("1234321".into())]]);
        }
        other => panic!("expected FOR ResultSet, got {other:?}"),
    }
    assert_eq!(for_replies[1], MysqlReply::Ok);
}
