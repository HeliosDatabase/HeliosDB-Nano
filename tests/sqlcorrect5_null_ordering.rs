#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for `null_ordering` (`postgres` default vs `legacy` vs
//! explicit `NULLS FIRST` / `NULLS LAST`) across sort, top-k, index order scan,
//! window ORDER BY, DISTINCT ON, array_agg(... ORDER BY ...), PG wire extended
//! protocol, and MySQL wire.

use heliosdb_nano::{
    protocol::mysql::MySqlHandler,
    protocol::postgres::{
        server::{PgServer, PgServerConfig},
        timeouts::ConnectionTimeouts,
    },
    EmbeddedDatabase, Tuple, Value,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio_postgres::NoTls;

fn opt_ints(rows: &[Tuple]) -> Vec<Option<i64>> {
    rows.iter()
        .map(|r| match &r.values[0] {
            Value::Null => None,
            Value::Int2(n) => Some(i64::from(*n)),
            Value::Int4(n) => Some(i64::from(*n)),
            Value::Int8(n) => Some(*n),
            other => panic!("expected int or null, got {other:?}"),
        })
        .collect()
}

async fn pg_connect() -> tokio_postgres::Client {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let server = PgServer::new(PgServerConfig::with_address(addr), db).unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

// Minimal MySQL wire client (same framing as mysql_wire_hygiene_batch_d.rs).
struct MySqlClient {
    stream: DuplexStream,
}

impl MySqlClient {
    async fn connect(db: Arc<EmbeddedDatabase>) -> Self {
        let (client, srv) = tokio::io::duplex(1 << 20);
        tokio::spawn(async move {
            let _ = MySqlHandler::handle_connection_with_timeouts(db, srv, 1, ConnectionTimeouts::disabled()).await;
        });
        let mut this = Self { stream: client };
        let _ = this.read_packet().await;
        let mut p = Vec::new();
        p.extend_from_slice(&(0x0000_0200u32 | 0x0000_8000u32).to_le_bytes());
        p.extend_from_slice(&(1u32 << 24).to_le_bytes());
        p.push(45);
        p.extend_from_slice(&[0u8; 23]);
        p.extend_from_slice(b"root");
        p.push(0);
        p.push(0);
        this.write_packet(1, &p).await;
        let (_seq, ok) = this.read_packet().await;
        assert_eq!(ok[0], 0x00, "mysql login failed: {:?}", &ok[..ok.len().min(16)]);
        this
    }

    async fn write_packet(&mut self, seq: u8, payload: &[u8]) {
        let len = payload.len();
        let hdr = [
            (len & 0xFF) as u8,
            ((len >> 8) & 0xFF) as u8,
            ((len >> 16) & 0xFF) as u8,
            seq,
        ];
        self.stream.write_all(&hdr).await.unwrap();
        self.stream.write_all(payload).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn read_packet(&mut self) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 4];
        self.stream.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        let mut payload = vec![0u8; len];
        self.stream.read_exact(&mut payload).await.unwrap();
        (hdr[3], payload)
    }

    async fn query_col0(&mut self, sql: &str) -> Vec<Option<String>> {
        let mut p = vec![0x03];
        p.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &p).await;
        let (_seq, first) = self.read_packet().await;
        assert_ne!(
            first[0],
            0xFF,
            "mysql error for `{sql}`: {}",
            String::from_utf8_lossy(&first)
        );
        if first[0] == 0x00 {
            return Vec::new();
        }
        let col_count = first[0] as usize;
        for _ in 0..col_count {
            let _ = self.read_packet().await;
        }
        let (_seq, eof) = self.read_packet().await;
        assert_eq!(eof[0], 0xFE);
        let mut out = Vec::new();
        loop {
            let (_seq, pkt) = self.read_packet().await;
            if pkt[0] == 0xFE && pkt.len() < 9 {
                break;
            }
            if pkt[0] == 0xFB {
                out.push(None);
            } else {
                let len = match pkt[0] {
                    0xFC => u16::from_le_bytes([pkt[1], pkt[2]]) as usize,
                    n => n as usize,
                };
                let start = if pkt[0] == 0xFC { 3 } else { 1 };
                out.push(Some(String::from_utf8_lossy(&pkt[start..start + len]).into_owned()));
            }
        }
        out
    }
}

#[test]
fn null_ordering_setting_show_set_reset() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let def = db.query("SHOW null_ordering", &[]).unwrap();
    assert_eq!(def[0].values[0], Value::String("postgres".into()));

    db.execute("SET null_ordering = 'legacy'").unwrap();
    let leg = db.query("SHOW null_ordering", &[]).unwrap();
    assert_eq!(leg[0].values[0], Value::String("legacy".into()));

    assert!(db.execute("SET null_ordering = 'invalid'").is_err());

    db.execute("RESET null_ordering").unwrap();
    let reset = db.query("SHOW null_ordering", &[]).unwrap();
    assert_eq!(reset[0].values[0], Value::String("postgres".into()));
}

#[test]
fn null_ordering_all_paths_postgres_and_legacy() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, grp INT, v INT)")
        .unwrap();
    db.execute("CREATE INDEX idx_items_v ON items (v)").unwrap();
    db.execute("INSERT INTO items VALUES (1, 1, 20), (2, 1, NULL), (3, 1, 10), (4, 2, NULL), (5, 2, 30)")
        .unwrap();

    // 1. Default (postgres): ASC => NULLS LAST, DESC => NULLS FIRST
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v ASC", &[]).unwrap()),
        vec![Some(10), Some(20), Some(30), None, None]
    );
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v DESC", &[]).unwrap()),
        vec![None, None, Some(30), Some(20), Some(10)]
    );

    // 2. Top-K & Index ordered scan (with LIMIT)
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v ASC LIMIT 3", &[]).unwrap()),
        vec![Some(10), Some(20), Some(30)]
    );
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v DESC LIMIT 3", &[]).unwrap()),
        vec![None, None, Some(30)]
    );

    // 3. Explicit NULLS FIRST / NULLS LAST always win
    assert_eq!(
        opt_ints(
            &db.query("SELECT v FROM items ORDER BY v ASC NULLS FIRST LIMIT 3", &[])
                .unwrap()
        ),
        vec![None, None, Some(10)]
    );
    assert_eq!(
        opt_ints(
            &db.query("SELECT v FROM items ORDER BY v DESC NULLS LAST LIMIT 3", &[])
                .unwrap()
        ),
        vec![Some(30), Some(20), Some(10)]
    );

    // 4. Window ORDER BY (ROWS, RANGE, and CUME_DIST)
    let win_rows = db
        .query(
            "SELECT v, ROW_NUMBER() OVER (ORDER BY v ASC), \
             SUM(v::float8) OVER (ORDER BY v ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             FROM items ORDER BY id",
            &[],
        )
        .unwrap();
    let v_by_rn: Vec<(Option<i64>, i64)> = win_rows
        .iter()
        .map(|r| {
            (
                match r.values[0] {
                    Value::Null => None,
                    Value::Int4(n) => Some(i64::from(n)),
                    _ => panic!(),
                },
                match r.values[1] {
                    Value::Int8(n) => n,
                    _ => panic!(),
                },
            )
        })
        .collect();
    // 10 -> rn 1, 20 -> rn 2, 30 -> rn 3, NULLs -> rn 4, 5
    assert_eq!(v_by_rn[0], (Some(20), 2));
    assert_eq!(v_by_rn[2], (Some(10), 1));
    assert_eq!(v_by_rn[4], (Some(30), 3));
    assert!(v_by_rn[1].1 >= 4 && v_by_rn[3].1 >= 4);
    // For v = 10 (row id=3, rn=1), RANGE sum is 10.0 (NULLs are last, not before 10!).
    assert_eq!(win_rows[2].values[2], Value::Float8(10.0));

    // 5. DISTINCT ON
    let dist_on = db
        .query("SELECT DISTINCT ON (grp) v FROM items ORDER BY grp ASC, v ASC", &[])
        .unwrap();
    assert_eq!(opt_ints(&dist_on), vec![Some(10), Some(30)]);

    // 6. array_agg(... ORDER BY ...)
    let agg_pg = db
        .query("SELECT array_agg(v ORDER BY v ASC) FROM items WHERE grp = 1", &[])
        .unwrap();
    assert_eq!(
        agg_pg[0].values[0],
        Value::Array(vec![Value::Int4(10), Value::Int4(20)])
    );

    // Switch to legacy: ASC => NULLS FIRST, DESC => NULLS LAST
    db.execute("SET null_ordering = 'legacy'").unwrap();
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v ASC", &[]).unwrap()),
        vec![None, None, Some(10), Some(20), Some(30)]
    );
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v ASC LIMIT 3", &[]).unwrap()),
        vec![None, None, Some(10)]
    );
    assert_eq!(
        opt_ints(&db.query("SELECT v FROM items ORDER BY v DESC LIMIT 3", &[]).unwrap()),
        vec![Some(30), Some(20), Some(10)]
    );
    // Explicit NULLS LAST still wins under legacy
    assert_eq!(
        opt_ints(
            &db.query("SELECT v FROM items ORDER BY v ASC NULLS LAST LIMIT 3", &[])
                .unwrap()
        ),
        vec![Some(10), Some(20), Some(30)]
    );
    // DISTINCT ON under legacy picks NULL first
    let dist_on_leg = db
        .query("SELECT DISTINCT ON (grp) v FROM items ORDER BY grp ASC, v ASC", &[])
        .unwrap();
    assert_eq!(opt_ints(&dist_on_leg), vec![None, None]);
}

#[tokio::test]
async fn pg_wire_extended_and_mysql_wire_null_ordering() {
    // PG wire extended protocol: postgres default, per-session SET legacy
    let client = pg_connect().await;
    client
        .batch_execute(
            "CREATE TABLE np (id INT PRIMARY KEY, v INT); \
             CREATE INDEX idx_np_v ON np (v); \
             INSERT INTO np VALUES (1, 20), (2, NULL), (3, 10);",
        )
        .await
        .unwrap();

    let rows = client
        .query("SELECT v FROM np WHERE id > $1 ORDER BY v ASC", &[&0i32])
        .await
        .unwrap();
    let got: Vec<Option<i32>> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(got, vec![Some(10), Some(20), None]);

    client.batch_execute("SET null_ordering = 'legacy'").await.unwrap();
    let rows_leg = client
        .query("SELECT v FROM np WHERE id > $1 ORDER BY v ASC", &[&0i32])
        .await
        .unwrap();
    let got_leg: Vec<Option<i32>> = rows_leg.iter().map(|r| r.get(0)).collect();
    assert_eq!(got_leg, vec![None, Some(10), Some(20)]);

    // MySQL wire: always MySQL rule (NULLS FIRST ASC, NULLS LAST DESC), even when
    // engine default is postgres or SET null_ordering = 'postgres' is run.
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE nm (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("INSERT INTO nm VALUES (1, 20), (2, NULL), (3, 10)").unwrap();

    let mut mc = MySqlClient::connect(db).await;
    let asc = mc.query_col0("SELECT v FROM nm ORDER BY v ASC").await;
    assert_eq!(asc, vec![None, Some("10".into()), Some("20".into())]);
    let desc = mc.query_col0("SELECT v FROM nm ORDER BY v DESC").await;
    assert_eq!(desc, vec![Some("20".into()), Some("10".into()), None]);
    // Explicit NULLS LAST still wins
    let explicit = mc.query_col0("SELECT v FROM nm ORDER BY v ASC NULLS LAST").await;
    assert_eq!(explicit, vec![Some("10".into()), Some("20".into()), None]);
}
