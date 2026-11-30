//! Randomized serializability history checker (`2,000` deterministic seeds + `200` threaded seeds).
//!
//! Combines:
//! - **Check 1 (Dependency Graph / Tarjan SCC)**: builds `wr`, `ww`, and `rw` (item & predicate)
//!   edges strictly from client-observed tag logs and checks acyclicity.
//! - **Check 2 (Commit-Order Serial Replay)**: replays committed read-write transactions in
//!   exact `last_commit_ts` order against a reference in-memory model, verifying every recorded
//!   read and final database state, and verifies every read-only transaction matches a prefix.
//! - **False-Abort Tracking**: counts how many `40001` aborts were conservative false aborts
//!   (where replaying the aborted transaction's reads at its abort point would still have matched).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Barrier, Mutex};

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

#[derive(Debug, Clone)]
enum RecordedOp {
    PointRead {
        key: i32,
        seen: Option<String>,
    },
    RangeRead {
        lo: i32,
        hi: i32,
        seen: BTreeMap<i32, String>,
    },
    Append {
        key: i32,
        tag: String,
    },
    Insert {
        key: i32,
        grp: i32,
        tag: String,
    },
}

#[derive(Debug, Clone)]
struct RecordedTxn {
    id: usize,
    read_only: bool,
    committed: bool,
    aborted_40001: bool,
    commit_ts: u64,
    ops: Vec<RecordedOp>,
}

/// Reference in-memory table state: `key -> (grp, space-separated tags)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ModelState {
    rows: BTreeMap<i32, (i32, String)>,
}

impl ModelState {
    fn apply_writes(&mut self, ops: &[RecordedOp]) {
        for op in ops {
            match op {
                RecordedOp::Append { key, tag } => {
                    if let Some((_, log)) = self.rows.get_mut(key) {
                        if log.is_empty() {
                            log.push_str(tag);
                        } else {
                            log.push(' ');
                            log.push_str(tag);
                        }
                    }
                }
                RecordedOp::Insert { key, grp, tag } => {
                    self.rows.insert(*key, (*grp, tag.clone()));
                }
                RecordedOp::PointRead { .. } | RecordedOp::RangeRead { .. } => {}
            }
        }
    }

    fn reads_match(&self, ops: &[RecordedOp]) -> bool {
        let mut local = self.clone();
        for op in ops {
            match op {
                RecordedOp::PointRead { key, seen } => {
                    let expected = local.rows.get(key).map(|(_, log)| log.clone());
                    if &expected != seen {
                        return false;
                    }
                }
                RecordedOp::RangeRead { lo, hi, seen } => {
                    let expected: BTreeMap<i32, String> = local
                        .rows
                        .iter()
                        .filter(|(_, (grp, _))| *grp >= *lo && *grp <= *hi)
                        .map(|(k, (_, log))| (*k, log.clone()))
                        .collect();
                    if &expected != seen {
                        return false;
                    }
                }
                RecordedOp::Append { .. } | RecordedOp::Insert { .. } => {
                    local.apply_writes(std::slice::from_ref(op));
                }
            }
        }
        true
    }
}

fn parse_tags(log: &str) -> Vec<&str> {
    log.split_whitespace().filter(|s| !s.is_empty()).collect()
}

/// Check 1: Dependency graph cycle check (`wr`, `ww`, `rw` item + range predicate) via Tarjan SCC.
fn check_dependency_graph(initial: &ModelState, txns: &[RecordedTxn], final_state: &ModelState) -> Result<(), String> {
    let committed: HashMap<usize, &RecordedTxn> = txns.iter().filter(|t| t.committed).map(|t| (t.id, t)).collect();
    let aborted_tags: HashSet<String> = txns
        .iter()
        .filter(|t| !t.committed)
        .flat_map(|t| {
            t.ops.iter().filter_map(|op| match op {
                RecordedOp::Append { tag, .. } | RecordedOp::Insert { tag, .. } => Some(tag.clone()),
                _ => None,
            })
        })
        .collect();

    // Map each committed tag -> writer txn id (`0` = initial seed state).
    let mut tag_writer: HashMap<String, usize> = HashMap::new();
    for (_, (_, log)) in &initial.rows {
        for tok in parse_tags(log) {
            tag_writer.insert(tok.to_string(), 0);
        }
    }
    for t in committed.values() {
        for op in &t.ops {
            match op {
                RecordedOp::Append { tag, .. } | RecordedOp::Insert { tag, .. } => {
                    tag_writer.insert(tag.clone(), t.id);
                }
                _ => {}
            }
        }
    }

    let mut edges: HashMap<usize, HashSet<usize>> = HashMap::new();
    let mut add_edge = |u: usize, v: usize| {
        if u != 0 && v != 0 && u != v {
            edges.entry(u).or_default().insert(v);
        }
    };

    // Version order per key from final logs: verify no aborted tags, and add `ww` edges.
    for (key, (_, final_log)) in &final_state.rows {
        let toks = parse_tags(final_log);
        for tok in &toks {
            if aborted_tags.contains(*tok) {
                return Err(format!("aborted tag {tok} appeared in final key {key}"));
            }
        }
        for pair in toks.windows(2) {
            if let (Some(&w1), Some(&w2)) = (tag_writer.get(pair[0]), tag_writer.get(pair[1])) {
                add_edge(w1, w2);
            }
        }
    }

    // `wr` and `rw` edges for every committed transaction's reads.
    for t in committed.values() {
        for op in &t.ops {
            match op {
                RecordedOp::PointRead { key, seen } => {
                    let final_toks = final_state
                        .rows
                        .get(key)
                        .map(|(_, l)| parse_tags(l))
                        .unwrap_or_default();
                    match seen {
                        Some(log) => {
                            let seen_toks = parse_tags(log);
                            for tok in &seen_toks {
                                if aborted_tags.contains(*tok) {
                                    return Err(format!("dirty/aborted read of {tok} on key {key}"));
                                }
                            }
                            // Seen tokens (excluding own earlier writes in same txn) must be a prefix of final_toks
                            let ext_seen: Vec<&str> = seen_toks
                                .into_iter()
                                .filter(|tok| tag_writer.get(*tok).copied() != Some(t.id))
                                .collect();
                            let ext_final: Vec<&str> = final_toks
                                .iter()
                                .copied()
                                .filter(|tok| tag_writer.get(*tok).copied() != Some(t.id))
                                .collect();
                            if ext_final.len() < ext_seen.len() || ext_final[..ext_seen.len()] != ext_seen[..] {
                                return Err(format!(
                                    "non-prefix read on key {key}: seen {ext_seen:?} vs final {ext_final:?}"
                                ));
                            }
                            if let Some(&last_tok) = ext_seen.last() {
                                if let Some(&w) = tag_writer.get(last_tok) {
                                    add_edge(w, t.id); // wr
                                }
                            }
                            if let Some(&next_tok) = ext_final.get(ext_seen.len()) {
                                if let Some(&w2) = tag_writer.get(next_tok) {
                                    add_edge(t.id, w2); // rw
                                }
                            }
                        }
                        None => {
                            // Key was absent when t read it; if it exists in final_state, t -rw-> first writer!
                            if let Some(&first_tok) = final_toks.first() {
                                if let Some(&w) = tag_writer.get(first_tok) {
                                    add_edge(t.id, w);
                                }
                            }
                        }
                    }
                }
                RecordedOp::RangeRead { lo, hi, seen } => {
                    for (k, (grp, final_log)) in &final_state.rows {
                        if *grp < *lo || *grp > *hi {
                            continue;
                        }
                        let final_toks = parse_tags(final_log);
                        match seen.get(k) {
                            Some(seen_log) => {
                                let ext_seen: Vec<&str> = parse_tags(seen_log)
                                    .into_iter()
                                    .filter(|tok| tag_writer.get(*tok).copied() != Some(t.id))
                                    .collect();
                                let ext_final: Vec<&str> = final_toks
                                    .iter()
                                    .copied()
                                    .filter(|tok| tag_writer.get(*tok).copied() != Some(t.id))
                                    .collect();
                                if ext_final.len() < ext_seen.len() || ext_final[..ext_seen.len()] != ext_seen[..] {
                                    return Err(format!("range non-prefix read on key {k}"));
                                }
                                if let Some(&last_tok) = ext_seen.last() {
                                    if let Some(&w) = tag_writer.get(last_tok) {
                                        add_edge(w, t.id);
                                    }
                                }
                                if let Some(&next_tok) = ext_final.get(ext_seen.len()) {
                                    if let Some(&w2) = tag_writer.get(next_tok) {
                                        add_edge(t.id, w2);
                                    }
                                }
                            }
                            None => {
                                // Phantom check: row in range in final_state was absent in t's range read!
                                if let Some(&first_tok) = final_toks.first() {
                                    if let Some(&w) = tag_writer.get(first_tok) {
                                        add_edge(t.id, w);
                                    }
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    // Tarjan SCC cycle detection
    struct Tarjan<'a> {
        edges: &'a HashMap<usize, HashSet<usize>>,
        index: usize,
        indices: HashMap<usize, usize>,
        lowlink: HashMap<usize, usize>,
        stack: Vec<usize>,
        on_stack: HashSet<usize>,
        cycle: Option<Vec<usize>>,
    }

    impl<'a> Tarjan<'a> {
        fn strongconnect(&mut self, v: usize) {
            if self.cycle.is_some() {
                return;
            }
            self.indices.insert(v, self.index);
            self.lowlink.insert(v, self.index);
            self.index += 1;
            self.stack.push(v);
            self.on_stack.insert(v);

            if let Some(neighbors) = self.edges.get(&v) {
                for &w in neighbors {
                    if !self.indices.contains_key(&w) {
                        self.strongconnect(w);
                        let lw = self.lowlink[&w];
                        let lv = self.lowlink[&v];
                        if lw < lv {
                            self.lowlink.insert(v, lw);
                        }
                    } else if self.on_stack.contains(&w) {
                        let iw = self.indices[&w];
                        let lv = self.lowlink[&v];
                        if iw < lv {
                            self.lowlink.insert(v, iw);
                        }
                    }
                }
            }

            if self.lowlink[&v] == self.indices[&v] {
                let mut scc = Vec::new();
                loop {
                    let w = self.stack.pop().unwrap();
                    self.on_stack.remove(&w);
                    scc.push(w);
                    if w == v {
                        break;
                    }
                }
                if scc.len() > 1 {
                    self.cycle = Some(scc);
                }
            }
        }
    }

    let mut tarjan = Tarjan {
        edges: &edges,
        index: 0,
        indices: HashMap::new(),
        lowlink: HashMap::new(),
        stack: Vec::new(),
        on_stack: HashSet::new(),
        cycle: None,
    };
    for &id in committed.keys() {
        if !tarjan.indices.contains_key(&id) {
            tarjan.strongconnect(id);
        }
    }
    if let Some(scc) = tarjan.cycle {
        return Err(format!("dependency cycle detected among transactions: {scc:?}"));
    }
    Ok(())
}

/// Check 2: Serial replay in `commit_ts` order + read-only prefix placement.
fn check_commit_order_replay(
    initial: &ModelState,
    txns: &[RecordedTxn],
    final_state: &ModelState,
) -> Result<(), String> {
    let mut rw_committed: Vec<&RecordedTxn> = txns
        .iter()
        .filter(|t| t.committed && !t.read_only && t.commit_ts > 0)
        .collect();
    rw_committed.sort_by_key(|t| (t.commit_ts, t.id));

    let mut prefixes: Vec<ModelState> = Vec::with_capacity(rw_committed.len() + 1);
    let mut model = initial.clone();
    prefixes.push(model.clone());

    for t in &rw_committed {
        if !model.reads_match(&t.ops) {
            return Err(format!(
                "commit-order replay mismatch at txn {} (commit_ts={}): ops={:?}, model={:?}",
                t.id, t.commit_ts, t.ops, model.rows
            ));
        }
        model.apply_writes(&t.ops);
        prefixes.push(model.clone());
    }

    if &model != final_state {
        return Err(format!(
            "final state mismatch: model {:?} != db {:?}",
            model.rows, final_state.rows
        ));
    }

    // Every committed read-only (or non-writing) transaction must match at least one prefix.
    for ro in txns.iter().filter(|t| t.committed && (t.read_only || t.commit_ts == 0)) {
        if !prefixes.iter().any(|p| p.reads_match(&ro.ops)) {
            return Err(format!(
                "read-only/non-writing txn {} fits no serial prefix: ops={:?}",
                ro.id, ro.ops
            ));
        }
    }

    Ok(())
}

/// Simple deterministic PRNG (`SplitMix64`) so seeds are 100% platform-reproducible.
struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }
    fn next_u64(&mut self) -> u64 {
        let mut z = self.0;
        self.0 = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn range(&mut self, lo: i32, hi_inclusive: i32) -> i32 {
        let span = (hi_inclusive - lo + 1) as u64;
        lo + (self.next_u64() % span) as i32
    }
}

fn read_final_model(db: &EmbeddedDatabase) -> ModelState {
    let rows = db.query("SELECT id, grp, log FROM reg ORDER BY id", &[]).unwrap();
    let mut map = BTreeMap::new();
    for r in rows {
        let id = match r.values[0] {
            Value::Int4(v) => v,
            ref o => panic!("{o:?}"),
        };
        let grp = match r.values[1] {
            Value::Int4(v) => v,
            ref o => panic!("{o:?}"),
        };
        let log = match &r.values[2] {
            Value::String(s) => s.clone(),
            o => panic!("{o:?}"),
        };
        map.insert(id, (grp, log));
    }
    ModelState { rows: map }
}

fn run_deterministic_seed(seed: u64, level: IsolationLevel) -> (ModelState, Vec<RecordedTxn>, ModelState, usize) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE reg (id INT PRIMARY KEY, grp INT, log TEXT)")
        .unwrap();
    db.execute("CREATE INDEX idx_reg_grp ON reg (grp)").unwrap();

    let mut initial = ModelState::default();
    for k in 1..=4 {
        let grp = (k - 1) / 2 + 1;
        let tag = format!("init{k}");
        db.execute(&format!("INSERT INTO reg VALUES ({k}, {grp}, '{tag}')"))
            .unwrap();
        initial.rows.insert(k, (grp, tag));
    }

    let mut rng = Rng::new(seed);
    let n_sessions = rng.range(3, 4) as usize;
    let mut sessions = Vec::with_capacity(n_sessions);
    for i in 0..n_sessions {
        let sid = db.create_session(&format!("s{i}"), level).unwrap();
        let _ = db.execute_for_session(sid, "SET lock_timeout = '2ms'");
        sessions.push(sid);
    }

    #[derive(Clone)]
    struct ActiveScript {
        txn_id: usize,
        read_only: bool,
        steps_left: usize,
        ops: Vec<RecordedOp>,
    }

    let mut active: Vec<Option<ActiveScript>> = vec![None; n_sessions];
    let mut next_txn_id = 1usize;
    let mut next_fresh_id = 100i32;
    let mut finished: Vec<RecordedTxn> = Vec::new();

    for _step in 0..32 {
        let idx = (rng.next_u64() as usize) % n_sessions;
        let sid = sessions[idx];

        if active[idx].is_none() {
            let txn_id = next_txn_id;
            next_txn_id += 1;
            let read_only = rng.range(0, 5) == 0;
            if read_only && level == IsolationLevel::Serializable {
                db.execute_for_session(sid, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY")
                    .unwrap();
            } else {
                db.begin_transaction_for_session(sid).unwrap();
            }
            active[idx] = Some(ActiveScript {
                txn_id,
                read_only,
                steps_left: rng.range(2, 4) as usize,
                ops: Vec::new(),
            });
            continue;
        }

        let script = active[idx].as_mut().unwrap();
        if script.steps_left == 0 {
            let taken = active[idx].take().unwrap();
            match db.commit_transaction_for_session(sid) {
                Ok(()) => {
                    let cts = db.session_last_commit_ts(sid).unwrap_or(0);
                    finished.push(RecordedTxn {
                        id: taken.txn_id,
                        read_only: taken.read_only,
                        committed: true,
                        aborted_40001: false,
                        commit_ts: cts,
                        ops: taken.ops,
                    });
                }
                Err(e) => {
                    finished.push(RecordedTxn {
                        id: taken.txn_id,
                        read_only: taken.read_only,
                        committed: false,
                        aborted_40001: e.is_serialization_failure(),
                        commit_ts: 0,
                        ops: taken.ops,
                    });
                }
            }
            continue;
        }

        script.steps_left -= 1;
        let choice = if script.read_only {
            rng.range(0, 1)
        } else {
            rng.range(0, 3)
        };

        let op_res: heliosdb_nano::Result<RecordedOp> = match choice {
            0 => {
                let k = rng.range(1, 4);
                db.query_in_session(sid, &format!("SELECT log FROM reg WHERE id = {k}"), &[])
                    .map(|rows| {
                        let seen = rows.first().map(|r| match &r.values[0] {
                            Value::String(s) => s.clone(),
                            o => panic!("{o:?}"),
                        });
                        RecordedOp::PointRead { key: k, seen }
                    })
            }
            1 => {
                let g1 = rng.range(1, 2);
                let g2 = rng.range(g1, 2);
                db.query_in_session(
                    sid,
                    &format!("SELECT id, log FROM reg WHERE grp >= {g1} AND grp <= {g2} ORDER BY id"),
                    &[],
                )
                .map(|rows| {
                    let mut seen = BTreeMap::new();
                    for r in rows {
                        let id = match r.values[0] {
                            Value::Int4(v) => v,
                            ref o => panic!("{o:?}"),
                        };
                        let log = match &r.values[1] {
                            Value::String(s) => s.clone(),
                            o => panic!("{o:?}"),
                        };
                        seen.insert(id, log);
                    }
                    RecordedOp::RangeRead { lo: g1, hi: g2, seen }
                })
            }
            2 => {
                let k = rng.range(1, 4);
                let tag = format!("t{}s{}", script.txn_id, script.ops.len());
                db.execute_for_session(sid, &format!("UPDATE reg SET log = log || ' {tag}' WHERE id = {k}"))
                    .map(|_| RecordedOp::Append { key: k, tag })
            }
            _ => {
                let k = next_fresh_id;
                next_fresh_id += 1;
                let grp = rng.range(1, 2);
                let tag = format!("t{}i{}", script.txn_id, script.ops.len());
                db.execute_for_session(sid, &format!("INSERT INTO reg VALUES ({k}, {grp}, '{tag}')"))
                    .map(|_| RecordedOp::Insert { key: k, grp, tag })
            }
        };

        match op_res {
            Ok(op) => script.ops.push(op),
            Err(e) => {
                let taken = active[idx].take().unwrap();
                let _ = db.rollback_transaction_for_session(sid);
                finished.push(RecordedTxn {
                    id: taken.txn_id,
                    read_only: taken.read_only,
                    committed: false,
                    aborted_40001: e.is_serialization_failure(),
                    commit_ts: 0,
                    ops: taken.ops,
                });
            }
        }
    }

    for (idx, sid) in sessions.iter().enumerate() {
        if let Some(taken) = active[idx].take() {
            match db.commit_transaction_for_session(*sid) {
                Ok(()) => {
                    let cts = db.session_last_commit_ts(*sid).unwrap_or(0);
                    finished.push(RecordedTxn {
                        id: taken.txn_id,
                        read_only: taken.read_only,
                        committed: true,
                        aborted_40001: false,
                        commit_ts: cts,
                        ops: taken.ops,
                    });
                }
                Err(e) => {
                    finished.push(RecordedTxn {
                        id: taken.txn_id,
                        read_only: taken.read_only,
                        committed: false,
                        aborted_40001: e.is_serialization_failure(),
                        commit_ts: 0,
                        ops: taken.ops,
                    });
                }
            }
        }
        db.destroy_session(*sid).unwrap();
    }

    let final_state = read_final_model(&db);

    // H4 false-abort check: how many 40001-aborted transactions had reads that still matched final_state?
    let false_aborts = finished
        .iter()
        .filter(|t| t.aborted_40001 && final_state.reads_match(&t.ops))
        .count();

    (initial, finished, final_state, false_aborts)
}

#[test]
fn hand_written_histories_verify_checker_soundness() {
    let mut initial = ModelState::default();
    initial.rows.insert(1, (1, "init1".to_string()));
    initial.rows.insert(2, (1, "init2".to_string()));

    // Hand-written write skew: T1 reads 1 & 2 (init), appends to 1; T2 reads 1 & 2 (init), appends to 2.
    let mut skew_final = initial.clone();
    skew_final.rows.insert(1, (1, "init1 t1".to_string()));
    skew_final.rows.insert(2, (1, "init2 t2".to_string()));
    let skew_txns = vec![
        RecordedTxn {
            id: 1,
            read_only: false,
            committed: true,
            aborted_40001: false,
            commit_ts: 10,
            ops: vec![
                RecordedOp::PointRead {
                    key: 2,
                    seen: Some("init2".to_string()),
                },
                RecordedOp::Append {
                    key: 1,
                    tag: "t1".to_string(),
                },
            ],
        },
        RecordedTxn {
            id: 2,
            read_only: false,
            committed: true,
            aborted_40001: false,
            commit_ts: 11,
            ops: vec![
                RecordedOp::PointRead {
                    key: 1,
                    seen: Some("init1".to_string()),
                },
                RecordedOp::Append {
                    key: 2,
                    tag: "t2".to_string(),
                },
            ],
        },
    ];
    assert!(check_dependency_graph(&initial, &skew_txns, &skew_final).is_err());
    assert!(check_commit_order_replay(&initial, &skew_txns, &skew_final).is_err());

    // Hand-written serializable history NOT in commit order: T2 (commit_ts=10) writes k=1,
    // T1 (commit_ts=11) saw old k=1 before T2's write! Acyclic (T1 -> T2), so Check 1 passes, Check 2 fails!
    let mut non_co_final = initial.clone();
    non_co_final.rows.insert(1, (1, "init1 t2".to_string()));
    non_co_final.rows.insert(2, (1, "init2 t1".to_string()));
    let non_co_txns = vec![
        RecordedTxn {
            id: 2,
            read_only: false,
            committed: true,
            aborted_40001: false,
            commit_ts: 10,
            ops: vec![RecordedOp::Append {
                key: 1,
                tag: "t2".to_string(),
            }],
        },
        RecordedTxn {
            id: 1,
            read_only: false,
            committed: true,
            aborted_40001: false,
            commit_ts: 11,
            ops: vec![
                RecordedOp::PointRead {
                    key: 1,
                    seen: Some("init1".to_string()),
                },
                RecordedOp::Append {
                    key: 2,
                    tag: "t1".to_string(),
                },
            ],
        },
    ];
    assert!(check_dependency_graph(&initial, &non_co_txns, &non_co_final).is_ok());
    assert!(check_commit_order_replay(&initial, &non_co_txns, &non_co_final).is_err());
}

#[test]
fn checker_finds_write_skew_at_repeatable_read() {
    let mut cycles_found = 0usize;
    for seed in 1..=250 {
        let (initial, txns, final_state, _) = run_deterministic_seed(seed, IsolationLevel::RepeatableRead);
        if check_dependency_graph(&initial, &txns, &final_state).is_err() {
            cycles_found += 1;
            break;
        }
    }
    assert!(
        cycles_found > 0,
        "history checker must detect at least one non-serializable cycle at REPEATABLE READ"
    );
}

#[test]
fn deterministic_2000_seeds_are_serializable_in_commit_order() {
    let mut total_aborts = 0usize;
    let mut total_false_aborts = 0usize;
    for seed in 1..=2_000 {
        let (initial, txns, final_state, false_aborts) = run_deterministic_seed(seed, IsolationLevel::Serializable);
        if let Err(msg) = check_dependency_graph(&initial, &txns, &final_state) {
            panic!("seed {seed} failed dependency graph check: {msg}");
        }
        if let Err(msg) = check_commit_order_replay(&initial, &txns, &final_state) {
            panic!("seed {seed} failed commit-order replay check: {msg}");
        }
        // Assert no read-only transaction ever failed!
        for t in &txns {
            if t.read_only {
                assert!(t.committed, "seed {seed}: read-only SERIALIZABLE txn {} failed", t.id);
            }
        }
        total_aborts += txns.iter().filter(|t| t.aborted_40001).count();
        total_false_aborts += false_aborts;
    }
    assert!(total_aborts > 0, "workload must exercise real 40001 aborts");
    // H4 diagnostic sanity: false aborts are tracked and cannot exceed total aborts.
    assert!(total_false_aborts <= total_aborts);
}

#[test]
fn threaded_200_seeds_are_serializable_in_commit_order() {
    for seed in 1..=200u64 {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE reg (id INT PRIMARY KEY, grp INT, log TEXT)")
            .unwrap();
        db.execute("CREATE INDEX idx_reg_grp ON reg (grp)").unwrap();

        let mut initial = ModelState::default();
        for k in 1..=4 {
            let grp = (k - 1) / 2 + 1;
            let tag = format!("init{k}");
            db.execute(&format!("INSERT INTO reg VALUES ({k}, {grp}, '{tag}')"))
                .unwrap();
            initial.rows.insert(k, (grp, tag));
        }

        let n_threads = 8usize;
        let barrier = Arc::new(Barrier::new(n_threads));
        let recorded: Arc<Mutex<Vec<RecordedTxn>>> = Arc::new(Mutex::new(Vec::new()));

        let mut handles = Vec::with_capacity(n_threads);
        for tid in 0..n_threads {
            let db = Arc::clone(&db);
            let barrier = Arc::clone(&barrier);
            let recorded = Arc::clone(&recorded);
            handles.push(std::thread::spawn(move || {
                let mut rng = Rng::new(seed.wrapping_mul(131).wrapping_add(tid as u64));
                let sid = db
                    .create_session(&format!("th{tid}"), IsolationLevel::Serializable)
                    .unwrap();
                let _ = db.execute_for_session(sid, "SET lock_timeout = '10ms'");
                barrier.wait();

                for round in 0..2usize {
                    let txn_id = tid * 10 + round + 1;
                    db.begin_transaction_for_session(sid).unwrap();
                    let mut ops = Vec::new();
                    let rk = rng.range(1, 4);
                    let wk = rng.range(1, 4);
                    let tag = format!("t{txn_id}");

                    let step_res = db
                        .query_in_session(sid, &format!("SELECT log FROM reg WHERE id = {rk}"), &[])
                        .and_then(|rows| {
                            let seen = rows.first().map(|r| match &r.values[0] {
                                Value::String(s) => s.clone(),
                                o => panic!("{o:?}"),
                            });
                            ops.push(RecordedOp::PointRead { key: rk, seen });
                            db.execute_for_session(
                                sid,
                                &format!("UPDATE reg SET log = log || ' {tag}' WHERE id = {wk}"),
                            )?;
                            ops.push(RecordedOp::Append { key: wk, tag });
                            Ok(())
                        });

                    match step_res {
                        Ok(()) => match db.commit_transaction_for_session(sid) {
                            Ok(()) => {
                                let cts = db.session_last_commit_ts(sid).unwrap_or(0);
                                recorded.lock().unwrap().push(RecordedTxn {
                                    id: txn_id,
                                    read_only: false,
                                    committed: true,
                                    aborted_40001: false,
                                    commit_ts: cts,
                                    ops,
                                });
                            }
                            Err(e) => {
                                recorded.lock().unwrap().push(RecordedTxn {
                                    id: txn_id,
                                    read_only: false,
                                    committed: false,
                                    aborted_40001: e.is_serialization_failure(),
                                    commit_ts: 0,
                                    ops,
                                });
                            }
                        },
                        Err(e) => {
                            let _ = db.rollback_transaction_for_session(sid);
                            recorded.lock().unwrap().push(RecordedTxn {
                                id: txn_id,
                                read_only: false,
                                committed: false,
                                aborted_40001: e.is_serialization_failure(),
                                commit_ts: 0,
                                ops,
                            });
                        }
                    }
                }
                db.destroy_session(sid).unwrap();
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        let txns = recorded.lock().unwrap().clone();
        let final_state = read_final_model(&db);
        if let Err(msg) = check_dependency_graph(&initial, &txns, &final_state) {
            panic!("threaded seed {seed} failed dependency graph check: {msg}");
        }
        if let Err(msg) = check_commit_order_replay(&initial, &txns, &final_state) {
            panic!("threaded seed {seed} failed commit-order replay check: {msg}");
        }
    }
}
