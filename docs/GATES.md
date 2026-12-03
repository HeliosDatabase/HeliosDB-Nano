# Quality gates — what each one is for

Every gate below exists because it catches a class of defect the others miss. Each entry
gives the exact invocation, the defect class it catches, when to run it, and a **real
capture** from this repo's history proving why it earns its slot. Written for anyone
(human or agent session) landing changes in this repo; the mandatory list lives in
`CLAUDE.md` ("Quality Gates") — this file explains the *why*.

## Operational ground rules (shared host)

This host runs production-like services and once livelocked for 16h under a runaway
benchmark (38 GiB RSS — `sprint/status/incident-2026-07-08.md`). Therefore every heavy
cargo op (build / test run / clippy / benchmark):

```bash
flock /home/gpc/HDB/sprint/coordination/build.lock \
  systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0 -- <cmd>
```

- **One heavy op at a time, fleet-wide.** The flock serializes across the five product
  sessions; the bounded scope means a runaway dies alone.
- **Load-gate timing-sensitive runs**: wait for `load1 < 6` before pg35/bench-engines
  (a 300-iter run under load 27 is noise, not data).
- **Never build in a tree another task owns.** A background task that checks out /
  builds a tree owns it; foreground git ops against it corrupt both (capture: a
  cherry-pick landed on a detached HEAD mid-task and contaminated the task's verdict,
  2026-07-16).
- **No hardcoded test ports.** `heliosdb-lite-ca` permanently maps 15432-15433; the SSL
  suite hung a gate for 66 minutes at 0 CPU connecting to it (capture below). Use an
  ephemeral probe (`TcpListener::bind("127.0.0.1:0")`) + a negotiation timeout.
- Exact-PID kills only, never pattern-match `pkill` (other live heliosdb processes).

## CI coverage (as of v4.22.0)

`.github/workflows/tests.yml` closes the gap this document previously recorded as
"the integration suite has zero CI execution". Three tiers:

| Job | Trigger | Blocking | What it runs |
|---|---|---|---|
| `integration-smoke` | every PR + push to main | yes | `--lib` plus 16 curated integration targets covering the defect classes this project has actually shipped |
| `integration-full` | nightly, `v*` tags, manual | yes for a tag | the whole `tests/` suite, sharded 6 ways |
| `feature-gated-compile` | every PR | yes | `cargo build --features internal-tests --tests` — compile only |

**Why it was not done sooner, and what makes it possible.** `cargo test --tests`
builds every file in `tests/` as its own target (272 files; there are no `[[test]]`
entries in `Cargo.toml`), and the debug binaries total ~67 GiB. A GitHub-hosted
standard runner has ~14 GB of usable disk, so a single-job full run cannot
physically fit. `CARGO_PROFILE_TEST_DEBUG=0` is set in the workflow env only —
measured, ~74% of each test binary is DWARF — which takes the set to ~21 GiB, and
the full run is sharded on top of that. Local `cargo test` keeps its debug info.

**Cost.** The repository is public, so GitHub-hosted standard runners are free with
unlimited minutes. The cost of this workflow is wall-clock and maintenance, not
spend.

**What it does and does not buy — read this before relying on it.** It does NOT
mean CI would have caught the defects found in the 2026-08 campaign: the regression
suites for the encryption hole, the vanishing indexes and the MERGE BRANCH no-op
were new files shipped *with* their fixes, and no CI can catch a defect nobody wrote
a test for. What it buys is that the ~5,200 tests which now exist can no longer rot
unobserved — which is precisely what happened to the `internal-tests` feature, whose
15 files stopped compiling for months with nothing to notice.

**The empty-suite check is a hard failure.** Every tier greps its own log for
`test result: ok. 0 passed; 0 failed; 0 ignored` and fails the job. §3b explains
why: a suite that ran nothing reports success, and that is how the `internal-tests`
rot stayed invisible.

## Supported compiler checks

The default build requires Rust 1.88 or newer. The optional `code-embed`
feature requires Rust 1.92 or newer: fastembed 7.5 pins ort/ort-sys 2.0.0-rc.15.
`rust-toolchain.toml` keeps development and the full regression matrix on stable;
`.github/workflows/tests.yml` also checks the two minimum compilers on every PR:

```bash
cargo +1.88.0 check --locked --lib --bins
cargo +1.92.0 check --locked --lib --bins --features code-embed
```

On this shared host, run these under the same fleet build lock and memory scope
as every other Cargo gate. These are compile checks; all runtime, feature,
security and performance gates below remain required. Keep the security-patched
lockfile: pinning `time` to 0.3.45 to compile on Rust 1.85 would reintroduce
RUSTSEC-2026-0009 (patched in 0.3.47, whose minimum is Rust 1.88).

## The gates

### 1. `cargo test --lib` — the cheapest signal
~2,000 unit tests, ~1 min runtime after build. Run FIRST after any change; it catches
compile breaks, borrow/lifetime slips, and in-crate contract drift before you spend an
hour on the integration suite.
**Capture:** the TRUNCATE contract unification (2026-07-16) — the lib test
`test_truncate_returns_zero` had drifted to assert the row count *under its
zero-asserting name*, directly contradicting the integration suite. Only running both
tiers exposed that the two contracts could never both pass.

### 2. Targeted integration suites — fast per-area confidence
`cargo test --test <suite> [--test <suite>…]` for the areas your diff touches. Seconds
to minutes; run between every increment. Map: touched `scan.rs`/optimizer →
`fast_path_eligibility_tests`, `parameterized_query_tests`; RLS/tenancy →
`multi_tenancy_integration`; branching → `branch_data_isolation_test`,
`branch_storage_test`; COPY → `fk_validation_modes` + `tests/protocol_tests` (psycopg);
catalog/wire → `information_schema_completion` + psycopg suite.
**Capture:** W1.3's new branch-switch test failed in the targeted run and unearthed TWO
pre-existing wrong-data bugs (SQL caches surviving `USE BRANCH`; row-cache cross-branch
poisoning) — neither reachable by unit tests.

### 3. Full integration suite — ALWAYS `--no-fail-fast`
```bash
cargo test --tests --no-fail-fast -- --skip lock_management
```
(the skip is a documented pre-existing flake on constrained runners — never add new ones
without written justification in the commit message. The second one, `ha_tests::streaming_tests`,
went with the native v3 replication channel in spec P2.1; `ha_integration` now runs a
physical pair and is not skipped).
**Why `--no-fail-fast` is load-bearing:** cargo stops scheduling test binaries after the
first failing TARGET. On 2026-07-16, run 1 died at `f…` and run 2 at `i…` — suites `j…z`
had NEVER RUN until the `--no-fail-fast` pass, which then surfaced four more findings in
one sweep. Without the flag you don't have a full-suite result; you have a prefix.
**Capture:** that first complete run: 239 suites / 4461 passed / 5 findings — a hung SSL
test (port squat), a hollowed `/tmp` fixture, a sequences test-parallelism race, a real
planner ORDER-BY-over-GROUP-BY bug, and the TRUNCATE contract split. None were caused by
the change under test; all had been invisible because **the integration suite has zero
CI execution** (an open infrastructure gap — budget triage time for pre-existing rot on
every first full run).

### 3b. The empty-suite check — a green line that ran nothing

A suite reporting `test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered
out` is an **empty test binary**. It scrolls past as `ok`, contributes 0 to the totals, and
is indistinguishable from a suite that does not exist. Grep every full-suite log for it:

```bash
awk '/^     Running/{s=$2} /^test result: ok\. 0 passed; 0 failed; 0 ignored/{print "EMPTY:", s}' full.log
```

**As of 2026-08-17, 49 of the files in `tests/` run zero tests under the default command.**
Most are legitimately opt-in and expected: `code-graph` (16), `mcp-endpoint` (6),
`graph-rag` (6), four more gated on `cfg(all(...))` combinations of those, plus
`legacy-network` and `code-embed`. Note the compound gates — a naive grep for
`#![cfg(feature = "x")]` misses `#![cfg(all(feature = "x", feature = "y"))]`, and misses
feature names containing underscores. Concretely, running the MCP suites with
`--features mcp-endpoint` alone executes only mcp_auth, mcp_axum_routes, mcp_conformance,
mcp_introspection and mcp_new_tools; `mcp_auto_register` also needs `code-graph`, and
`mcp_followups`, `mcp_progress`, `mcp_progress_http` also need `graph-rag` — those four report
`0 passed` under the plain feature and that is expected, not a gate failure (first executed in a
gate on 2026-09-06).

**The one that is not opt-in: `internal-tests`.** 16 files, 232 `#[test]` functions —
all time-travel/`AS OF`, encryption, materialized-view, branch-merge, protocol-integration
and REPL-tenant coverage. `internal-tests = []` (Cargo.toml) is not a default feature, so
the default command never executes those tests. **Status (updated 2026-09-05):** the
suite compiles again and is a mandatory tier of the local ten-check gate. Last green run,
2026-09-04 on the v4.30.0 gate: 5553 passed / 0 failed across 283 suites, the 16 gated
files contributing 232 / 0; the only `EMPTY:` lines were the expected `code-graph` opt-ins.
CI still only compiles it (`feature-gated-compile`); executing it remains a local duty.

```bash
cargo test --features internal-tests --tests --no-fail-fast -- --skip lock_management
```

Four targets are gated on `vector-persist` as well (`persistent_mv_atomicity`,
`vector_create_cleanup`, `vector_create_retry`, `vector_row_overlay_recovery`) and report
`0 passed` under the command above. They run with both features, locally and in the
`internal-tests-execute` CI job (first executed in a gate on 2026-11-16: 22 passed / 0 failed):

```bash
cargo test --features "internal-tests vector-persist" --no-fail-fast \
  $(grep -lE '^#!\[cfg\(.*vector-persist' tests/*.rs | sed 's|^tests/|--test |; s|\.rs$||')
```

**History, kept because it is the point of §3b:** as of 2026-08-17 this suite had never run
in any gate and did not even build — `cargo build --features internal-tests --tests` failed
with `E0063` missing-field errors in struct literals whose structs gained fields in 2026-02
and 2026-04. Six months of unobserved rot, invisible precisely because a feature-gated file
reports `ok. 0 passed` under the default command.

**Capture:** found 2026-08-16 while gating the RLS projection fix. That change altered
`handle_filtered_scan`'s `AS OF` handling, so a time-travel stage was added to the gate
specifically to cover it. The stage reported five suites `ok` — while executing zero
tests. Without the empty-suite check the change would have shipped with the coverage it
was gated on being imaginary. Two further files (`explain_tests.rs`,
`week6_visual_realtime_tests.rs`) turned out to be gated on features that were never
declared in `Cargo.toml` at all — permanently unbuildable, each holding a single
`assert!(true)` — and were deleted.

### 4. `cargo test --doc` — release CI parity
Doc tests are a release-gate in CI; a broken example blocks the tag. Cheap; run with the
full suite.

### 5. `cargo fmt --all -- --check` — changed-files standard
The repo carries pre-existing repo-wide drift (and `cargo fmt --all` touches ~26
unrelated files, some owned by other sessions' in-flight work). The enforceable local
standard: **your changed files are fmt-clean; you don't reformat files you didn't
change** (it invites cross-session merge conflicts).

### 6. `cargo clippy --all-targets -- -D warnings` — new-findings-only, with a trap
**Trap:** Nano inherited HeliosDB-Lite's strict lint profile in the *tracked*
`.cargo/config.toml` (unwrap_used, indexing_slicing, pedantic, nursery — since the fork
commit `eef110c`). Locally this makes the naive invocation report ~88 pre-existing error
kinds / ~1,767 sites AT ANY COMMIT. CI masks it because an exported `RUSTFLAGS` env
overrides config-file rustflags. Owner decision pending (adopt or remove).
**The workable gate:** set-diff your tree against the merge base under the identical
environment — zero NEW findings passes:
```bash
git stash && cargo clippy --all-targets -- -D warnings 2>&1 | grep '^error' | sort | uniq -c > /tmp/base.txt
git stash pop && cargo clippy --all-targets -- -D warnings 2>&1 | grep '^error' | sort | uniq -c > /tmp/mine.txt
diff /tmp/base.txt /tmp/mine.txt
```
**Capture:** Wave 1 shipped with a net −1 finding vs baseline under a profile far
stricter than the operative gate.

### 7. pg35 benchmark — the regression net that unit tests are not
35 SQL categories vs live PostgreSQL, 300 iterations (the 20-iter default is too noisy
for decisions), load-gated, PG 18.4 container:
```bash
docker run -d --name pg_bench_nano -e POSTGRES_USER=bench -e POSTGRES_PASSWORD=benchpass \
  -e POSTGRES_DB=benchdb -p 25433:5432 postgres:18.4-bookworm
benches/public/release_bench.sh <previous-release-rev>   # pg35 A/B + wire UPDATE A/B
benches/public/pg35_run.py out old=<tree> new=<tree>     # pg35 alone
```
The harness is strict since 4.42.0 (exactly 300 iterations, result checks, a build
receipt and a reference preflight), so the bare `cargo test --test pg35_benchmark`
no longer starts; `pg35_run.py` produces what it requires.
Compare category-by-category against the last recorded table
(`docs/benchmarks/PG35_BENCHMARK.md` + the status file's A/B history). Any category
regression ⇒ the offending commit is fixed or reverted before the next lands.
**Capture (the reason this gate is non-negotiable):** commit `10862ed` wired
normalization ahead of the raw result cache. Every unit test stayed green. pg35 showed
stable-text LIKE at **4.54 ms vs the 9.84 µs baseline — a 460× regression** — fixed the
same day in `6957cd4`. Run it after every perf-touching task.

### 8. `bench-engines.sh` with `PROTOCOLS` — measure the path drivers actually use
```bash
PROTOCOLS="simple extended prepared" DUR=8 CLIENTS="1 8 16 32 64" \
  ./docs/benchmarks/bench-engines.sh <ver:binary> [<ver:binary>…]
```
pgbench point-read TPS per query protocol, multi-binary A/B in one run.
**Capture:** until 2026-07-16 the harness only ever drove *simple* protocol — which is
why the extended/prepared path's global-mutex serialization (every parameterized read
took `current_transaction.lock()`) was invisible in every prior benchmark while being
the path every production driver uses. A gate can only catch what it measures; when a
workload class matters, add a cell for it.

### 9. `benches/public/ci_perf_smoke.sh` — the cliff-catcher
Fails if any workload is >2.5× slower than `benches/public/ci_baseline.json`
(N=1000/M=200 — keep these caps on this host). It catches cliffs, not drift; the <3%
cumulative-degradation budget is enforced via pg35/bench-engines A/Bs.

### 10. Interface coverage — no orphan features, no magic numbers
Every new function/feature must be reachable through a user-facing interface (CLI /
config / SQL / HTTP / wire) and tunable — new thresholds become config parameters
(`config.example.toml` style), not hardcoded constants. Review question at commit time:
"how would a user turn this off / tune this / observe this?"

### 11. Adversarial review (agent campaigns) — before any gate runs
Implementation by one agent, then two independent reviewers (correctness-adversarial +
compile/type), then a fix pass on blockers/majors. Cheap relative to a gate cycle.
**Capture:** the W1.4 reviewer caught out-of-range `$n` conjuncts being silently dropped
— unfiltered rows instead of an error — before anything compiled. The class (silent
wrong results) is precisely what test suites miss when nobody thought to write the test.

### 12. SQL Logic Test — the correctness score, with a floor
`tests/slt_runner.rs` reads the public SQL Logic Test corpus as published (records,
`skipif` / `onlyif`, `hash-threshold`, `rowsort` / `valuesort`, labels) and runs it through
the embedded API, the PostgreSQL wire and the MySQL wire. The ordinary suite runs the
small corpus in `tests/fixtures/slt/` through all three interfaces against
`tests/fixtures/slt/baseline.json`; the public corpus is a separate run because it is
1.1 GB and is not in the repository:

```bash
scripts/slt_fetch_corpus.sh            # pinned revision, checked against a pinned digest
scripts/slt_run.sh embedded pgwire mysqlwire
```

It writes `docs/correctness/sqllogictest.md` and one JSON document per interface, and
fails when a corpus directory passes fewer records than
`docs/correctness/sqllogictest_baseline.json` holds (`SLT_BASELINE=update` raises the
floor; it never lowers it). Each script runs in its own process with a time limit per
record, so a record that hangs or kills the process costs one record and is listed on the
page. The corpus is never edited to make a record pass. Defect class: a query that
returns the wrong rows without an error, which no feature test looks for.

### 13. Crash torture — acknowledged means durable, a statement is all or nothing
`tests/crash_torture.rs` runs a seeded workload in a worker process, kills it with
SIGKILL (by itself at a named point of an operation, or from outside at a seeded moment),
reopens the database in a fresh process and compares it with a model: every acknowledged
operation present, the operation in flight wholly present or wholly absent, the sum of
balances unchanged, index lookups equal to full reads, the foreign key enforced, no
generated id reused, the branch and the time-travel read of the opening state still
answering. A fixed seed list runs in the ordinary suite; three deliberate faults in the
worker prove the checker fails when it should. The long run:

```bash
scripts/crash_torture_run.sh 2000 1 3600     # iterations, first seed, time budget in seconds
```

writes `docs/correctness/crash-recovery.md`. A failing seed is replayed with
`CRASH_TORTURE_SEED=<seed> scripts/crash_torture_run.sh 1`. Limit: a process crash. The
operating system stays up, so this does not test power loss.

### 14. Feature truth — nothing accepted and then ignored
`tests/feature_truth_{config,cli,repl,rest}.rs` enumerate what the product accepts (the
keys of the configuration, every flag in `--help`, the shell's command registry, the
routes in `src/api/routes/`) and compare it with the lists in `tests/feature_truth/`. A new
key, flag, command or route fails the test until a test sets it or it is listed as a
known gap with its owner; a listed gap that was closed fails the test until its line is
removed. Defect class: an option that parses, is documented, and does nothing.

### 15. Locked PG-wire performance gates (`scripts/perf_gate.sh`, Track 8D)
`tests/pgwire_perf_gates.rs` drives a real `PgServer` (`127.0.0.1:0`, `max_connections = 128`,
`runtime_offload::enable_for_server()`, `memory_only = false` unless configured) from a
separate multi-thread Tokio client runtime via `tokio-postgres`, and writes a structured JSON
receipt evaluated by `benches/public/perf_gate_check.py`:

```bash
scripts/perf_gate.sh --protocol pgwire --tier ci      # CI smoke (~1.5s/cell, 20k/100k rows, 30 pg35 iters)
scripts/perf_gate.sh --protocol pgwire --tier release # Release gate (~5s/cell, 100k/1M rows, 200 pg35 iters)
scripts/perf_gate.sh --protocol pgwire --tier release --pg-url "host=127.0.0.1 port=25433 user=bench password=benchpass dbname=benchdb"
scripts/perf_gate.sh --protocol pgwire --tier release --record-baseline
```

Three `pgwire` suites are covered (`--suite pgbench|pg35|1m_row|all`):
- **`pgbench`**: `pgbench_select_c1_qps`, `pgbench_select_c32_qps`, `raw_2stmt_rc_c1_tps`,
  `tpcb_5stmt_c32_sync_off_tps`, `tpcb_5stmt_c32_sync_on_tps`, `m12_mixed_80_20_c32_ops`
  with balance-conservation assertions.
- **`pg35`**: all 35 SQL categories over real PG-wire with per-iteration semantic assertions
  and overall `pg35_geomean_us` (`higher_is_better: false`).
- **`1m_row`**: `COPY FROM STDIN` (`copy_1m_rows_per_sec`), `CREATE INDEX`, and all 15
  canonical workloads (`point_pk_c1_qps`, `point_pk_c32_qps`, `raw_2stmt_rc_c1_tps`,
  `tpcb_5stmt_c32_sync_off_tps`, `tpcb_5stmt_c32_sync_on_tps`, `m12_mixed_80_20_c32_ops`,
  `m4_desc_secidx_limit20_qps`, `m5_range_topk_qps`, `smfi_high_card_hit_qps`,
  `smfi_high_card_miss_qps`, `smfi_low_card_null_range_qps`, `smfi_low_card_limit20_qps`,
  `smfi_low_card_count_star_qps`, `plpgsql_10k_loop_qps`).

`scripts/perf_gate.sh` also dispatches `--protocol embedded` (invoking
`benches/public/ci_perf_smoke.sh` and optionally `benches/public/pg35_run.py`) as well as the
modular `--protocol mysqlwire` and `--protocol sqlite` slots backed by
`benches/public/baselines/{mysqlwire,sqlite}_gate_manifest.json` (exit `0` by default or `2`
with `--strict-unimplemented`). Baselines live in
`benches/public/baselines/pgwire_{ci,release}_baseline.json` (`release` defaults: `min_ratio=0.85`
throughput, `max_latency_ratio=1.20` latency; `ci` defaults: `0.50` / `2.00`).

## Merge / release criteria

- One reviewable unit per commit on a wave branch; **wave gate** (suites + doc + clippy
  set-diff + pg35 + bench A/B + smoke) before merging the branch to main.
- Provenance discipline for gate failures: prove pre-existing vs introduced (run the
  exact failure at the merge base — a throwaway detached worktree keeps it clean:
  `git worktree add --detach /tmp/base <merge-base>`), then fix or file. Do not `#[ignore]`
  correctness bugs to get green.
- Merge ≠ push ≠ release: each is separately authorized. Release = tag → release CI →
  crates.io; the release gate flakes (dep-download / vector-index test) —
  `gh run rerun --failed`, never re-tag.
