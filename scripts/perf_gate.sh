#!/usr/bin/env bash
# Modular performance gate dispatcher (Track 8D).
#
# Usage:
#   scripts/perf_gate.sh [options]
#
# Options:
#   --protocol <pgwire|mysqlwire|sqlite|embedded>  (default: pgwire)
#   --suite <all|pgbench|pg35|1m_row>              (default: all)
#   --tier <ci|release>                            (default: ci)
#   --pg-url <connstr>                             (optional PG 18.4 reference DSN)
#   --out <dir>                                    (default: benches/public/results/perf_gate_<protocol>_<tier>_<ts>)
#   --record-baseline                              (update benches/public/baselines/<protocol>_<tier>_baseline.json)
#   --strict-unimplemented                         (exit 2 for unimplemented protocol slots)
#   --pro-user                                     (run default persistent PG18 pgbench parity & 60s gate)
#   --cargo <cmd>                                  (override cargo launcher; default: $CARGO_CMD or $CARGO or cargo)
#   -h, --help                                     (show this help)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

PROTOCOL="pgwire"
SUITE="all"
TIER="ci"
PG_URL=""
OUT_DIR=""
RECORD_BASELINE=0
STRICT_UNIMPLEMENTED=0
PRO_USER=0
CARGO_CMD="${CARGO_CMD:-${CARGO:-cargo}}"

usage() {
    sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
    case "$1" in
        --protocol)
            [ $# -ge 2 ] || { echo "ERROR: --protocol requires an argument" >&2; exit 2; }
            PROTOCOL="$2"; shift 2 ;;
        --suite)
            [ $# -ge 2 ] || { echo "ERROR: --suite requires an argument" >&2; exit 2; }
            SUITE="$2"; shift 2 ;;
        --tier)
            [ $# -ge 2 ] || { echo "ERROR: --tier requires an argument" >&2; exit 2; }
            TIER="$2"; shift 2 ;;
        --pg-url)
            [ $# -ge 2 ] || { echo "ERROR: --pg-url requires an argument" >&2; exit 2; }
            PG_URL="$2"; shift 2 ;;
        --out)
            [ $# -ge 2 ] || { echo "ERROR: --out requires an argument" >&2; exit 2; }
            OUT_DIR="$2"; shift 2 ;;
        --record-baseline)
            RECORD_BASELINE=1; shift ;;
        --strict-unimplemented)
            STRICT_UNIMPLEMENTED=1; shift ;;
        --pro-user)
            PRO_USER=1; shift ;;
        --cargo)
            [ $# -ge 2 ] || { echo "ERROR: --cargo requires an argument" >&2; exit 2; }
            CARGO_CMD="$2"; shift 2 ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "ERROR: unknown option: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

case "$TIER" in
    ci|release) ;;
    *) echo "ERROR: invalid --tier '$TIER' (expected ci|release)" >&2; exit 2 ;;
esac

case "$SUITE" in
    all|pgbench|pg35|1m_row) ;;
    *) echo "ERROR: invalid --suite '$SUITE' (expected all|pgbench|pg35|1m_row)" >&2; exit 2 ;;
esac

if [ -z "$OUT_DIR" ]; then
    TS="$(date -u +%Y%m%dT%H%M%SZ)"
    OUT_DIR="$ROOT/benches/public/results/perf_gate_${PROTOCOL}_${TIER}_${TS}"
fi
mkdir -p "$OUT_DIR"

read -r -a CARGO_ARR <<< "$CARGO_CMD"
if [ "${#CARGO_ARR[@]}" -eq 0 ]; then
    echo "ERROR: empty cargo command" >&2
    exit 2
fi

if [ "$PRO_USER" -eq 1 ]; then
    BIN="${HELIOS_BIN:-$ROOT/target/release/heliosdb-nano}"
    if [ ! -x "$BIN" ]; then
        echo "== building release heliosdb-nano for --pro-user =="
        (cd "$ROOT" && "${CARGO_ARR[@]}" build --release --locked --bin heliosdb-nano)
    fi

    DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/nano_pro_user_XXXXXX")"
    SRV_PID=""
    cleanup_pro_user() {
        if [ -n "$SRV_PID" ] && kill -0 "$SRV_PID" 2>/dev/null; then
            kill "$SRV_PID" 2>/dev/null || true
            wait "$SRV_PID" 2>/dev/null || true
        fi
        rm -rf "$DATA_DIR"
    }
    trap cleanup_pro_user EXIT INT TERM

    PORT="${HELIOS_PRO_USER_PORT:-$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')}"
    echo "== perf_gate --pro-user: starting default binary port=$PORT data=$DATA_DIR out=$OUT_DIR =="
    "$BIN" start --data-dir "$DATA_DIR" --port "$PORT" >"$OUT_DIR/server.log" 2>&1 &
    SRV_PID=$!

    pg_client() {
        docker run --rm --cpus=4 --memory=4g --network host \
            -e PGPASSWORD=postgres \
            postgres:18.4-bookworm "$@"
    }

    READY=0
    for _ in $(seq 1 60); do
        if ! kill -0 "$SRV_PID" 2>/dev/null; then
            echo "ERROR: heliosdb-nano exited prematurely; see $OUT_DIR/server.log" >&2
            tail -n 40 "$OUT_DIR/server.log" >&2 || true
            exit 1
        fi
        if pg_client psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -tAc "SELECT 1" >/dev/null 2>&1; then
            READY=1
            break
        fi
        sleep 0.25
    done
    [ "$READY" -eq 1 ] || { echo "ERROR: timed out waiting for Nano on $PORT" >&2; exit 1; }

    DURABLE_SHOW="$(pg_client psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -tAc "SHOW durable_commit;")"
    RC_SHOW="$(pg_client psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -tAc "SHOW result_cache;")"
    echo "Default server GUCs: durable_commit=$DURABLE_SHOW result_cache=$RC_SHOW"
    [ "$DURABLE_SHOW" = "on" ] || { echo "ERROR: expected SHOW durable_commit=on, got '$DURABLE_SHOW'" >&2; exit 1; }
    [ "$RC_SHOW" = "off" ] || { echo "ERROR: expected SHOW result_cache=off, got '$RC_SHOW'" >&2; exit 1; }

    echo "== pgbench -i -s 10 -F 90 + ANALYZE =="
    pg_client pgbench -i -s 10 -F 90 -h 127.0.0.1 -p "$PORT" -U postgres postgres | tee "$OUT_DIR/pgbench_init.log"
    pg_client psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -c "ANALYZE pgbench_accounts;" | tee "$OUT_DIR/analyze.log"

    run_bench() {
        local label="$1"
        shift
        echo "== pgbench [$label] =="
        pg_client pgbench "$@" -h 127.0.0.1 -p "$PORT" -U postgres postgres | tee "$OUT_DIR/pgbench_${label}.log"
    }

    run_bench simple_tpcb_c1   -M simple   -c 1  -j 1 -T 5
    run_bench simple_tpcb_c32  -M simple   -c 32 -j 4 -T 5
    run_bench simple_n_c32     -M simple   -N -c 32 -j 4 -T 5
    run_bench simple_s_c32     -M simple   -S -c 32 -j 4 -T 5
    run_bench prepared_tpcb_c1 -M prepared -c 1  -j 1 -T 5
    run_bench prepared_tpcb_c32 -M prepared -c 32 -j 4 -T 5
    run_bench prepared_n_c32   -M prepared -N -c 32 -j 4 -T 5
    run_bench prepared_s_c32   -M prepared -S -c 32 -j 4 -T 5

    echo "== Uncached M3 parity probes (result_cache=off) =="
    pg_client psql -h 127.0.0.1 -p "$PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 \
        -c "\timing on" \
        -c "SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts;" \
        -c "SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts;" \
        -c "SELECT SUM(abalance), COUNT(*) FROM pgbench_accounts WHERE aid BETWEEN 100001 AND 900000;" \
        | tee "$OUT_DIR/m3_probes.log"
    grep -q "1000000" "$OUT_DIR/m3_probes.log" || { echo "ERROR: M3 full count != 1000000" >&2; exit 1; }
    grep -q "800000" "$OUT_DIR/m3_probes.log" || { echo "ERROR: M3 range count != 800000" >&2; exit 1; }

    echo "== 60s sustained write gate (-M prepared -c 16 -j 4 -T 60 -P 1) =="
    run_bench prepared_60s_c16 -M prepared -c 16 -j 4 -T 60 -P 1

    python3 - "$OUT_DIR/pgbench_prepared_60s_c16.log" <<'PY'
import re, sys
text = open(sys.argv[1]).read()
m = re.search(r"number of failed transactions:\s*(\d+)", text)
failed = int(m.group(1)) if m else -1
assert failed == 0, f"Expected 0 failed transactions, parsed={failed}"
stalls = re.findall(r"progress:[^\n]*\b0\.0+\s+tps", text)
assert not stalls, f"Observed 0.0 tps compaction stalls: {stalls}"
proc = re.search(r"number of transactions actually processed:\s*(\d+)", text)
assert proc and int(proc.group(1)) > 0, "Zero transactions processed"
print(f"60s stability gate PASS: processed={proc.group(1)} failed={failed} stalls=0")
PY
    exit 0
fi

case "$PROTOCOL" in
    pgwire)
        RECEIPT="$OUT_DIR/pgwire_receipt.json"
        BASELINE="$ROOT/benches/public/baselines/pgwire_${TIER}_baseline.json"
        export HELIOS_PERF_SUITE="$SUITE"
        export HELIOS_PERF_TIER="$TIER"
        export HELIOS_PERF_OUT="$RECEIPT"
        if [ -n "$PG_URL" ]; then
            export HELIOS_PG_REF_URL="$PG_URL"
        else
            unset HELIOS_PG_REF_URL || true
        fi

        echo "== perf_gate: protocol=pgwire suite=$SUITE tier=$TIER out=$OUT_DIR =="
        (cd "$ROOT" && "${CARGO_ARR[@]}" test --release --test pgwire_perf_gates -- --ignored --nocapture) \
            | tee "$OUT_DIR/pgwire.log"

        if [ "$RECORD_BASELINE" -eq 1 ]; then
            python3 "$ROOT/benches/public/perf_gate_check.py" \
                --record --receipt "$RECEIPT" --baseline "$BASELINE"
        else
            python3 "$ROOT/benches/public/perf_gate_check.py" \
                --receipt "$RECEIPT" --baseline "$BASELINE"
        fi
        ;;

    embedded)
        echo "== perf_gate: protocol=embedded tier=$TIER out=$OUT_DIR =="
        (cd "$ROOT" && CARGO="$CARGO_CMD" "$ROOT/benches/public/ci_perf_smoke.sh") \
            | tee "$OUT_DIR/embedded_smoke.log"
        if [ "$TIER" = "release" ]; then
            if [ -n "$PG_URL" ]; then
                echo "== perf_gate: running embedded pg35_run.py against $PG_URL =="
                (cd "$ROOT" && PG35_CONNSTR="$PG_URL" CARGO="$CARGO_CMD" \
                    python3 "$ROOT/benches/public/pg35_run.py" "$OUT_DIR/pg35" "candidate=$ROOT") \
                    | tee "$OUT_DIR/embedded_pg35.log"
            else
                echo "NOTE: --tier release on --protocol embedded skipped pg35_run.py (pass --pg-url <connstr> to run it)."
            fi
        fi
        ;;

    mysqlwire|sqlite)
        MANIFEST="$ROOT/benches/public/baselines/${PROTOCOL}_gate_manifest.json"
        if [ ! -f "$MANIFEST" ]; then
            echo "ERROR: missing manifest $MANIFEST" >&2
            exit 1
        fi
        python3 - "$MANIFEST" "$PROTOCOL" <<'PY'
import json, sys
manifest_path, proto = sys.argv[1], sys.argv[2]
data = json.load(open(manifest_path))
print(f"== perf_gate: protocol={proto} status={data.get('status')} ==")
print(f"driver: {data.get('driver')}")
print(f"note:   {data.get('note')}")
print("planned target metrics:")
for item in data.get("target_metrics", []):
    direction = "higher_is_better" if item.get("higher_is_better", True) else "lower_is_better"
    print(f"  - {item['name']} ({item['suite']}, {item['unit']}, {direction})")
PY
        if [ "$STRICT_UNIMPLEMENTED" -eq 1 ]; then
            echo "ERROR: protocol '$PROTOCOL' is unimplemented and --strict-unimplemented was requested" >&2
            exit 2
        fi
        exit 0
        ;;

    *)
        echo "ERROR: unknown --protocol '$PROTOCOL' (expected pgwire|mysqlwire|sqlite|embedded)" >&2
        exit 2
        ;;
esac
