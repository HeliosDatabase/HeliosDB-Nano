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
CARGO_CMD="${CARGO_CMD:-${CARGO:-cargo}}"

usage() {
    sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'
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
