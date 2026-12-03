#!/usr/bin/env python3
"""Locked performance gate checker and baseline recorder (Track 8D).

Python 3 standard library only — no external dependencies.

Usage:
  perf_gate_check.py --receipt <receipt.json> --baseline <baseline.json>
  perf_gate_check.py --record --receipt <receipt.json> --baseline <baseline.json>
  perf_gate_check.py --self-test
"""

import argparse
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

TIER_DEFAULTS = {
    "ci": {"min_ratio": 0.50, "max_latency_ratio": 2.00},
    "release": {"min_ratio": 0.85, "max_latency_ratio": 1.20},
}


def _git_commit(root: Path) -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=5,
        )
        commit = out.stdout.strip() or "unknown"
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=root,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
        return commit + ("-dirty" if dirty else "")
    except Exception:
        return "unknown"


def evaluate_gate(
    receipt: dict,
    baseline: dict,
    require_locked: bool = False,
) -> tuple[int, list[str], list[str]]:
    """Evaluate a receipt against a baseline.

    Returns (exit_code, report_lines, failures).
    """
    tier = receipt.get("tier") or baseline.get("tier") or "ci"
    defaults = baseline.get("defaults") or TIER_DEFAULTS.get(tier, TIER_DEFAULTS["ci"])
    default_min_ratio = float(defaults.get("min_ratio", 0.85))
    default_max_lat_ratio = float(defaults.get("max_latency_ratio", 1.20))

    receipt_suite = receipt.get("suite", "all")
    receipt_metrics = receipt.get("metrics") or {}
    base_metrics = baseline.get("metrics") or {}

    lines = [
        f"perf gate check: protocol={receipt.get('protocol', baseline.get('protocol', '?'))} "
        f"tier={tier} suite={receipt_suite} status={baseline.get('status', 'unknown')}",
        f"{'metric':<42} {'base':>12} {'actual':>12} {'ratio':>8} {'pg18.4':>12} {'speedup':>8}  status",
        "-" * 106,
    ]

    failures: list[str] = []
    checked = 0
    skipped_placeholder = 0

    for name, b_entry in sorted(base_metrics.items()):
        entry_suite = b_entry.get("suite")
        if receipt_suite != "all" and entry_suite and entry_suite != receipt_suite:
            continue

        base_val = b_entry.get("value")
        higher_is_better = bool(b_entry.get("higher_is_better", True))
        pg_min_speedup = b_entry.get("pg_min_speedup_ratio")

        if base_val is None:
            if require_locked:
                failures.append(f"{name}: placeholder baseline")
                lines.append(
                    f"{name:<42} {'PLACEHOLDER':>12} {'-':>12} {'-':>8} {'-':>12} {'-':>8}  FAIL"
                )
            else:
                skipped_placeholder += 1
                a_entry = receipt_metrics.get(name)
                act_str = f"{a_entry['value']:.2f}" if a_entry and a_entry.get("value") is not None else "-"
                pg_str = f"{a_entry['pg_value']:.2f}" if a_entry and a_entry.get("pg_value") is not None else "-"
                sp_str = f"{a_entry['speedup']:.2f}x" if a_entry and a_entry.get("speedup") is not None else "-"
                lines.append(
                    f"{name:<42} {'PLACEHOLDER':>12} {act_str:>12} {'-':>8} {pg_str:>12} {sp_str:>8}  SKIP"
                )
            continue

        checked += 1
        base_f = float(base_val)
        a_entry = receipt_metrics.get(name)
        if not a_entry or a_entry.get("value") is None:
            failures.append(f"{name}: missing from receipt")
            lines.append(
                f"{name:<42} {base_f:>12.2f} {'MISSING':>12} {'-':>8} {'-':>12} {'-':>8}  FAIL"
            )
            continue

        actual_f = float(a_entry["value"])
        ratio = (actual_f / base_f) if base_f > 0.0 else float("inf")

        if higher_is_better:
            min_ratio = float(b_entry.get("min_ratio", default_min_ratio))
            ok = actual_f >= base_f * min_ratio
            limit_desc = f">={min_ratio:.2f}x"
        else:
            max_lat_ratio = float(b_entry.get("max_latency_ratio", default_max_lat_ratio))
            ok = actual_f <= base_f * max_lat_ratio
            limit_desc = f"<={max_lat_ratio:.2f}x"

        pg_val = a_entry.get("pg_value")
        speedup = a_entry.get("speedup")
        pg_ok = True
        if pg_min_speedup is not None and pg_val is not None:
            if speedup is None and float(pg_val) > 0.0 and actual_f > 0.0:
                speedup = (actual_f / float(pg_val)) if higher_is_better else (float(pg_val) / actual_f)
            if speedup is not None and float(speedup) < float(pg_min_speedup):
                pg_ok = False

        status = "ok"
        if not ok:
            failures.append(f"{name}: ratio {ratio:.3f}x violates {limit_desc}")
            status = f"FAIL({limit_desc})"
        elif not pg_ok:
            failures.append(
                f"{name}: pg speedup {float(speedup):.2f}x < min {float(pg_min_speedup):.2f}x"
            )
            status = f"FAIL(pg<{float(pg_min_speedup):.2f}x)"

        pg_str = f"{float(pg_val):.2f}" if pg_val is not None else "-"
        sp_str = f"{float(speedup):.2f}x" if speedup is not None else "-"
        lines.append(
            f"{name:<42} {base_f:>12.2f} {actual_f:>12.2f} {ratio:>7.2f}x {pg_str:>12} {sp_str:>8}  {status}"
        )

    lines.append("-" * 106)
    if failures:
        lines.append(f"PERF GATE FAILED ({len(failures)} failure(s), checked={checked}): " + "; ".join(failures))
        return 1, lines, failures

    if checked == 0 and skipped_placeholder > 0:
        lines.append(
            f"PERF GATE SKIPPED (all {skipped_placeholder} metric(s) are initial placeholders; "
            "lock with --record-baseline)."
        )
        return 0, lines, []

    lines.append(f"perf gate passed ({checked} checked, {skipped_placeholder} placeholder skipped).")
    return 0, lines, []


def check(receipt_path: Path, baseline_path: Path, require_locked: bool = False) -> int:
    with receipt_path.open() as fh:
        receipt = json.load(fh)
    with baseline_path.open() as fh:
        baseline = json.load(fh)
    code, lines, _ = evaluate_gate(receipt, baseline, require_locked=require_locked)
    for line in lines:
        print(line)
    return code


def record_baseline(receipt_path: Path, baseline_path: Path) -> None:
    with receipt_path.open() as fh:
        receipt = json.load(fh)

    existing: dict = {}
    if baseline_path.is_file():
        with baseline_path.open() as fh:
            existing = json.load(fh)

    tier = receipt.get("tier") or existing.get("tier") or "ci"
    defaults = TIER_DEFAULTS.get(tier, TIER_DEFAULTS["ci"])
    existing_metrics = existing.get("metrics") or {}

    new_metrics: dict = {}
    if receipt.get("suite", "all") != "all":
        new_metrics.update(existing_metrics)

    for name, m in sorted((receipt.get("metrics") or {}).items()):
        prev = existing_metrics.get(name, {})
        higher = bool(m.get("higher_is_better", prev.get("higher_is_better", True)))
        entry: dict = {
            "suite": m.get("suite", prev.get("suite", "unknown")),
            "value": round(float(m["value"]), 4),
            "unit": m.get("unit", prev.get("unit", "")),
            "higher_is_better": higher,
        }
        if higher:
            entry["min_ratio"] = prev.get("min_ratio", defaults["min_ratio"])
        else:
            entry["max_latency_ratio"] = prev.get("max_latency_ratio", defaults["max_latency_ratio"])
        if prev.get("pg_min_speedup_ratio") is not None:
            entry["pg_min_speedup_ratio"] = prev["pg_min_speedup_ratio"]
        if m.get("pg_value") is not None:
            entry["pg_value"] = round(float(m["pg_value"]), 4)
        if m.get("speedup") is not None:
            entry["speedup"] = round(float(m["speedup"]), 4)
        if m.get("category") is not None:
            entry["category"] = m["category"]
        new_metrics[name] = entry

    root = baseline_path.resolve().parents[3] if len(baseline_path.resolve().parents) >= 4 else Path.cwd()
    out = {
        "schema_version": 1,
        "protocol": receipt.get("protocol", existing.get("protocol", "pgwire")),
        "tier": tier,
        "status": "locked",
        "note": existing.get(
            "note",
            f"Locked Track 8D {tier} baseline recorded from verified pgwire_perf_gates receipt.",
        ),
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "commit": _git_commit(root),
        "host": receipt.get("host", {}),
        "server_config": receipt.get("server_config", {}),
        "defaults": defaults,
        "metrics": new_metrics,
    }
    baseline_path.parent.mkdir(parents=True, exist_ok=True)
    baseline_path.write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print(f"recorded locked baseline: {baseline_path} ({len(new_metrics)} metrics, tier={tier})")


def self_test() -> int:
    baseline = {
        "schema_version": 1,
        "protocol": "pgwire",
        "tier": "release",
        "status": "locked",
        "defaults": {"min_ratio": 0.85, "max_latency_ratio": 1.20},
        "metrics": {
            "pgbench.pgbench_select_c1_qps": {
                "suite": "pgbench",
                "value": 50000.0,
                "unit": "qps",
                "higher_is_better": True,
                "min_ratio": 0.85,
            },
            "pg35_geomean_us": {
                "suite": "pg35",
                "value": 120.0,
                "unit": "us",
                "higher_is_better": False,
                "max_latency_ratio": 1.20,
                "pg_min_speedup_ratio": 1.50,
            },
        },
    }

    passing_receipt = {
        "protocol": "pgwire",
        "tier": "release",
        "suite": "all",
        "metrics": {
            "pgbench.pgbench_select_c1_qps": {"value": 48000.0, "higher_is_better": True},
            "pg35_geomean_us": {
                "value": 125.0,
                "higher_is_better": False,
                "pg_value": 250.0,
                "speedup": 2.0,
            },
        },
    }
    code_ok, lines_ok, fails_ok = evaluate_gate(passing_receipt, baseline, require_locked=True)
    assert code_ok == 0 and not fails_ok, f"expected pass, got {code_ok}: {fails_ok}"

    regressed_throughput = {
        "protocol": "pgwire",
        "tier": "release",
        "suite": "all",
        "metrics": {
            "pgbench.pgbench_select_c1_qps": {"value": 35000.0, "higher_is_better": True},
            "pg35_geomean_us": {"value": 120.0, "higher_is_better": False, "pg_value": 240.0, "speedup": 2.0},
        },
    }
    code_tp, _, fails_tp = evaluate_gate(regressed_throughput, baseline, require_locked=True)
    assert code_tp == 1 and len(fails_tp) == 1, f"expected throughput fail, got {code_tp}: {fails_tp}"

    regressed_latency = {
        "protocol": "pgwire",
        "tier": "release",
        "suite": "all",
        "metrics": {
            "pgbench.pgbench_select_c1_qps": {"value": 51000.0, "higher_is_better": True},
            "pg35_geomean_us": {"value": 160.0, "higher_is_better": False, "pg_value": 320.0, "speedup": 2.0},
        },
    }
    code_lat, _, fails_lat = evaluate_gate(regressed_latency, baseline, require_locked=True)
    assert code_lat == 1 and len(fails_lat) == 1, f"expected latency fail, got {code_lat}: {fails_lat}"

    regressed_pg_speedup = {
        "protocol": "pgwire",
        "tier": "release",
        "suite": "all",
        "metrics": {
            "pgbench.pgbench_select_c1_qps": {"value": 51000.0, "higher_is_better": True},
            "pg35_geomean_us": {"value": 120.0, "higher_is_better": False, "pg_value": 130.0, "speedup": 1.08},
        },
    }
    code_pg, _, fails_pg = evaluate_gate(regressed_pg_speedup, baseline, require_locked=True)
    assert code_pg == 1 and len(fails_pg) == 1, f"expected pg speedup fail, got {code_pg}: {fails_pg}"

    print("self-test passed: passing_receipt -> exit 0; throughput/latency/pg-speedup regressions -> exit 1")
    for line in lines_ok:
        print("  " + line)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, help="Path to receipt JSON")
    parser.add_argument("--baseline", type=Path, help="Path to baseline JSON")
    parser.add_argument("--record", action="store_true", help="Record/lock baseline from receipt")
    parser.add_argument(
        "--require-locked",
        action="store_true",
        help="Fail if baseline still contains placeholder metrics",
    )
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit self-test")
    args = parser.parse_args()

    if args.self_test:
        return self_test()

    if not args.receipt or not args.baseline:
        parser.error("--receipt and --baseline are required unless --self-test is specified")

    if args.record:
        record_baseline(args.receipt, args.baseline)
        return 0
    return check(args.receipt, args.baseline, require_locked=args.require_locked)


if __name__ == "__main__":
    sys.exit(main())
