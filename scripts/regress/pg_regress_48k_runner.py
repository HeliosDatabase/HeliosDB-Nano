#!/usr/bin/env python3
"""Statement-level PostgreSQL ~48k SQL regression suite runner & comparator.

Reuses upstream PostgreSQL `src/test/regress` schedules and `.sql` files to
benchmark and score any PostgreSQL-wire engine (stock PostgreSQL 18.x, pgrust,
HeliosDB-Nano) statement-by-statement over real `psql`.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

STMT_PREFIX = "__HDB_STMT_"
STMT_MARKER_RE = re.compile(r"^__HDB_STMT_(\d+)__\s*$", re.M)
FILE_DONE_MARKER = "__HDB_FILE_DONE__"

COPY_STDIN_RE = re.compile(
    r"^(?:\s|--[^\n]*\n|/\*[\s\S]*?\*/)*(?:copy\b[\s\S]*?\bfrom\s+stdin\b|\\copy\b[\s\S]*?\bfrom\s+stdin\b)",
    re.I,
)
EXEC_META_RE = re.compile(r"^\\(g|gx|gset|gexec|r)(?:\s|$)")

ERROR_LINE_RE = re.compile(r"(?:^|\n)(?:psql:[^\n]*?:\s*)?(ERROR|FATAL|PANIC):\s*([^\n]+)")
ROW_FOOTER_RE = re.compile(r"^\((\d+)\s+rows?\)\s*$")
COMMAND_TAG_ONLY_RE = re.compile(
    r"^(CREATE|DROP|ALTER|SET|RESET|BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE|"
    r"INSERT|UPDATE|DELETE|TRUNCATE|COPY|VACUUM|ANALYZE|GRANT|REVOKE|"
    r"COMMENT|LOCK|DO|CALL|MERGE|PREPARE|DEALLOCATE|LISTEN|UNLISTEN|NOTIFY|DISCARD|START)\b"
)

# File classification across 12 SQL compatibility domains (covers all REL_18_6 schedule tests)
DOMAIN_RULES: list[tuple[str, set[str]]] = [
    (
        "Core Queries, Joins & Optimizer",
        {
            "select", "select_distinct", "select_distinct_on", "select_implicit",
            "select_having", "select_parallel", "select_views", "join", "join_hash",
            "subselect", "union", "aggregates", "window", "groupingsets", "with",
            "case", "expressions", "predicate", "partition_join", "partition_prune",
            "partition_aggregate", "memoize", "incremental_sort", "tidscan", "tidrangescan",
            "index_including", "index_including_gist", "create_index", "create_index_spgist",
            "btree_index", "hash_index", "brin", "brin_bloom", "brin_multi", "gin", "gist",
            "spgist", "bitmapops", "rowtypes", "combocid", "tablesample", "returning",
            "write_parallel", "explain",
        },
    ),
    (
        "DML, COPY & MERGE",
        {
            "insert", "insert_conflict", "update", "delete", "merge", "copy",
            "copy2", "copydml", "copyselect", "copyencoding", "truncate", "populate",
            "test_setup",
        },
    ),
    (
        "DDL, Constraints & Partitioning",
        {
            "create_table", "create_table_like", "alter_table", "alter_generic",
            "alter_operator", "constraints", "foreign_key", "generated_stored",
            "generated_virtual", "identity", "sequence", "serial", "inherit", "typed_table",
            "triggers", "create_view", "updatable_views", "matview", "drop_if_exists",
            "create_schema", "create_type", "domain", "enum", "indexing", "partition_info",
            "fast_default", "create_cast", "create_operator", "create_am", "amutils",
            "dependency", "object_address", "event_trigger", "event_trigger_login",
            "replica_identity", "rewrite", "rules", "cluster", "vacuum", "vacuum_parallel",
            "reindex_catalog",
        },
    ),
    (
        "Core Scalar Types & Numerics",
        {
            "boolean", "char", "name", "varchar", "text", "int2", "int4", "int8",
            "oid", "float4", "float8", "bit", "numeric", "numeric_big", "money",
            "numerology", "date", "time", "timetz", "timestamp", "timestamptz",
            "interval", "horology", "arrays", "uuid", "md5", "strings", "int4_tbl",
            "conversion", "bit_tbl", "random",
        },
    ),
    (
        "JSON, JSONB & SQL:2023",
        {"json", "jsonb", "json_encoding", "jsonpath", "jsonpath_encoding", "sqljson", "sqljson_jsontable", "sqljson_queryfuncs"},
    ),
    (
        "PL/pgSQL, Functions & Procedures",
        {
            "plpgsql", "create_function_sql", "create_procedure", "polymorphism",
            "aggregates_part2", "plancache", "portals", "portals_p2", "prepare", "sql_proc",
        },
    ),
    (
        "Transactions, MVCC & Locks",
        {
            "transactions", "prepared_xacts", "lock", "advisory_lock", "xid", "txid",
            "mvcc", "hs_standby_allowed", "hs_standby_check", "async",
        },
    ),
    (
        "Privileges, Roles & RLS",
        {
            "privileges", "rowsecurity", "password", "init_privs", "role_members",
            "create_role", "security_label", "guc", "set",
        },
    ),
    (
        "Text Search, Regex & Collations",
        {
            "tsearch", "tstypes", "regex", "collate", "collate.icu.utf8", "collate.linux.utf8",
            "collate.utf8", "collate.windows.win1252", "encoding", "unicode", "euc_kr",
            "regex_linux_utf8",
        },
    ),
    (
        "Catalogs, psql & Views",
        {
            "psql", "psql_crosstab", "psql_pipeline", "comments", "namespace",
            "catalog_version", "information_schema", "misc_views", "sysviews",
            "stats", "stats_ext", "stats_import", "stats_noshow", "pg_stat_statements",
            "oidjoins", "misc_sanity",
        },
    ),
    (
        "Specialty Types (Geo, Net, Range, XML)",
        {
            "point", "lseg", "line", "box", "path", "polygon", "circle", "geometry",
            "inet", "macaddr", "macaddr8", "pg_lsn", "rangetypes", "multirangetypes",
            "xml", "xmlmap", "largeobject", "tid", "tsm_system_rows", "tidrange",
        },
    ),
    (
        "PG Internals, Tablespace & C-UDFs",
        {
            "create_function_c", "foreign_data", "tablespace", "misc", "misc_functions",
            "indirect_toast", "compression", "compression_pglz", "toast", "type_sanity",
            "opr_sanity", "sanity_check", "errors", "database", "subscription", "publication",
            "numa", "direct_io", "spgist_box", "brin_pageinspect", "hash_func",
            "regproc", "plancache_regress", "collation",
        },
    ),
]


def classify_domain(test_name: str) -> str:
    for domain, names in DOMAIN_RULES:
        if test_name in names:
            return domain
    low = test_name.lower()
    if "json" in low:
        return "JSON, JSONB & SQL:2023"
    if "collate" in low or "regex" in low or "tsearch" in low or "utf" in low:
        return "Text Search, Regex & Collations"
    if "partition" in low or "alter_" in low or "create_" in low or "drop_" in low or "trigger" in low:
        return "DDL, Constraints & Partitioning"
    if "select" in low or "join" in low or "index" in low or "gin" in low or "gist" in low or "brin" in low:
        return "Core Queries, Joins & Optimizer"
    if "copy" in low or "insert" in low or "merge" in low:
        return "DML, COPY & MERGE"
    if "priv" in low or "rls" in low or "rowsec" in low or "role" in low:
        return "Privileges, Roles & RLS"
    if "psql" in low or "stat" in low or "view" in low or "sanity" in low:
        return "Catalogs, psql & Views"
    if "range" in low or "xml" in low or "point" in low or "geo" in low:
        return "Specialty Types (Geo, Net, Range, XML)"
    return "Other SQL Features"


def match_dollar_tag(text: str, pos: int) -> str | None:
    if text[pos] != "$":
        return None
    end = text.find("$", pos + 1)
    if end == -1:
        return None
    inner = text[pos + 1 : end]
    if inner == "" or (
        (inner[0].isalpha() or inner[0] == "_")
        and all(ch.isalnum() or ch == "_" for ch in inner)
    ):
        return text[pos : end + 1]
    return None


def split_pg_units(sql_text: str) -> list[dict]:
    """Split a PG regress .sql file into SQL statements + psql meta-commands.

    Respects single quotes, E'...' escapes, double-quoted identifiers, `--` line
    comments, nested `/* ... */` block comments, `$tag$...$tag$` dollar strings,
    COPY ... FROM stdin ... `\\.`, and `psql` backslash lines.
    """
    units: list[dict] = []
    n = len(sql_text)
    buf: list[str] = []
    i = 0
    in_line_comment = False
    block_depth = 0
    in_sq = False
    sq_escape = False
    in_dq = False
    dollar_tag: str | None = None
    at_line_start = True

    def is_pure_noise(chunk: str) -> bool:
        k = 0
        ln = len(chunk)
        bc = 0
        while k < ln:
            c = chunk[k]
            if bc > 0:
                if chunk.startswith("/*", k):
                    bc += 1
                    k += 2
                    continue
                if chunk.startswith("*/", k):
                    bc -= 1
                    k += 2
                    continue
                k += 1
                continue
            if c.isspace():
                k += 1
                continue
            if chunk.startswith("--", k):
                nl = chunk.find("\n", k)
                if nl == -1:
                    return True
                k = nl + 1
                continue
            if chunk.startswith("/*", k):
                bc += 1
                k += 2
                continue
            return False
        return True

    def flush_sql(extra_tail: str = "") -> None:
        raw = "".join(buf)
        buf.clear()
        full = f"{raw}{extra_tail}".strip("\n")
        if full.strip() and not is_pure_noise(full):
            units.append({"kind": "sql", "text": full})

    def consume_copy_stdin_tail(pos: int) -> tuple[str, int]:
        # Consume rest of current line (e.g. trailing comment), then lines until `\.\n`
        nl = sql_text.find("\n", pos)
        if nl == -1:
            return sql_text[pos:], n
        chunks = [sql_text[pos : nl + 1]]
        cur = nl + 1
        while cur < n:
            nxt = sql_text.find("\n", cur)
            end = n if nxt == -1 else nxt + 1
            line = sql_text[cur:end]
            chunks.append(line)
            cur = end
            if line.strip() == r"\.":
                break
        return "".join(chunks), cur

    while i < n:
        ch = sql_text[i]

        if in_line_comment:
            buf.append(ch)
            i += 1
            if ch == "\n":
                in_line_comment = False
                at_line_start = True
            continue

        if block_depth > 0:
            if sql_text.startswith("/*", i):
                block_depth += 1
                buf.append("/*")
                i += 2
                at_line_start = False
                continue
            if sql_text.startswith("*/", i):
                block_depth -= 1
                buf.append("*/")
                i += 2
                at_line_start = False
                continue
            buf.append(ch)
            i += 1
            if ch == "\n":
                at_line_start = True
            else:
                at_line_start = False
            continue

        if dollar_tag is not None:
            if sql_text.startswith(dollar_tag, i):
                buf.append(dollar_tag)
                i += len(dollar_tag)
                dollar_tag = None
                at_line_start = False
                continue
            buf.append(ch)
            i += 1
            at_line_start = (ch == "\n")
            continue

        if in_sq:
            buf.append(ch)
            if sq_escape and ch == "\\":
                if i + 1 < n:
                    buf.append(sql_text[i + 1])
                    i += 2
                else:
                    i += 1
                continue
            if ch == "'":
                if i + 1 < n and sql_text[i + 1] == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_sq = False
                sq_escape = False
            i += 1
            at_line_start = (ch == "\n")
            continue

        if in_dq:
            buf.append(ch)
            if ch == '"':
                if i + 1 < n and sql_text[i + 1] == '"':
                    buf.append('"')
                    i += 2
                    continue
                in_dq = False
            i += 1
            at_line_start = (ch == "\n")
            continue

        # Backslash psql meta-command at start of line (ignoring leading horizontal whitespace)
        if at_line_start:
            j = i
            while j < n and sql_text[j] in " \t":
                j += 1
            if j < n and sql_text[j] == "\\":
                nl = sql_text.find("\n", j)
                end_line = n if nl == -1 else nl
                meta_line = sql_text[i:end_line]
                meta_stripped = meta_line.strip()
                pos_after = end_line + 1 if nl != -1 else n

                # If this is `\g`/`\gx`/`\gset`/`\gexec`/`\r` and we have SQL accumulated, combine them
                if EXEC_META_RE.match(meta_stripped) and "".join(buf).strip() and not is_pure_noise("".join(buf)):
                    flush_sql(extra_tail="\n" + meta_line)
                    i = pos_after
                    at_line_start = True
                    continue

                # Flush any dangling non-noise SQL fragment cleanly before standalone meta-command
                if "".join(buf).strip() and not is_pure_noise("".join(buf)):
                    # Keep SQL fragments before `\g`-family separate only when empty; for `\set`/etc.,
                    # if there's an un-terminated query fragment right before `\bind_named`, append.
                    if re.match(r"^\\(bind|bind_named|parse|sendpipeline|syncpipeline|getresults|endpipeline|gdesc)\b", meta_stripped):
                        buf.append(meta_line + ("\n" if nl != -1 else ""))
                        i = pos_after
                        at_line_start = True
                        if re.match(r"^\\gdesc\b", meta_stripped):
                            flush_sql()
                        continue
                    flush_sql()
                else:
                    buf.clear()

                if re.match(r"^\\copy\b.*\bfrom\s+stdin\b", meta_stripped, re.I):
                    tail, pos_after = consume_copy_stdin_tail(pos_after)
                    units.append({"kind": "sql", "text": meta_line + "\n" + tail.rstrip("\n")})
                else:
                    units.append({"kind": "meta", "text": meta_stripped})
                i = pos_after
                at_line_start = True
                continue

        if sql_text.startswith("--", i):
            buf.append("--")
            i += 2
            in_line_comment = True
            at_line_start = False
            continue

        if sql_text.startswith("/*", i):
            buf.append("/*")
            i += 2
            block_depth = 1
            at_line_start = False
            continue

        if ch == "'":
            prev_ch = sql_text[i - 1] if i > 0 else ""
            prev2_ch = sql_text[i - 2] if i > 1 else ""
            is_ext = prev_ch in ("e", "E") and not (prev2_ch.isalnum() or prev2_ch in ("_", "$"))
            in_sq = True
            sq_escape = is_ext
            buf.append(ch)
            i += 1
            at_line_start = False
            continue

        if ch == '"':
            in_dq = True
            buf.append(ch)
            i += 1
            at_line_start = False
            continue

        if ch == "$":
            tag = match_dollar_tag(sql_text, i)
            if tag is not None:
                dollar_tag = tag
                buf.append(tag)
                i += len(tag)
                at_line_start = False
                continue

        if ch == ";":
            buf.append(";")
            stmt_candidate = "".join(buf)
            if COPY_STDIN_RE.match(stmt_candidate):
                tail, next_i = consume_copy_stdin_tail(i + 1)
                flush_sql(extra_tail=tail)
                i = next_i
                at_line_start = True
            else:
                flush_sql()
                i += 1
                at_line_start = False
            continue

        buf.append(ch)
        at_line_start = (ch == "\n")
        i += 1

    # Tail SQL or incomplete query
    tail_str = "".join(buf)
    if tail_str.strip() and not is_pure_noise(tail_str):
        units.append({"kind": "sql", "text": tail_str.strip("\n")})
    return units


def parse_schedule(schedule_path: Path) -> list[str]:
    tests: list[str] = []
    for raw_line in schedule_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("test:"):
            tests.extend(line[5:].split())
    return tests


def is_conditional_meta(meta_text: str) -> bool:
    return bool(re.match(r"^\\(?:if|elif|else|endif|!|q|quit)\b", meta_text.strip()))


def cmd_prepare(args: argparse.Namespace) -> None:
    reg_dir = Path(args.regress_dir).resolve()
    out_dir = Path(args.out_dir).resolve()
    scripts_dir = out_dir / "scripts"
    scripts_dir.mkdir(parents=True, exist_ok=True)

    tests = parse_schedule(reg_dir / "parallel_schedule")
    if args.include_extra:
        seen = set(tests)
        for p in sorted((reg_dir / "sql").glob("*.sql")):
            if p.stem not in seen:
                tests.append(p.stem)
                seen.add(p.stem)

    manifest_files: list[dict] = []
    total_sql = 0
    total_meta = 0
    regresslib_files: list[str] = []

    for test_name in tests:
        sql_path = reg_dir / "sql" / f"{test_name}.sql"
        if not sql_path.is_file():
            continue
        raw_text = sql_path.read_text(encoding="utf-8", errors="replace")
        if "regresslib" in raw_text:
            regresslib_files.append(test_name)
        units = split_pg_units(raw_text)

        # Build instrumented script with explicit `\echo __HDB_STMT_<idx>__` markers
        out_lines: list[str] = []
        meta_units: list[dict] = []
        for idx, u in enumerate(units):
            text = u["text"]
            kind = u["kind"]
            if kind == "sql":
                total_sql += 1
            else:
                total_meta += 1
            out_lines.append(text)
            # Avoid emitting \echo after \q / \quit or on `\!` line itself; everywhere else
            # (including \if/\else branches) \echo stays aligned via explicit index <idx>.
            skip_marker = (kind == "meta" and is_conditional_meta(text))
            if not skip_marker:
                out_lines.append(f"\\echo {STMT_PREFIX}{idx}__")
            meta_units.append(
                {
                    "idx": idx,
                    "kind": kind,
                    "domain": classify_domain(test_name),
                    "has_regresslib": ("regresslib" in text),
                    "conditional": skip_marker,
                    "preview": " ".join(text.split())[:140],
                }
            )
        out_lines.append(f"\\echo {FILE_DONE_MARKER}")
        script_file = scripts_dir / f"{test_name}.sql"
        script_file.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
        manifest_files.append(
            {
                "name": test_name,
                "domain": classify_domain(test_name),
                "has_regresslib": (test_name in regresslib_files),
                "script": str(script_file),
                "units": meta_units,
            }
        )

    manifest = {
        "regress_dir": str(reg_dir),
        "file_count": len(manifest_files),
        "total_sql_units": total_sql,
        "total_meta_units": total_meta,
        "total_units": total_sql + total_meta,
        "regresslib_files": regresslib_files,
        "files": manifest_files,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    print(
        f"Prepared {len(manifest_files)} schedule files: "
        f"{total_sql} SQL statements + {total_meta} psql meta-commands = {total_sql + total_meta} total units "
        f"({len(regresslib_files)} files reference regresslib)",
        flush=True,
    )


def wait_pg_ready(psql_bin: str, host: str, port: int, user: str, db: str, timeout_s: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                pass
            res = subprocess.run(
                [psql_bin, "-X", "-h", host, "-p", str(port), "-U", user, "-d", db, "-tAc", "SELECT 1"],
                text=True, capture_output=True, timeout=3.0,
            )
            if res.returncode == 0 and "1" in res.stdout:
                return True
        except Exception:
            pass
        time.sleep(0.15)
    return False


def ensure_target_db(psql_bin: str, host: str, port: int, user: str, target_db: str) -> str:
    if target_db == "postgres":
        return "postgres"
    subprocess.run(
        [psql_bin, "-X", "-h", host, "-p", str(port), "-U", user, "-d", "postgres", "-c", f"DROP DATABASE IF EXISTS {target_db};"],
        text=True, capture_output=True, timeout=15.0,
    )
    subprocess.run(
        [psql_bin, "-X", "-h", host, "-p", str(port), "-U", user, "-d", "postgres", "-c", f"CREATE DATABASE {target_db};"],
        text=True, capture_output=True, timeout=15.0,
    )
    chk = subprocess.run(
        [psql_bin, "-X", "-h", host, "-p", str(port), "-U", user, "-d", target_db, "-tAc", "SELECT 1"],
        text=True, capture_output=True, timeout=5.0,
    )
    if chk.returncode == 0 and "1" in chk.stdout:
        return target_db
    return "postgres"


def slice_statement_outputs(raw_out: str, unit_count: int) -> dict[int, str]:
    """Map statement index -> raw output snippet bounded by `__HDB_STMT_<idx>__` markers."""
    outputs: dict[int, str] = {}
    pos = 0
    for m in STMT_MARKER_RE.finditer(raw_out):
        idx = int(m.group(1))
        seg = raw_out[pos : m.start()]
        outputs[idx] = seg.strip()
        pos = m.end()
    # Any trailing output before EOF (for \if/\q tail or crash diagnostics) is kept under -1 if needed
    return outputs


def normalize_output(s: str, build_dir: str, reg_dir: str) -> str:
    if not s:
        return ""
    s = s.replace("\r\n", "\n")
    s = s.replace(build_dir, "@BUILDDIR@").replace(reg_dir, "@SRCDIR@")
    lines = [ln.rstrip() for ln in s.splitlines()]
    # Strip trailing empty lines
    while lines and lines[-1] == "":
        lines.pop()
    while lines and lines[0] == "":
        lines.pop(0)
    return "\n".join(lines)


def classify_stmt_result(raw_out: str | None, conditional: bool, timed_out: bool, dead_after: bool) -> tuple[str, str]:
    if raw_out is None:
        if conditional:
            return ("skipped", "")
        if timed_out:
            return ("timeout", "")
        if dead_after:
            return ("crash", "")
        return ("skipped", "")
    err_m = ERROR_LINE_RE.search(raw_out)
    if err_m:
        return ("error", f"{err_m.group(1)}: {err_m.group(2).strip()}")
    if "connection to server" in raw_out and "lost" in raw_out:
        return ("crash", "connection lost")
    return ("ok", "")


def extract_row_shape(norm_out: str) -> dict:
    """Extract lightweight row count & table body signature for semantic comparison."""
    lines = norm_out.splitlines()
    footer_rows = None
    for ln in reversed(lines):
        m = ROW_FOOTER_RE.match(ln.strip())
        if m:
            footer_rows = int(m.group(1))
            break
    # Extract data lines cleanly ignoring timing / notices / formatting separator variations
    diag_re = re.compile(r"^(?:psql:.*?:\d+:\s*)?(?:NOTICE|WARNING|INFO|HINT|DETAIL|CONTEXT):")
    data_lines = [
        ln.strip()
        for ln in lines
        if ln.strip()
        and not diag_re.match(ln.strip())
        and not ln.strip().startswith(("LINE ", "("))
        and not re.match(r"^[-+|]+$", ln.strip())
    ]
    return {"rows": footer_rows, "lines": data_lines}


def cmd_run(args: argparse.Namespace) -> None:
    prep_dir = Path(args.prepared_dir).resolve()
    manifest = json.loads((prep_dir / "manifest.json").read_text(encoding="utf-8"))
    reg_dir = manifest["regress_dir"]

    work_dir = Path(args.work_dir).resolve()
    (work_dir / "results").mkdir(parents=True, exist_ok=True)

    env = dict(os.environ)
    env["PG_ABS_SRCDIR"] = reg_dir
    env["PG_ABS_BUILDDIR"] = str(work_dir)
    env["PG_LIBDIR"] = args.pg_libdir
    env["PG_DLSUFFIX"] = args.pg_dlsuffix
    env["LC_ALL"] = "C"
    env["LANG"] = "C"
    if args.password:
        env["PGPASSWORD"] = args.password

    if not wait_pg_ready(args.psql_bin, args.host, args.port, args.user, "postgres", timeout_s=20.0):
        raise RuntimeError(f"Target server {args.engine_name} not reachable at {args.host}:{args.port}")

    active_db = ensure_target_db(args.psql_bin, args.host, args.port, args.user, args.db)
    print(f"[{args.engine_name}] Connected (active_db={active_db}); starting {len(manifest['files'])} files...", flush=True)

    stdbuf_prefix = ["stdbuf", "-o0", "-e0"] if shutil.which("stdbuf") else []
    files_to_run = manifest["files"]
    if args.limit_files and args.limit_files > 0:
        files_to_run = files_to_run[: args.limit_files]

    file_results: list[dict] = []
    suite_t0 = time.monotonic()

    for f_idx, f_meta in enumerate(files_to_run):
        name = f_meta["name"]
        script = f_meta["script"]
        units = f_meta["units"]

        cmd = [
            *stdbuf_prefix,
            args.psql_bin,
            "-X", "-q",
            "-v", "ON_ERROR_STOP=0",
            "-v", "VERBOSITY=terse",
            "-P", "pager=off",
            "-h", args.host,
            "-p", str(args.port),
            "-U", args.user,
            "-d", active_db,
            "-f", script,
        ]
        t0 = time.monotonic()
        timed_out = False
        try:
            proc = subprocess.run(
                cmd, env=env, cwd=str(work_dir),
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                timeout=args.per_file_timeout,
            )
            raw_bytes = proc.stdout or b""
            rc = proc.returncode
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            raw_bytes = (exc.stdout or b"") + (exc.stderr or b"")
            rc = -1
        dt_ms = round((time.monotonic() - t0) * 1000.0, 2)
        raw_text = raw_bytes.decode("utf-8", errors="replace")

        alive = wait_pg_ready(args.psql_bin, args.host, args.port, args.user, active_db, timeout_s=2.0)
        restarted = False
        if (timed_out or not alive) and args.restart_cmd:
            print(f"[{args.engine_name}] ALERT: {name} {'TIMEOUT' if timed_out else 'DEAD'}; running restart_cmd...", flush=True)
            subprocess.run(["bash", "-c", args.restart_cmd], check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            restarted = True
            if not wait_pg_ready(args.psql_bin, args.host, args.port, args.user, active_db, timeout_s=25.0):
                # Re-ensure db if instance recreated clean
                wait_pg_ready(args.psql_bin, args.host, args.port, args.user, "postgres", timeout_s=10.0)
                active_db = ensure_target_db(args.psql_bin, args.host, args.port, args.user, args.db)

        sliced = slice_statement_outputs(raw_text, len(units))
        stmt_records: list[dict] = []
        ok_cnt = err_cnt = crash_cnt = skip_cnt = 0

        for u in units:
            uidx = u["idx"]
            seg = sliced.get(uidx)
            norm = normalize_output(seg, str(work_dir), reg_dir) if seg is not None else None
            status, err_msg = classify_stmt_result(norm, u["conditional"], timed_out, not alive)
            if status == "ok":
                ok_cnt += 1
            elif status == "error":
                err_cnt += 1
            elif status in ("crash", "timeout"):
                crash_cnt += 1
            else:
                skip_cnt += 1
            stmt_records.append(
                {
                    "idx": uidx,
                    "status": status,
                    "err": err_msg,
                    "out": norm or "",
                }
            )

        file_results.append(
            {
                "name": name,
                "domain": f_meta["domain"],
                "has_regresslib": f_meta["has_regresslib"],
                "elapsed_ms": dt_ms,
                "rc": rc,
                "timed_out": timed_out,
                "restarted_after": restarted,
                "counts": {"ok": ok_cnt, "error": err_cnt, "crash_or_timeout": crash_cnt, "skipped": skip_cnt},
                "stmts": stmt_records,
            }
        )
        if (f_idx + 1) % 25 == 0 or f_idx + 1 == len(files_to_run):
            tot_ok = sum(r["counts"]["ok"] for r in file_results)
            tot_err = sum(r["counts"]["error"] for r in file_results)
            tot_bad = sum(r["counts"]["crash_or_timeout"] for r in file_results)
            print(
                f"[{args.engine_name}] {f_idx + 1}/{len(files_to_run)} files ({name}, {dt_ms:.0f}ms) | "
                f"cumul ok={tot_ok} err={tot_err} crash/to={tot_bad}",
                flush=True,
            )

    total_sec = round(time.monotonic() - suite_t0, 2)
    out_obj = {
        "engine": args.engine_name,
        "total_sec": total_sec,
        "active_db": active_db,
        "file_count": len(file_results),
        "total_sql_units": manifest["total_sql_units"],
        "total_meta_units": manifest["total_meta_units"],
        "total_units": manifest["total_units"],
        "files": file_results,
    }
    Path(args.out).write_text(json.dumps(out_obj), encoding="utf-8")
    print(f"[{args.engine_name}] Completed {len(file_results)} files in {total_sec:.2f}s -> {args.out}", flush=True)


def normalize_error_bucket(err: str) -> str:
    # Collapse specific identifiers inside quotes to group root causes cleanly
    s = re.sub(r'"[^"]{1,60}"', '"<ident>"', err)
    s = re.sub(r"'[^']{1,60}'", "'<val>'", s)
    s = re.sub(r"\b\d+\b", "<n>", s)
    return s[:120]


def score_engine_against_oracle(manifest: dict, oracle: dict, eng: dict) -> dict:
    o_files = {f["name"]: f for f in oracle["files"]}
    e_files = {f["name"]: f for f in eng["files"]}

    def empty_bucket() -> dict:
        return {
            "total": 0,
            "oracle_ok": 0,
            "oracle_err": 0,
            "oracle_ok_eng_ok": 0,
            "oracle_err_eng_err": 0,
            "exact_match": 0,
            "semantic_match": 0,
            "eng_crash_or_timeout": 0,
        }

    overall_sql = empty_bucket()
    core_sql_no_clib = empty_bucket()
    overall_all = empty_bucket()
    by_domain: dict[str, dict] = collections.defaultdict(empty_bucket)
    fail_clusters: collections.Counter = collections.Counter()
    fail_examples: dict[str, dict] = {}
    file_stats: list[dict] = []

    for f_meta in manifest["files"]:
        fname = f_meta["name"]
        domain = f_meta["domain"]
        has_clib = f_meta["has_regresslib"]
        of = o_files.get(fname)
        ef = e_files.get(fname)
        if not of or not ef:
            continue
        f_sql_total = 0
        f_sql_sem = 0
        f_sql_exact = 0

        for u_meta, os_rec, es_rec in zip(f_meta["units"], of["stmts"], ef["stmts"]):
            ost = os_rec["status"]
            est = es_rec["status"]
            oout = os_rec["out"]
            eout = es_rec["out"]
            is_sql = (u_meta["kind"] == "sql")

            if ost not in ("ok", "error"):
                continue  # skipped conditional block in PG oracle

            exact = (ost == est and oout == eout)
            if ost == "error":
                semantic = (est == "error")
            else:
                if est != "ok":
                    semantic = False
                elif exact:
                    semantic = True
                else:
                    osh = extract_row_shape(oout)
                    esh = extract_row_shape(eout)
                    if osh["rows"] is not None and esh["rows"] is not None:
                        semantic = (osh["rows"] == esh["rows"] and osh["lines"] == esh["lines"])
                    elif osh["rows"] is None and esh["rows"] is None:
                        # Compare normalized SQL command outcomes or single values
                        semantic = (
                            (oout == eout)
                            or (osh["lines"] == esh["lines"])
                            or (COMMAND_TAG_ONLY_RE.match(oout) is not None and COMMAND_TAG_ONLY_RE.match(eout) is not None)
                        )
                    else:
                        semantic = False

            targets = [overall_all]
            if is_sql:
                targets.append(overall_sql)
                targets.append(by_domain[domain])
                if not has_clib:
                    targets.append(core_sql_no_clib)

                f_sql_total += 1
                if semantic:
                    f_sql_sem += 1
                if exact:
                    f_sql_exact += 1

                if not semantic:
                    if est in ("crash", "timeout"):
                        bucket_key = f"[{est.upper()}] in {fname}"
                    elif est == "ok" and ost == "error":
                        bucket_key = f"[ACCEPTED INVALID SQL] {oout[:80]}"
                    else:
                        bucket_key = normalize_error_bucket(es_rec["err"] or "RESULT_MISMATCH")
                    fail_clusters[bucket_key] += 1
                    if bucket_key not in fail_examples:
                        fail_examples[bucket_key] = {
                            "file": fname,
                            "domain": domain,
                            "sql": u_meta["preview"],
                            "oracle_status": ost,
                            "engine_status": est,
                            "engine_err": es_rec["err"][:140],
                        }

            for b in targets:
                b["total"] += 1
                if ost == "ok":
                    b["oracle_ok"] += 1
                    if est == "ok":
                        b["oracle_ok_eng_ok"] += 1
                else:
                    b["oracle_err"] += 1
                    if est == "error":
                        b["oracle_err_eng_err"] += 1
                if exact:
                    b["exact_match"] += 1
                if semantic:
                    b["semantic_match"] += 1
                if est in ("crash", "timeout"):
                    b["eng_crash_or_timeout"] += 1

        file_stats.append(
            {
                "name": fname,
                "domain": domain,
                "has_regresslib": has_clib,
                "sql_total": f_sql_total,
                "sql_semantic": f_sql_sem,
                "sql_exact": f_sql_exact,
                "semantic_pct": round(100.0 * f_sql_sem / f_sql_total, 2) if f_sql_total else 100.0,
                "elapsed_ms": ef["elapsed_ms"],
                "restarted": ef["restarted_after"],
            }
        )

    def finalize(b: dict) -> dict:
        t = max(b["total"], 1)
        ok_t = max(b["oracle_ok"], 1)
        err_t = max(b["oracle_err"], 1)
        return {
            **b,
            "exact_match_pct": round(100.0 * b["exact_match"] / t, 2),
            "semantic_parity_pct": round(100.0 * b["semantic_match"] / t, 2),
            "positive_sql_pass_pct": round(100.0 * b["oracle_ok_eng_ok"] / ok_t, 2),
            "negative_sql_reject_pct": round(100.0 * b["oracle_err_eng_err"] / err_t, 2),
        }

    top_failures = [
        {"reason": k, "count": cnt, "example": fail_examples[k]}
        for k, cnt in fail_clusters.most_common(20)
    ]
    files_100 = sum(1 for fs in file_stats if fs["sql_total"] > 0 and fs["sql_semantic"] == fs["sql_total"])
    files_90 = sum(1 for fs in file_stats if fs["sql_total"] > 0 and fs["semantic_pct"] >= 90.0)
    restarted_files = [fs["name"] for fs in file_stats if fs["restarted"]]

    return {
        "engine": eng["engine"],
        "total_sec": eng["total_sec"],
        "sql_scores": finalize(overall_sql),
        "core_sql_no_regresslib_scores": finalize(core_sql_no_clib),
        "all_units_scores": finalize(overall_all),
        "files_clean_100pct": files_100,
        "files_ge_90pct": files_90,
        "total_scored_files": sum(1 for fs in file_stats if fs["sql_total"] > 0),
        "restarted_or_timed_out_files": restarted_files,
        "domains": {d: finalize(v) for d, v in sorted(by_domain.items())},
        "top_failure_clusters": top_failures,
        "files": file_stats,
    }


def cmd_compare(args: argparse.Namespace) -> None:
    manifest = json.loads((Path(args.prepared_dir) / "manifest.json").read_text(encoding="utf-8"))
    oracle = json.loads(Path(args.oracle).read_text(encoding="utf-8"))
    out: dict = {
        "manifest_summary": {
            "files": manifest["file_count"],
            "total_sql_units": manifest["total_sql_units"],
            "total_meta_units": manifest["total_meta_units"],
            "total_units": manifest["total_units"],
            "regresslib_files": len(manifest["regresslib_files"]),
        },
        "oracle_total_sec": oracle["total_sec"],
        "engines": {},
    }
    for label, path in [("pg18_self", args.oracle), ("pgrust", args.pgrust), ("nano", args.nano)]:
        if not path:
            continue
        eng = json.loads(Path(path).read_text(encoding="utf-8"))
        out["engines"][label] = score_engine_against_oracle(manifest, oracle, eng)

    Path(args.out).write_text(json.dumps(out, indent=2), encoding="utf-8")
    for label, sc in out["engines"].items():
        s = sc["sql_scores"]
        c = sc["core_sql_no_regresslib_scores"]
        print(
            f"=== {label:10s} ({sc['total_sec']:6.2f}s) | SQL exact={s['exact_match_pct']:6.2f}% "
            f"semantic={s['semantic_parity_pct']:6.2f}% (ok_pass={s['positive_sql_pass_pct']:6.2f}% "
            f"neg_rej={s['negative_sql_reject_pct']:6.2f}%) | no-clib sem={c['semantic_parity_pct']:6.2f}% | "
            f"files 100%={sc['files_clean_100pct']}/{sc['total_scored_files']} >=90%={sc['files_ge_90pct']} ==="
        )


def main() -> int:
    ap = argparse.ArgumentParser(description="PostgreSQL ~48k SQL regression suite runner & comparator")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_prep = sub.add_parser("prepare")
    p_prep.add_argument("--regress-dir", required=True)
    p_prep.add_argument("--out-dir", required=True)
    p_prep.add_argument("--include-extra", action="store_true")

    p_run = sub.add_parser("run")
    p_run.add_argument("--prepared-dir", required=True)
    p_run.add_argument("--work-dir", required=True)
    p_run.add_argument("--out", required=True)
    p_run.add_argument("--engine-name", required=True)
    p_run.add_argument("--host", default="127.0.0.1")
    p_run.add_argument("--port", type=int, required=True)
    p_run.add_argument("--user", default="postgres")
    p_run.add_argument("--password", default="")
    p_run.add_argument("--db", default="regression")
    p_run.add_argument("--psql-bin", required=True)
    p_run.add_argument("--pg-libdir", default="$libdir")
    p_run.add_argument("--pg-dlsuffix", default="")
    p_run.add_argument("--per-file-timeout", type=float, default=25.0)
    p_run.add_argument("--restart-cmd", default="")
    p_run.add_argument("--limit-files", type=int, default=0)

    p_cmp = sub.add_parser("compare")
    p_cmp.add_argument("--prepared-dir", required=True)
    p_cmp.add_argument("--oracle", required=True)
    p_cmp.add_argument("--pgrust", default="")
    p_cmp.add_argument("--nano", default="")
    p_cmp.add_argument("--out", required=True)

    args = ap.parse_args()
    if args.cmd == "prepare":
        cmd_prepare(args)
    elif args.cmd == "run":
        cmd_run(args)
    elif args.cmd == "compare":
        cmd_compare(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
