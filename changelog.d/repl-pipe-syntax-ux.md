### Developer CLI & REPL UX

- **Pipe SQL (`|>`, `FROM` comes first)**: opt-in client-side Pipe SQL desugarer (`\pipe on|off`, `\pipe sql <query>`, `heliosdb-nano repl --pipe`, `[repl] pipe_syntax`) supporting `WHERE`, `SELECT`, `EXTEND`, `SET`, `DROP`, `RENAME`, `DISTINCT`, `AGGREGATE ... [GROUP BY ...]`, `JOIN`, `WINDOW`, `ORDER BY`, `LIMIT`, `OFFSET`, `AS`, and `SEARCH` while keeping the engine and wire protocols 100% standard SQL.
- **Context-aware autocomplete, syntax highlighting, and ghost hints**: live `(schema_generation, branch)` catalog cache with immediate `FROM`-first column and type completion, pipe-stage completion, ANSI syntax highlighting, and inline ghost hints across both in-process and attached sessions.
- **Rapid prototyping commands**: `\import` (schema-inferring CSV/TSV/JSON/JSONL/SQL loader), `\export`, `\explain` fast-path badges, `\diff`, `\bench`, `\watch`, `heliosdb-nano dev`, and `heliosdb-nano completions`.
