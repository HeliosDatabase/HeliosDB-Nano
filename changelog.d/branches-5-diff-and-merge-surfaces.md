**The branch diff and the merge strategies in the shell, the REST API and the MCP tools.**

What was missing: the branch diff was only SQL, the REST merge route refused the `manual` and `ours`
strategies, and the MCP merge tool took no strategy.

What happens now:

- Shell: `\branch diff <source> <target> [<table>]` prints the per-table counts and the changed rows;
  `\branch merge <source> <target> [--dry-run] [--strategy fail|source_wins|target_wins]` runs
  `MERGE BRANCH` with those options.
- REST: `GET /v1/branches/<name>/diff?target=main[&table=t]` returns the counts and the rows as JSON.
  `POST /v1/branches/<name>/merge` honours every strategy: `auto` (default), `manual` (= `fail`),
  `theirs` (= `source_wins`) and `ours` (= `target_wins`).
- MCP: a new tool `heliosdb_branch_diff`; `heliosdb_branch_merge` takes `strategy` and `dry_run`.

Tests: `tests/branch_diff_surfaces.rs`.

Privileges: the diff functions and a merge's dry run are refused (42501) to a role that is not a
superuser, as `MERGE BRANCH` itself is: they show every row the branch changed and the target's row,
whatever the role's grants.
