**An MCP server can run as a database role, inside per-session limits.**

MCP tools ran as the server's own account, so the grants and row-level security a role is held to on the PostgreSQL and MySQL wire did not apply to an agent. An MCP session can now be bound to a role: every tool call is checked to come from a role that exists, can log in and is not a superuser (unless allowed), runs its SQL as that role (grants, row policies, `current_user`), and is refused for the tools that read or write past those checks (branch management, the in-process search and graph tools, the resources). A statement-class policy per session limits what free SQL may do, results are cut at the row and byte caps with `truncated: true`, and a session can cap its number of calls and of concurrent calls (refusal with SQLSTATE class 53). Cached tool answers are kept apart per role.

Test file: `tests/mcp_governed_role.rs`.
