**`mcp serve --role` and `[mcp]` tokens: an MCP server always knows which role it works as.**

The stdio MCP server had no command of its own, and the HTTP mount took one bearer token that ran as the server's own account. `heliosdb-nano mcp serve --data-dir <dir> --role <name>` now serves MCP over stdin/stdout as that role, and refuses to start for a role that does not exist, cannot log in, or is a superuser (unless `[mcp] allow_superuser = true`); its log goes to stderr. On the HTTP mount, `[[mcp.tokens]]` entries (`token_file`, `role`) map each token to exactly one role, and a request with any other token is refused. The `[mcp]` section also sets the statement classes per role (`[mcp.role.<name>] allow = [...]`), `allow_batches`, and the caps (`max_rows`, `max_bytes`, `max_calls`, `max_concurrent`). Without `[[mcp.tokens]]`, `--mcp-token` keeps its earlier behaviour.

Test file: `tests/mcp_governed_http.rs`.
