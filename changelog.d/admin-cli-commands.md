**Administrative commands from the command line and the shell: `heliosdb-nano branch|ha|maintenance|mv|session|user|database <verb>` and `\admin`**

There was no command-line way to run administrative statements against a running server. Each command now sends its statement through the server's admin socket, prints the result as a table, JSON or CSV, exits non-zero with the server's message on failure (3 when no server runs), and asks for `--yes` before destructive operations. The shell runs the same statements with `\admin <group> <verb>`. The commands, and the reference page `docs/reference/admin-commands.md`, come from one table.

`\password <user>` used to change nothing; it now asks for the new password twice without echoing it and sets it with `ALTER ROLE … WITH PASSWORD`.

`heliosdb-nano mcp serve`, named in the README and `docs/llms.txt`, did not exist; with the `mcp-endpoint` feature it now serves MCP over stdin/stdout on a data directory, with its logs on stderr.

Tests: `tests/admin_cli.rs`, `tests/repl_meta_commands.rs`, `tests/mcp_serve.rs`.
