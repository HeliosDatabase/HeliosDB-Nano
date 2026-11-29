**Administrative commands from the command line: `heliosdb-nano branch|ha|maintenance|mv|session <verb>`**

There was no command-line way to run administrative statements against a running server. Each command now sends its statement through the server's admin socket, prints the result as a table, JSON or CSV, exits non-zero with the server's message on failure (3 when no server runs), and asks for `--yes` before destructive operations. The commands come from one table.

Tests: `tests/admin_cli.rs`.
