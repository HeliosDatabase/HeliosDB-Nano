**MCP tools rebuild their inputs and answer errors in a safe envelope.**

Table, column and type names given to MCP tools were pasted into SQL, the time-travel tool spliced its timestamp and accepted several statements, and errors could name objects the caller may not see. Names are now validated and quoted, types come from a fixed list, a query is one statement, the time-travel timestamp is checked, results are cut with `truncated: true` past the row and byte caps, and errors carry a code, an SQLSTATE class, a short message and a correlation id (permission and missing-object failures read the same).

Test file: `tests/mcp_governed_inputs.rs`.
