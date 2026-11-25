**The REST and MCP write routes fire triggers; two routes that wrote past them no longer do.**

What was wrong: `POST /v1/branches/:name/tables/:table/data` writes its rows straight to storage, so a
table's triggers did not fire for them. The storage-level query adapter of the library
(`LiteQueryExecutorAdapter`) did the same for `INSERT`.

What happens now:

- `POST /v1/branches/:name/tables/:table/data` into a table with an enabled trigger writes the rows as
  one `INSERT` statement: the triggers fire, and the request stores all of its rows or none. Such a
  request cannot report row ids; with `return_ids` it is refused (`400`) and nothing is written. A
  table without a trigger is written as before, row ids included.
- The storage-level query adapter refuses an `INSERT` into a table with an enabled insert trigger
  (`0A000`) instead of writing past it.
- `POST`, `PATCH` and `DELETE /rest/v1/:table` and the MCP tool `heliosdb_insert` already ran as
  statements; tests now hold them to firing triggers and to failing the request on a trigger's
  exception.
- A physical standby does not fire a trigger again for the rows it applies.

Tests: `tests/trigger_rest_route.rs`, `tests/trigger_mcp_route.rs`, the tests of the data-route module,
`tests/physical_standby_embedded.rs`.
