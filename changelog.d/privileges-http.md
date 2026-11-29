**The HTTP API checks statements as the account that authenticated.**

A request to the HTTP API ran every statement as the server's own account,
whoever had authenticated: a role that could read one table over the
PostgreSQL wire could read and change everything over HTTP.

Now the account a request authenticates as (HTTP Basic, against the same
accounts as the PostgreSQL listener) is who its statements are checked as. A
role created with `CREATE ROLE` holds over HTTP exactly what it holds on the
wires: `POST /v1/branches/{branch}/query`, `POST /v1/branches/{branch}/execute`
and the table endpoints under `/rest/v1/{table}` answer `403` with the
PostgreSQL message (`permission denied for table orders`) for a statement the
role may not run, and a `REVOKE` reaches the next request. `current_user` and
`session_user` answer the account. A role that is not a superuser reaches those
SQL endpoints and nothing else: branch management, the vector and document
stores, agent memory, the sign-up API, `/rest/v1/rpc` and the MCP endpoint
answer `403` for it, because they are not statements a grant can describe.
`SET ROLE` on a request is refused with SQLSTATE `0A000`: a request keeps no
session a switch could last for.

Unchanged: `postgres`, a superuser role, and an account that names no role in
the catalog (the account given at start) keep full access to every endpoint. So
does a request on a listener that asks for no credential (`trust`, loopback by
default) unless it names a role in a Basic header, in which case it is checked
as that role, as on a `trust` wire listener. The MCP bearer token is the
server's own credential and is not tied to a role.

Tests: `tests/privilege_http.rs`.
