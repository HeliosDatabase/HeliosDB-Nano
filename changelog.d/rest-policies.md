### Security

- **Row-level security policies apply to user tokens over HTTP by default (Owner Decision 3).** On a table with `ENABLE ROW LEVEL SECURITY`, requests carrying the token of an app user (`Authorization: Bearer`, `apikey`, `x-api-key`, `/rest/v1` `apikey` query parameter, or WebSocket `apikey` / `token`) evaluate the policies for the role named in the token (`role` claim, or `sub` when absent; signed-up users carry `authenticated`, and the `anon` key carries `anon`). This applies across `/rest/v1/:table`, `/rest/v1/rpc`, GraphQL (`/graphql/v1`), the branch data API (`/v1/branches/:branch/tables/:table/data`), `query` and `execute` endpoints, `/v2` and `/v3` Hrana pipelines, Pinecone and DynamoDB APIs, `SpecTX` / `BranchGym` workers, and realtime events — even when the request also carries a server Basic account (`X-HeliosDB-Authorization: Basic …`). The Basic account continues to govern endpoint access and `GRANT`s; `[api] enforce_token_roles` remains `false` by default and gates running the full request as the token's role for `GRANT`s and endpoint permissions. `service_role` tokens, requests without a token, tables without RLS, and `SECURITY DEFINER` routines (which still run with their owner's row rights) are unaffected, and `owner_id` / `user_id` column scoping remains enforced on top. See [Policies for App Users](docs/guides/baas.md#policies-for-app-users).
  - **Check before upgrading** if requests with user tokens access tables with `ENABLE ROW LEVEL SECURITY`:
    - Ensure every role named by tokens exists (`SELECT rolname FROM pg_roles`), including `authenticated` and `anon`. Tokens naming an unknown role, a superuser, a `BYPASSRLS` role, or a reserved name (`postgres`, `helios`, `public`) are never exempt and receive `PUBLIC` policies only (no rows and refused writes if none match).
    - Ensure each RLS-enabled table defines matching read and write policies for those roles (`SELECT * FROM pg_policies`).
    - Update policies comparing `current_user` (or `current_role` / `user`): inside policy expressions and policy subqueries, `current_user` now evaluates to the token's role rather than the server Basic account (`DEFAULT current_user`, direct statements, and functions called by a policy still see the request's database account).
    - Update clients for refused rows: RLS policy violations over HTTP now return status **`403`** with code **`42501`** (previously `409`).

### Added

- **Verified JWT settings in policies and SQL:** `current_setting('request.jwt.claim.sub', true)`, `current_setting('request.jwt.claim.role', true)`, and `current_setting('request.jwt.claims', true)` read directly from the request's verified token and cannot be overridden by `SET` while a token is present. (`auth.uid()`, `auth.role()`, and `auth.jwt()` are not built-ins; use `current_setting(...)`.)

### Changed

- **Atomic multi-row inserts under RLS:** JSON arrays sent to `/rest/v1/:table` and `objects` arrays in GraphQL `insert_*` mutations execute as one multi-tuple `INSERT` statement when an `INSERT` policy applies for a token user, so a refused row leaves none of the others behind (and duplicate columns return `42701`).
- **Hrana baton caller binding:** A `/v2` or `/v3` Hrana stream baton is accepted only from the same token user (`sub` and `role`) that opened the stream, not from other users sharing the same role or Basic account.
- **Branch comparisons omit RLS tables for user tokens:** Branch `diff`, `patch`, and `conflicts` endpoints, proposal diffs/conflicts, `MERGE BRANCH ... WITH (dry_run = true)`, and `hdb_branch_diff*` SQL functions omit tables governed by a `SELECT` RLS policy when invoked with an app user's token.
- **Protocol routes fail closed on unreadable tokens:** When `[api] enforce_token_roles` is `false`, protocol routes that emit protocol-specific auth errors still bind unverified tokens to an empty `nobody` identity until rejected so protected rows cannot be read.

Tests: `tests/rls_http_tokens.rs`, `tests/baas_http_surface_tests.rs`, `privileges::request::tests`.
