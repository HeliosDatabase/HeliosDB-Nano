### Added
- Three-surface administrative HA commands (`heliosdb-nano ha <verb>`, REPL `\ha` / `\admin ha <verb>`, and SQL over the admin socket) with SQLSTATE `42501` enforcement over non-admin TCP and `55000` explanations on embedded `EmbeddedDatabase`.
