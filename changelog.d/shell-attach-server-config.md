**`repl --server-config` opens a data directory written with encryption at rest**

`repl --config` reads shell settings only, so the shell could not open a data directory created with `[encryption]` enabled. `repl -d DIR --server-config FILE` (same TOML as `start`) now applies that file's storage and `[encryption]` settings, as `dump --config` does since 4.42.0; without it the error names the option.

Tests: `tests/shell_attach.rs`.
