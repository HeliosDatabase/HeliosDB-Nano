**Removed unadvertised dead modules and deprecated no-op Cargo feature flags**

Removed unreachable internal modules (`protocols::oracle`, `wasm`, `sync`, `multi_tenant`, `sql::explain_distributed`, `ab_testing`, `cli::import_export`, and unused MySQL compatibility stubs) along with `[sync]` configuration keys and deprecated feature aliases (`ha-tier2`, `ha-tier3`, `ha-dedup`, `ha-branch-replication`, `ha-ab-testing`, `simd`, `sync-experimental`). `ha-full` remains an alias for `ha-tier1`.
