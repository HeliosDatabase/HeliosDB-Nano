### Added
- Automatic shard rebalancer (`[shard] rebalancer_enabled`, `rebalance_interval_secs`, `rebalance_imbalance_percent`, `rebalance_metric`, `rebalance_max_batch_slots`, `peers`), `ALTER SHARD REBALANCER ENABLE | DISABLE | STEP | CHECK`, single-coordinator election across healthy primaries, and live leadership/skew status in `hdb_shard_rebalancer`.
