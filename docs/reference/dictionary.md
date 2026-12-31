# The `hdb_*` dictionary

Generated from the registry by `tests/dict_views.rs`; do not edit by hand.
Conventions: `snake_case` names; the same thing has the same column name in every view (`schema_name`, `table_name`, `column_name`, `index_name`, `role_name`, `branch_name`, `database_name`, `created_at`, `owner`); booleans start with `is_` or `has_`; sizes are bytes in `*_bytes`; an unmeasured value is NULL, never 0. `hdb.x` is another spelling of `hdb_x`.

## `hdb_archive_gaps`

One row per interval the archive lacks

Columns: `history`, `epoch`, `from_sequence`, `to_sequence`, `reason`

## `hdb_archive_segments`

One row per archived WAL segment

Columns: `history`, `epoch`, `first_sequence`, `last_sequence`, `batches`, `bytes`, `first_observed_at`, `last_observed_at`, `sealed_at`, `state`, `path`, `sha256`

## `hdb_audit_log`

Tamper-evident audit log records in hash-chain sequence order (superuser only)

Columns: `seq`, `recorded_at`, `node_id`, `session_id`, `role_name`, `client_address`, `database_name`, `branch_name`, `event_class`, `statement`, `objects`, `outcome`, `rows_affected`, `prev_hash`, `hash`

## `hdb_audit_verify`

Verification report of the tamper-evident audit hash chain (superuser only)

Columns: `is_valid`, `records_verified`, `broken_segment`, `broken_line`, `reason`

## `hdb_backup_progress`

In-flight online BACKUP DATABASE operations with phase and byte progress

Columns: `backup_id`, `format`, `path`, `phase`, `bytes_written`, `tables_done`, `tables_total`, `started_at`

## `hdb_backups`

Completed, cancelled, and failed online and scheduled backups

Columns: `backup_id`, `started_at`, `finished_at`, `format`, `path`, `status`, `bytes`, `wal_lsn`, `encrypted`, `scheduled`, `error`

## `hdb_branches`

One row per branch, with its parent, state and statistics

Columns: `branch_name`, `branch_id`, `parent_branch`, `created_at`, `state`, `expires_at`, `label`, `fork_point_lsn`, `size_bytes`, `modified_keys`, `commit_count`, `last_modified_at`, `branch_mode`, `storage_status`, `live_bytes`, `delta_bytes`, `frozen_bytes`, `hwm_bytes`

## `hdb_code_languages`

Lists every tree-sitter grammar the indexer can parse

Columns: `name`, `source`

## `hdb_columns`

One row per column of every table, including internal tables

Columns: `table_catalog`, `schema_name`, `table_name`, `column_name`, `ordinal_position`, `column_default`, `is_nullable`, `data_type`, `udt_name`, `is_generated`, `generation_expression`, `is_identity`, `identity_generation`, `identity_start`, `identity_increment`, `identity_maximum`, `identity_minimum`, `identity_cycle`

## `hdb_community_partitions`

Partition membership counts and settle status for COMMUNITY-partitioned tables

Columns: `table_name`, `partition_name`, `community_partition`, `entities`, `row_count`, `settled`

## `hdb_community_rebalance`

Active progress and latest run metrics for COMMUNITY-partitioned tables

Columns: `table_name`, `edges_table`, `partitions`, `phase`, `edges_read`, `rows_moved`, `algorithm`, `nodes`, `edges`, `communities`, `modularity`, `cut_before`, `cut_after`, `rebalanced_at`, `unsettled_partitions`

## `hdb_constraints`

One row per constraint

Columns: `database_name`, `schema_name`, `constraint_name`, `table_name`, `constraint_type`

## `hdb_curve_partitions`

Space-filling curve partitions, row counts, settle status, and column zones

Columns: `parent_table`, `partition_name`, `cluster_id`, `curve`, `live_rows`, `settled`, `auto_split_rows`, `zones`

## `hdb_databases`

One row per database

Columns: `oid`, `database_name`, `encoding`, `collation`, `ctype`, `is_template`, `allows_connections`, `connection_limit`

## `hdb_dictionary`

Every system view and alias: its kind, the canonical view an alias reads, and its naming family

Columns: `name`, `kind`, `canonical`, `family`, `description`

## `hdb_encryption_status`

Envelope encryption hierarchy, active and retiring data keys, invocation counters, and re-encryption progress

Columns: `enabled`, `envelope_enabled`, `active_key_id`, `kek_fingerprint`, `key_id`, `state`, `fingerprint`, `invocations`, `invocation_warn_threshold`, `rotation_due`, `rotation_due_reason`, `reencrypt_percent`

## `hdb_features`

The Cargo features compiled into this binary, and what each provides

Columns: `name`, `compiled`, `source`

## `hdb_foreign_keys`

One row per foreign key: the constraint it is, the one it references, and its rules

Columns: `database_name`, `schema_name`, `constraint_name`, `referenced_schema_name`, `referenced_constraint_name`, `match_option`, `update_rule`, `delete_rule`

## `hdb_index_columns`

One row per key part of an index: a column, or an expression

Columns: `index_oid`, `schema_name`, `table_name`, `index_name`, `ordinal_position`, `column_name`, `expression`

## `hdb_indexes`

One row per index, ordinary and vector, with its definition

Columns: `oid`, `schema_name`, `table_name`, `index_name`, `method`, `is_unique`, `is_primary`, `key_count`, `definition`

## `hdb_locks`

One row per held or awaited relation, row, or advisory lock

Columns: `lock_kind`, `class_id`, `object_id`, `sub_id`, `session_id`, `session_locks`, `transaction_locks`, `lock_mode`, `pid`, `table_name`, `table_oid`, `row_id`, `is_granted`, `wait_started_at`, `blocking_pids`

## `hdb_materialized_views`

One row per materialized view, with staleness and last refresh

Columns: `schema_name`, `view_name`, `owner`, `is_populated`, `definition`, `status`, `last_refreshed_at`, `pending_changes`, `staleness_seconds`, `last_refresh_duration_ms`, `next_refresh_at`, `last_error`, `last_refresh_mode`

## `hdb_partition_tiers`

Lifecycle tier, vector precision, and live HNSW RAM usage per partition

Columns: `parent_table`, `partition_name`, `tier`, `precision`, `vector_index_count`, `vector_ram_bytes`, `policy`, `updated_at_unix_secs`

## `hdb_policies`

One row per row-level-security policy

Columns: `schema_name`, `table_name`, `policy_name`, `is_permissive`, `roles`, `command`, `using_expression`, `check_expression`

## `hdb_privileges`

One row per privilege granted on a table

Columns: `grantor`, `grantee`, `database_name`, `schema_name`, `table_name`, `privilege_type`, `is_grantable`

## `hdb_recovery_window`

The window the archive can recover

Columns: `enabled`, `archive_dir`, `configured_window_secs`, `effective_window_secs`, `oldest_retained_at`, `newest_sealed_at`, `segments`, `bytes_retained`, `max_bytes`, `disk_reserve_bytes`, `free_bytes`, `pruned_inside_window_total`, `shortened`, `state`

## `hdb_replication_nodes`

One row per node known to this node's replication

Columns: `node_id`, `address`, `state`, `sync_mode`, `current_lsn`, `flush_lsn`, `apply_lsn`, `lag_bytes`, `lag_ms`, `connected_at`, `last_heartbeat`

## `hdb_replication_status`

This node's replication state

Columns: `node_id`, `role`, `sync_mode`, `is_read_only`, `current_lsn`, `standby_count`, `primary_host`, `listen_addr`, `replication_port`, `started_at`

## `hdb_roles`

One row per role

Columns: `oid`, `role_name`, `is_superuser`, `has_inherit`, `has_create_role`, `has_create_database`, `has_login`, `has_replication`, `has_bypass_row_level_security`, `connection_limit`, `valid_until`

## `hdb_routine_parameters`

One row per parameter of a user function or procedure

Columns: `routine_oid`, `schema_name`, `routine_name`, `routine_kind`, `ordinal_position`, `parameter_name`, `parameter_mode`, `data_type`, `has_default`

## `hdb_routines`

One row per user function or procedure

Columns: `oid`, `schema_name`, `routine_name`, `routine_kind`, `owner`, `language`, `return_type`, `argument_types`, `argument_count`, `volatility`, `source`, `created_at`

## `hdb_schema_objects`

One row per user table, index, view, materialized view and trigger, with the SQL that creates it

Columns: `object_type`, `schema_name`, `object_name`, `table_name`, `rootpage`, `sql`, `is_temporary`

## `hdb_schemas`

One row per schema

Columns: `oid`, `database_name`, `schema_name`, `owner`

## `hdb_sequences`

One row per sequence

Columns: `schema_name`, `sequence_name`, `owner`, `data_type`, `start_value`, `min_value`, `max_value`, `increment_by`, `is_cycle`, `cache_size`, `last_value`

## `hdb_sessions`

One row per live session

Columns: `pid`, `database_name`, `role_name`, `application_name`, `client_address`, `client_port`, `listener`, `authentication_method`, `state`, `current_statement`, `started_at`, `state_changed_at`, `branch_name`, `transaction_started_at`, `statement_started_at`, `wait_event_type`, `wait_event`

## `hdb_settings`

One row per run-time parameter

Columns: `name`, `value`, `unit`, `category`, `description`, `context`, `value_type`, `source`, `min_value`, `max_value`, `allowed_values`, `default_value`, `reset_value`, `source_file`, `is_pending_restart`

## `hdb_shard_identity`

Cluster, shard, and node identity, authority epoch, writability, and capabilities

Columns: `cluster_id`, `shard_id`, `node_id`, `role`, `authority_epoch`, `writable`, `commit_position`, `shard_map_version`, `map_confirmed`, `capabilities`, `sync_state`, `min_acks`

## `hdb_shard_keys`

One row per declared shard-key column of a sharded user table

Columns: `table_schema`, `table_name`, `ordinal`, `column_name`, `data_type`, `key_family`, `hash`

## `hdb_shard_moves`

Active and historical online slot-range move and drop jobs on this node

Columns: `move_id`, `side`, `first_slot`, `last_slot`, `state`, `peer_shard_id`, `peer_node_id`, `peer_address`, `peer_epoch`, `started_at`, `updated_at`, `rows_copied`, `bytes_copied`, `pending_changes`, `source_position`, `handover_position`, `shard_map_version_after`, `standby_acknowledged`, `target_done`, `last_error`, `freeze_ms`, `no_server_ms`, `copy_ms`, `catchup_ms`, `handover_ms`, `abortable`, `abort_reason`

## `hdb_shard_rebalancer`

Automatic shard rebalancer leadership, skew evaluation, and last move status

Columns: `enabled`, `is_leader`, `last_check_at`, `last_move_id`, `planned_source`, `planned_target`, `planned_range`, `status`, `last_error`

## `hdb_shard_tables`

One row per user table with its sharding class and reference content version

Columns: `table_schema`, `table_name`, `class`, `shard_key`, `content_version`, `last_write_position`

## `hdb_shards`

One row per hash-slot range covering all 16,384 slots on this node

Columns: `shard_id`, `first_slot`, `last_slot`, `slot_count`, `state`, `shard_map_version`, `since_position`, `since_time`, `move_id`, `rows`, `bytes`

## `hdb_storage_stats`

Engine-level counters: one row per component and metric

Columns: `component`, `metric`, `value`

## `hdb_table_stats`

Per-table row count, MVCC history byte footprint, oldest readable snapshot, and retention setting

Columns: `table_name`, `row_count`, `history_version_keys`, `history_bytes`, `history_horizon`, `oldest_readable_scn`, `history_retention_secs`

## `hdb_tables`

One row per table, including the engine's internal tables

Columns: `oid`, `schema_name`, `table_name`, `kind`, `is_internal`, `owner`, `column_count`

## `hdb_tenants`

One row per tenant

Columns: `tenant_id`, `tenant_name`, `plan_id`, `isolation_mode`, `has_row_level_security`, `created_at`

## `hdb_triggers`

One row per trigger

Columns: `schema_name`, `trigger_name`, `table_name`, `timing`, `events`, `for_each`, `is_enabled`, `created_at`

## `hdb_types`

One row per type: built-in, domain, enum

Columns: `oid`, `type_name`, `type_kind`, `category`, `length_bytes`, `element_oid`, `base_type_oid`

## `hdb_vector_indexes`

One row per vector index, with its target table, state, HNSW parameters, quantization, and persistence

Columns: `table_name`, `column_name`, `index_name`, `vector_count`, `dimensions`, `state`, `m`, `ef_construction`, `ef_search`, `quantization`, `is_persistent`, `memory_bytes`

## `hdb_vector_partitions`

Learned Voronoi cluster centroids and routing metadata for VECTOR-partitioned tables

Columns: `parent_table`, `partition_name`, `cluster_id`, `metric`, `dimension`, `row_count`, `nprobe_default`, `auto_split_rows`, `centroid_initialized`, `settled`

## `hdb_views`

One row per view, with its definition

Columns: `schema_name`, `view_name`, `owner`, `definition`
