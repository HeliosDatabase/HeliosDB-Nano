//! Implementation of dump/restore traits for EmbeddedDatabase

use crate::storage::dump::partition_links::{LinkEnds, LINKS_RECORD};
use crate::storage::dump::{
    DatabaseInterface, DatabaseRestoreInterface, DumpSnapshot, IndexDump, IndexMetadata, RestoreValidation,
    SchemaObjects, SequenceDump, ViewDump,
};
use crate::{EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// How many offending keys a single constraint contributes to the restore
/// validation error. Enough to diagnose, bounded so a wholly-invalid table
/// cannot produce a megabyte-long message.
const MAX_REPORTED_VIOLATIONS: usize = 10;

thread_local! {
    /// Non-fatal notes from a restore's constraint phases, drained into
    /// `RestoreReport::validation_warnings` by `take_restore_warnings`.
    ///
    /// A thread-local rather than a field on `EmbeddedDatabase`: a restore runs
    /// start to finish on the calling thread (`DumpManager::restore_from_dump`
    /// drives phases A, B and C inline), so notes can never cross between
    /// concurrent restores on different threads, and the database handle keeps
    /// its shape.
    static RESTORE_WARNINGS: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Record a non-fatal restore note.
fn note_restore_warning(message: String) {
    // Logged once, by `DumpManager::restore_from_dump_stats`, when it drains
    // these into the report.
    RESTORE_WARNINGS.with(|w| w.borrow_mut().push(message));
}

/// `column = value, …` for the FK columns of one offending row.
fn fk_key_repr(columns: &[String], values: &[Value]) -> String {
    columns
        .iter()
        .zip(values.iter())
        .map(|(c, v)| format!("{c}={v}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A short identifier for one offending row: its PRIMARY KEY columns, or the
/// first column when the table has no primary key.
fn row_key_repr(schema: &Schema, row: &Tuple) -> String {
    let mut key_columns: Vec<usize> = schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, c)| c.primary_key)
        .map(|(i, _)| i)
        .collect();
    if key_columns.is_empty() {
        key_columns.push(0);
    }
    key_columns
        .into_iter()
        .filter_map(|i| {
            schema
                .columns
                .get(i)
                .zip(row.values.get(i))
                .map(|(c, v)| format!("{}={}", c.name, v))
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// `1 row` / `N rows`.
fn rows_phrase(n: u64) -> String {
    if n == 1 {
        "1 row".to_string()
    } else {
        format!("{n} rows")
    }
}

/// The verb that agrees with [`rows_phrase`]: "1 row REFERENCES", "2 rows
/// REFERENCE".
fn references_verb(n: u64) -> &'static str {
    if n == 1 {
        "references"
    } else {
        "reference"
    }
}

/// Why a violation found under `--no-validate` is only a warning.
const LENIENT_REASON: &str =
    "the restore was asked not to validate constraints (--no-validate), so the rows were kept as they are";

/// Why an FK violation does NOT fail the restore, or `None` when it does.
///
/// These are exactly the non-fatal cases `check_fk_constraints_on_write`
/// honours on the write path (`lib.rs`, the `Audit` / `LockFree` arm that calls
/// `record_fk_violation` and continues), plus the operator's explicit
/// `--no-validate`. Without them a database that legitimately holds violating
/// rows — `audit` mode is a documented, shipped mode
/// (docs/guides/fk_validation_modes.md: "accept writes, log violations") —
/// could be dumped but never restored, which is the one outcome a backup
/// feature must not have.
fn fk_violation_is_non_fatal(
    fk: &crate::sql::ForeignKeyConstraint,
    mode: crate::FkValidationMode,
    validation: RestoreValidation,
) -> Option<&'static str> {
    if fk.enforcement == crate::sql::ConstraintEnforcement::LockFree {
        Some(
            "the constraint is LOCK-FREE, so the write path accepts such rows and records them in \
             pg_log_violations rather than rejecting them",
        )
    } else if mode == crate::FkValidationMode::Audit {
        Some(
            "helios.fk_validation = 'audit' on this session, so the write path accepts such rows and \
             records them in pg_log_violations rather than rejecting them",
        )
    } else if validation.is_lenient() {
        Some(LENIENT_REASON)
    } else {
        None
    }
}

/// The warning for a CHECK this build could not evaluate. Not fatal: the
/// constraint IS registered, and the same failure rejects new writes.
fn unevaluable_check_warning(table: &str, constraint: &str, reason: &str) -> String {
    format!(
        "{table}.{constraint}: the CHECK expression could not be evaluated during restore validation \
         ({reason}); the constraint was registered and still applies to new writes"
    )
}

/// How one FOREIGN KEY's parent side is probed during phase C — built ONCE per
/// constraint.
enum ParentProbe {
    /// The parent has a single-column ART index covering the referenced
    /// column: reuse the write path's own O(log N) lookup
    /// (`check_referencing_rows_exist`), deduplicated per distinct child key.
    WritePath,
    /// No usable index — every composite FK, and any single-column FK whose
    /// parent column is unindexed. The parent's referenced-column tuples are
    /// encoded ONCE into a set.
    ///
    /// This is the difference between a restore that finishes and one that does
    /// not: `check_referencing_rows_exist` takes its ART fast path only for a
    /// SINGLE-column key, so a composite FK fell back to a fresh full parent
    /// scan PER DISTINCT CHILD KEY (500 k distinct keys x a 500 k-row parent =
    /// 2.5e11 comparisons and 500 k full-table materialisations).
    ///
    /// Carries the parent SCHEMA (probe keys must be encoded through the same
    /// coercion the stored keys were) and one entry per parent row.
    Keys(Schema, std::collections::HashSet<Vec<u8>>),
}

impl EmbeddedDatabase {
    /// Build the phase-C probe for one FK. `Ok(None)` means the parent does not
    /// have the referenced columns at all, so its rows cannot be validated.
    fn build_parent_probe(&self, fk: &crate::sql::ForeignKeyConstraint) -> Result<Option<ParentProbe>> {
        // A degenerate record (no referenced columns, or a different arity from
        // the child columns) keeps the write path's own handling rather than
        // inventing a second interpretation of it.
        if fk.references_columns.is_empty() || fk.references_columns.len() != fk.columns.len() {
            return Ok(Some(ParentProbe::WritePath));
        }
        if let (1, Some(column)) = (fk.references_columns.len(), fk.references_columns.first()) {
            if self
                .storage
                .art_indexes()
                .find_column_index(&fk.references_table, column)
                .is_some()
            {
                // Cheaper than materialising the parent: the write path's own
                // index lookup, once per distinct child key.
                return Ok(Some(ParentProbe::WritePath));
            }
        }

        let parent_schema = self.storage.catalog().get_table_schema(&fk.references_table)?;
        let Some(positions) = fk
            .references_columns
            .iter()
            .map(|c| {
                parent_schema
                    .columns
                    .iter()
                    .position(|pc| pc.name.eq_ignore_ascii_case(c))
            })
            .collect::<Option<Vec<usize>>>()
        else {
            return Ok(None);
        };

        let mut parent_rows = Vec::new();
        for holder in crate::sql::partition_plan::tables_with_rows_of(&self.storage, &fk.references_table)? {
            let columns = self.storage.catalog().get_table_schema(&holder)?;
            parent_rows.extend(self.storage.scan_table_with_schema(&holder, &columns)?);
        }
        let mut keys: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::with_capacity(parent_rows.len());
        for row in &parent_rows {
            let mut values: Vec<Value> = Vec::with_capacity(positions.len());
            for &i in &positions {
                // A NULL parent key can never satisfy a probe — a child row
                // with a NULL in any FK column is skipped before it probes at
                // all (MATCH SIMPLE) — and leaving it out keeps a NULL from
                // ever encoding into the same bytes as some real value.
                match row.values.get(i) {
                    Some(Value::Null) | None => break,
                    Some(v) => values.push(v.clone()),
                }
            }
            if values.len() != positions.len() {
                continue;
            }
            let key = Self::encode_fk_key(&parent_schema, &fk.references_columns, &values);
            keys.insert(key);
        }
        Ok(Some(ParentProbe::Keys(parent_schema, keys)))
    }

    /// Encode one FK key the way BOTH sides of the probe must see it.
    ///
    /// The values are first coerced to the PARENT's declared column types with
    /// the same `coerce_fk_probe_values` the write path applies before its ART
    /// lookup — `encode_key` is type-width sensitive (Int4 is 4 bytes, Int8 is
    /// 8, NUMERIC is another encoding entirely), so a cross-type FK (int8 child
    /// to int4 parent) would otherwise report a phantom violation. Running the
    /// parent's own key values through the same function keeps the two sides
    /// consistent by construction instead of by inspection.
    fn encode_fk_key(parent_schema: &Schema, parent_columns: &[String], values: &[Value]) -> Vec<u8> {
        let normalised = Self::coerce_fk_probe_values(parent_schema, parent_columns, values);
        crate::storage::ArtIndexManager::encode_key(&normalised)
    }
}

impl DatabaseInterface for EmbeddedDatabase {
    fn list_tables(&self) -> Result<Vec<String>> {
        let catalog = self.storage.catalog();
        catalog.list_tables()
    }

    /// A read-only storage transaction: its snapshot is the dump's commit point
    /// and it keeps the versions it reads from the version collector until the
    /// dump ends (dropped uncommitted, it writes nothing). Without version
    /// history there is no older version to read, so current rows are read.
    fn open_dump_snapshot(&self) -> Result<Option<DumpSnapshot>> {
        if !self.storage.config().storage.time_travel_enabled {
            return Ok(None);
        }
        let txn = self.storage.begin_transaction()?;
        Ok(Some(DumpSnapshot::new(txn.snapshot_id(), Box::new(txn))))
    }

    fn scan_table_at_dump_snapshot(&self, table: &str, snapshot: Option<&DumpSnapshot>) -> Result<Vec<Tuple>> {
        let rows = match snapshot {
            None => self.storage.scan_table(table)?,
            // On a standby the transaction has the snapshot, not the timestamp.
            Some(snapshot) if self.storage.is_physical_standby() => {
                let view = snapshot
                    .hold()
                    .downcast_ref::<crate::storage::Transaction>()
                    .and_then(crate::storage::Transaction::store_view)
                    .ok_or_else(|| Error::storage("the dump has no snapshot of this standby"))?;
                self.storage.scan_table_in_view(table, &view)?
            }
            Some(snapshot) => {
                // A table no commit touched after the snapshot reads its current rows
                // (the same gate in-transaction readers use); re-checked after the scan.
                let unchanged = || {
                    self.storage
                        .write_watermarks_arc()
                        .get(table)
                        .is_some_and(|wm| wm.load(std::sync::atomic::Ordering::Acquire) <= snapshot.timestamp)
                };
                if unchanged() {
                    let cur = self.storage.scan_table(table)?;
                    if unchanged() {
                        cur
                    } else {
                        let mut snap_rows = self
                            .storage
                            .scan_table_at_transaction_snapshot(table, snapshot.timestamp)?;
                        snap_rows.sort_by_key(|t| t.row_id);
                        snap_rows
                    }
                } else {
                    let mut snap_rows = self
                        .storage
                        .scan_table_at_transaction_snapshot(table, snapshot.timestamp)?;
                    snap_rows.sort_by_key(|t| t.row_id);
                    snap_rows
                }
            }
        };
        if !self.storage.shard_state().is_sharded_node() || crate::shard::pins::allow_foreign_slots_enabled() {
            return Ok(rows);
        }
        let crate::storage::shard_catalog::TableShardClass::Sharded(info) =
            crate::storage::shard_catalog::table_shard_class(&self.storage, table)?
        else {
            return Ok(rows);
        };
        let view = self.storage.shard_state().map.load();
        let mut visible = Vec::with_capacity(rows.len());
        for row in rows {
            if view.version > 0 && view.confirmed {
                let slot = crate::shard::guard::slot_for_tuple(&info, &row)?;
                if view.slot_state(slot).is_served() {
                    visible.push(row);
                }
            }
        }
        Ok(visible)
    }

    fn get_table_schema(&self, table: &str) -> Result<Schema> {
        let catalog = self.storage.catalog();
        catalog.get_table_schema(table)
    }

    fn scan_table(&self, table: &str) -> Result<Vec<Tuple>> {
        self.scan_table_at_dump_snapshot(table, None)
    }

    fn get_table_indexes(&self, table: &str) -> Result<Vec<IndexMetadata>> {
        // Get vector indexes from the vector index manager
        let vector_indexes = self.storage.vector_indexes();
        let all_metadata = vector_indexes.list_all_metadata();

        // Filter indexes for this specific table and convert to IndexMetadata
        let indexes: Vec<IndexMetadata> = all_metadata
            .into_iter()
            .filter(|meta| meta.table_name == table)
            .map(|meta| {
                let index_type = match &meta.index_type {
                    crate::storage::VectorIndexType::Standard(_) => "hnsw",
                    crate::storage::VectorIndexType::Quantized(_) => "hnsw_pq",
                    crate::storage::VectorIndexType::Persistent(cfg) => {
                        if cfg.pq_enabled {
                            "persistent_hnsw_pq"
                        } else {
                            "persistent_hnsw"
                        }
                    }
                };
                IndexMetadata {
                    name: meta.name,
                    index_type: index_type.to_string(),
                    columns: vec![meta.column_name],
                    is_unique: false, // Vector indexes are not unique constraint indexes
                }
            })
            .collect();

        Ok(indexes)
    }

    /// The table's FK / CHECK / UNIQUE records — the side record `Schema` does
    /// not carry, and which a v1 dump therefore dropped entirely (HDB-003).
    fn get_table_constraints(&self, table: &str) -> Result<crate::sql::TableConstraints> {
        let catalog = self.storage.catalog();
        catalog.load_table_constraints(table)
    }

    fn get_partitions(&self) -> Result<Vec<crate::storage::dump::PartitionDump>> {
        use crate::storage::partition_catalog as partitions;
        let mut out = Vec::new();
        for table in self.storage.catalog().list_tables()? {
            let key = partitions::key_record(&self.storage, &table)?;
            let parent = partitions::parent_of(&self.storage, &table)?;
            if key.is_none() && parent.is_none() {
                continue;
            }
            let bound = match &parent {
                Some(_) => partitions::bound_text(&self.storage, &table)?,
                None => None,
            };
            out.push(crate::storage::dump::PartitionDump {
                strategy: key.as_ref().map(|k| k.key.strategy.keyword().to_string()),
                key_columns: key.as_ref().map(|k| k.key.columns.clone()).unwrap_or_default(),
                unrouted_rows: key.as_ref().is_some_and(|k| k.unrouted_rows),
                parent,
                bound,
                table,
            });
        }
        Ok(out)
    }

    fn get_partition_records(&self) -> Result<Vec<crate::storage::dump::PartitionRecordsDump>> {
        use crate::storage::partition_catalog as partitions;
        let ends = LinkEnds::read(&self.storage, &self.trigger_registry)?;
        let mut out = Vec::new();
        for table in self.storage.catalog().list_tables()? {
            let mut records = match partitions::key_record(&self.storage, &table)? {
                Some(rec) => {
                    let mut r = partitions::dumped_records(&self.storage, &table)?;
                    if rec.community_spec.is_some() {
                        let head = partitions::community_head_uncached(&self.storage, &table)?;
                        if head.map != 0 {
                            let pairs = crate::storage::partition_community::scan_map(&self.storage, head.map)?;
                            for chunk in pairs.chunks(1_000_000) {
                                let bytes = bincode::serialize(chunk)
                                    .map_err(|e| Error::storage(format!("community map dump: {e}")))?;
                                r.push(("community_map".to_string(), bytes));
                            }
                        }
                    }
                    r
                }
                None => Vec::new(),
            };
            // Also when it has none: a restore looks for them only if the dump does not say.
            if partitions::parent_of(&self.storage, &table)?.is_some() {
                records.push(ends.of(&table)?.to_record()?);
            }
            if !records.is_empty() {
                out.push(crate::storage::dump::PartitionRecordsDump { table, records });
            }
        }
        Ok(out)
    }

    fn get_partition_links(&self) -> Result<Vec<crate::storage::dump::PartitionLinksDump>> {
        let ends = LinkEnds::read(&self.storage, &self.trigger_registry)?;
        let mut out = Vec::new();
        for table in self.storage.catalog().list_tables()? {
            if crate::storage::partition_catalog::parent_of(&self.storage, &table)?.is_some() {
                out.push(ends.of(&table)?);
            }
        }
        Ok(out)
    }

    fn get_rule_statements(&self) -> Result<Vec<(String, Vec<String>)>> {
        use crate::storage::dump::sql_text::{quote_ident, quote_table_name};
        let mut out: Vec<(String, Vec<String>)> = Vec::new();
        for rule in self.storage.catalog().list_all_rules()? {
            // A dropped view leaves its rules behind.
            if !self.storage.catalog().table_exists(&rule.table_name)?
                && !self.storage.view_catalog().view_exists(&rule.table_name)?
            {
                continue;
            }
            let (name, table) = (quote_ident(&rule.name), quote_table_name(&rule.table_name));
            let condition = rule.where_sql.map(|w| format!(" WHERE {w}")).unwrap_or_default();
            let action = match rule.actions_sql.as_slice() {
                [] => "NOTHING".to_string(),
                [action] => action.clone(),
                several => format!("({})", several.join("; ")),
            };
            let mut statements = vec![format!(
                "CREATE RULE {name} AS ON {} TO {table}{condition} DO {} {action}",
                rule.event,
                if rule.instead { "INSTEAD" } else { "ALSO" }
            )];
            let state = match rule.enabled {
                'D' => Some("DISABLE"),
                'R' => Some("ENABLE REPLICA"),
                'A' => Some("ENABLE ALWAYS"),
                _ => None,
            };
            statements.extend(state.map(|state| format!("ALTER TABLE {table} {state} RULE {name}")));
            out.push((rule.table_name, statements));
        }
        Ok(out)
    }

    fn get_access_lines(&self) -> Result<Vec<(Option<String>, String)>> {
        use crate::privileges::{access::BOOTSTRAP_SUPERUSER, catalog as grants};
        let catalog = self.storage.catalog();
        let mut out = Vec::new();
        for role in catalog.list_roles()? {
            out.push((
                None,
                format!("role {}, which must exist if a policy or a view names it", role.name),
            ));
        }
        for acl in catalog.list_acls()? {
            let privileges = |suffix: &str| {
                let each: Vec<String> = acl.privileges.iter().map(|(p, _)| format!("{p}{suffix}")).collect();
                each.join(", ")
            };
            let to = if acl.privileges.iter().any(|(_, grantable)| *grantable) {
                format!("{} WITH GRANT OPTION", acl.grantee)
            } else {
                acl.grantee.clone()
            };
            let (kind, object) = acl
                .object_name
                .split_once(grants::SEP)
                .unwrap_or((acl.object_type.as_str(), acl.object_name.as_str()));
            let (table, line) = match acl.object_type.as_str() {
                grants::OWNER if acl.grantee == BOOTSTRAP_SUPERUSER => continue,
                grants::OWNER => (
                    (kind == grants::TABLE).then_some(object),
                    format!("ALTER {} {object} OWNER TO {}", kind.to_uppercase(), acl.grantee),
                ),
                // Of a column the name is `(table, column)`.
                grants::COLUMN => (
                    Some(kind),
                    format!("GRANT {} ON {kind} TO {to}", privileges(&format!(" ({object})"))),
                ),
                grants::MEMBER => (None, format!("GRANT {object} TO {}", acl.grantee)),
                grants::NODEFAULT => (
                    None,
                    format!(
                        "REVOKE {} ON {} {object} FROM PUBLIC",
                        privileges(""),
                        kind.to_uppercase()
                    ),
                ),
                kind => (
                    (kind == grants::TABLE).then_some(object),
                    format!("GRANT {} ON {} {object} TO {to}", privileges(""), kind.to_uppercase()),
                ),
            };
            out.push((table.map(str::to_string), line));
        }
        Ok(out)
    }

    fn get_partition_declaration(
        &self,
        table: &str,
        postgres: bool,
    ) -> Result<Option<crate::storage::partition_catalog::PartitionDeclaration>> {
        crate::storage::partition_catalog::declaration(&self.storage, table, postgres)
    }

    fn get_shard_tables(&self) -> Result<Vec<crate::storage::dump::ShardTableDump>> {
        use crate::storage::shard_catalog;
        let mut out = Vec::new();
        for table in self.storage.catalog().list_tables()? {
            if let Some(rec) = shard_catalog::key_record(&self.storage, &table)? {
                out.push(crate::storage::dump::ShardTableDump {
                    table,
                    key_columns: rec.columns,
                    is_local: false,
                });
            } else if matches!(
                shard_catalog::class_record(&self.storage, &table)?,
                Some(shard_catalog::StoredShardClass::Local)
            ) {
                out.push(crate::storage::dump::ShardTableDump {
                    table,
                    key_columns: Vec::new(),
                    is_local: true,
                });
            }
        }
        Ok(out)
    }

    /// v10.12: everything a restore needs beyond tables, rows and constraints.
    fn get_schema_objects(&self) -> Result<SchemaObjects> {
        let catalog = self.storage.catalog();
        let tables = catalog.list_tables()?;
        let listed: std::collections::HashSet<&str> = tables.iter().map(String::as_str).collect();
        let mut objects = SchemaObjects::default();

        // Sequences, with the value last handed out: the live counter when
        // this process served one, else the durable high-water mark (which may
        // sit up to CACHE-1 past it — a gap, never a duplicate).
        for def in catalog.list_sequences()? {
            let last_value = match crate::sql::sequences::peek_last_served_on(&self.storage, &def.name) {
                Some(v) => Some(v),
                None => match crate::serial_columns::position_of(&self.storage, &def)? {
                    Some(st) if st.is_called => Some(st.last_reserved),
                    _ => None,
                },
            };
            objects.sequences.push(SequenceDump {
                name: def.name,
                data_type: def.data_type,
                start_value: def.start_value,
                increment_by: def.increment_by,
                min_value: def.min_value,
                max_value: def.max_value,
                cache: def.cache,
                cycle: def.cycle,
                last_value,
            });
        }

        for table in &tables {
            // With how they were declared, and every other column that has a
            // sequence to itself.
            let mut identity = catalog.identity_record(table)?;
            let schema = catalog.get_table_schema(table)?;
            for column in &schema.columns {
                if !crate::serial_columns::is_recorded(&identity, &column.name)
                    && crate::serial_columns::own_sequence(&catalog, table, column)?.is_some()
                {
                    identity.push(column.name.clone());
                }
            }
            if !identity.is_empty() {
                objects.identity_columns.push((table.clone(), identity));
            }
        }

        // The stored comments, as the statements that make them again.
        objects.comments = crate::comments::comment_dump_entries(&self.storage)?;

        // User indexes and plain views.
        let (indexes, views) = user_index_and_view_dumps(&self.storage, &listed, &mut objects.not_carried)?;
        objects.indexes = indexes;
        objects.views = views;

        // Row-level security: every table's policies and switches.
        for table in &tables {
            let statements = crate::rls::dump::statements(&self.storage, &|name| name == table)?;
            if !statements.is_empty() {
                objects.row_security.push(crate::storage::dump::RowSecurityDump {
                    table: table.clone(),
                    statements,
                });
            }
        }

        // Views with a recorded owner, and views read with their owner's rights.
        for (view, statements) in crate::rls::view::dump_statements(&self.storage)? {
            objects.row_security.push(crate::storage::dump::RowSecurityDump {
                table: view,
                statements,
            });
        }

        // Materialized views are carried in the format-v4 `OBJS` section (`get_extended_objects`).
        // Triggers travel as statements (`get_trigger_statements`); listed
        // here are only the ones a dump cannot carry.
        objects.not_carried.extend(self.trigger_dump()?.1);
        Ok(objects)
    }

    fn get_trigger_statements(&self) -> Result<Vec<crate::storage::dump::TriggerDump>> {
        Ok(self.trigger_dump()?.0)
    }

    fn active_backup_dek(&self) -> Option<[u8; 32]> {
        self.storage
            .key_manager_ref()
            .and_then(|km| km.active_data_key().ok().map(|(_, dek)| dek))
    }

    fn backup_keys(&self) -> Option<crate::crypto::BackupKeyring> {
        self.storage.key_manager_ref().map(|km| km.backup_keyring())
    }

    fn get_extended_objects(
        &self,
        extra: &crate::storage::dump::DumpExtraOptions,
        snapshot: Option<&DumpSnapshot>,
    ) -> Result<crate::storage::dump::ExtendedDumpObjects> {
        use crate::storage::dump::{ExtendedDumpObjects, MaterializedViewDump};
        use crate::storage::time_travel::bounded_read_options;
        use rocksdb::{Direction, IteratorMode};

        let mut out = ExtendedDumpObjects::default();
        let db = self.storage.db();

        let scan_logical_prefix = |prefix: &[u8], dest: &mut Vec<(Vec<u8>, Vec<u8>)>| -> Result<()> {
            for item in db.iterator_opt(
                IteratorMode::From(prefix, Direction::Forward),
                bounded_read_options(prefix),
            ) {
                let (k, _) = item.map_err(|e| Error::storage(format!("dump prefix scan failed: {e}")))?;
                if !k.starts_with(prefix) {
                    break;
                }
                let k_vec = k.to_vec();
                if let Some(plain) = self.storage.get(&k_vec)? {
                    dest.push((k_vec, plain));
                }
            }
            Ok(())
        };

        for prefix in [
            b"meta:schema:".as_slice(),
            b"meta:database:".as_slice(),
            b"meta:enum_type:".as_slice(),
            b"meta:tenant:".as_slice(),
            b"meta:tenantplan:".as_slice(),
            b"meta:function:".as_slice(),
            b"meta:procedure:".as_slice(),
        ] {
            scan_logical_prefix(prefix, &mut out.pre_schema_records)?;
        }
        if !extra.no_roles {
            scan_logical_prefix(b"meta:role:", &mut out.pre_schema_records)?;
            let role_oid_key = b"meta:role_oid_next".to_vec();
            if let Some(role_oid) = self.storage.get(&role_oid_key)? {
                out.pre_schema_records.push((role_oid_key, role_oid));
            }
        }

        for prefix in [
            b"meta:acl:".as_slice(),
            b"meta:relowner:".as_slice(),
            b"meta:viewsec:".as_slice(),
            b"meta:rule:".as_slice(),
        ] {
            scan_logical_prefix(prefix, &mut out.post_schema_records)?;
        }

        if let Ok(mvs) = self.storage.mv_catalog().list_views() {
            for mv_name in mvs {
                let mv_key = format!("meta:mv:{mv_name}").into_bytes();
                if let Some(meta_bytes) = self.storage.get(&mv_key)? {
                    let mv_meta = self.storage.mv_catalog().get_view(&mv_name)?;
                    let data_table = format!("__mv_{mv_name}");
                    let rows = if extra.refresh_mvs_on_restore {
                        Vec::new()
                    } else {
                        self.scan_table_at_dump_snapshot(&data_table, snapshot)
                            .unwrap_or_default()
                    };
                    out.materialized_views.push(MaterializedViewDump {
                        name: mv_name,
                        metadata_bytes: meta_bytes,
                        data_table,
                        schema: mv_meta.schema,
                        rows,
                        refresh_on_restore: extra.refresh_mvs_on_restore,
                    });
                }
            }
        }

        if extra.with_settings {
            if let Some(dir) = self.storage.data_dir() {
                let auto_path = dir.join(crate::runtime_config::AUTO_CONF_FILE);
                if auto_path.exists() {
                    if let Ok(contents) = std::fs::read_to_string(&auto_path) {
                        out.alter_system_toml = Some(contents);
                    }
                }
            }
        }

        if extra.with_branches {
            let reg_key = b"branch:registry".to_vec();
            if let Some(reg) = self.storage.get(&reg_key)? {
                out.branch_records.push((reg_key, reg));
            }
            for prefix in [
                b"branch:meta:".as_slice(),
                b"branch:children:".as_slice(),
                b"bmeta:".as_slice(),
                b"bdata:".as_slice(),
                b"bdel:".as_slice(),
                b"bfrz:".as_slice(),
            ] {
                for item in db.iterator_opt(
                    IteratorMode::From(prefix, Direction::Forward),
                    bounded_read_options(prefix),
                ) {
                    let (k, raw_v) = item.map_err(|e| Error::storage(format!("dump branch scan failed: {e}")))?;
                    if !k.starts_with(prefix) {
                        break;
                    }
                    let plain = crate::storage::tde::open_ref(self.storage.key_manager_ref(), &k, &raw_v)?;
                    out.branch_records.push((k.to_vec(), plain.into_owned()));
                }
            }
        }

        if let Some(since_ts) = extra.history_since {
            for prefix in [
                b"snapshot:".as_slice(),
                b"v:".as_slice(),
                b"v_idx:".as_slice(),
                b"cath:".as_slice(),
            ] {
                for item in db.iterator_opt(
                    IteratorMode::From(prefix, Direction::Forward),
                    bounded_read_options(prefix),
                ) {
                    let (k, raw_v) = item.map_err(|e| Error::storage(format!("dump history scan failed: {e}")))?;
                    if !k.starts_with(prefix) {
                        break;
                    }
                    // Filter `v:` and `snapshot:` by `since_ts`.
                    let include = if k.starts_with(b"v:") {
                        k.iter()
                            .rposition(|&b| b == b':')
                            .and_then(|pos| k.get(pos + 1..))
                            .and_then(|b| std::str::from_utf8(b).ok())
                            .and_then(|s| s.parse::<u64>().ok())
                            .is_some_and(|ts| ts >= since_ts)
                    } else if let Some(rest) = k.strip_prefix(b"snapshot:") {
                        std::str::from_utf8(rest)
                            .ok()
                            .and_then(|s| s.parse::<u64>().ok())
                            .is_some_and(|ts| ts >= since_ts)
                    } else {
                        true
                    };
                    if include {
                        let plain = crate::storage::tde::open_ref(self.storage.key_manager_ref(), &k, &raw_v)?;
                        out.history_records.push((k.to_vec(), plain.into_owned()));
                    }
                }
            }
        }

        Ok(out)
    }
}

/// The user indexes and plain views of `storage`, as the statements that make
/// them again: what a dump writes, and the `sql` text the SQLite catalog
/// names show. Indexes on tables outside `listed` are skipped; what cannot be
/// written as SQL goes to `not_carried`.
pub fn user_index_and_view_dumps(
    storage: &crate::storage::StorageEngine,
    listed: &std::collections::HashSet<&str>,
    not_carried: &mut Vec<String>,
) -> Result<(Vec<IndexDump>, Vec<ViewDump>)> {
    use crate::storage::dump::sql_text::quote_ident;
    let catalog = storage.catalog();
    let mut indexes = Vec::new();
    let mut view_dumps = Vec::new();
    // User indexes from their durable definitions. A name a UNIQUE
    // constraint owns is carried by the table DDL already.
    let mut vector_names: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut vectors = storage.vector_indexes().list_all_metadata();
    vectors.sort_by(|a, b| a.table_name.cmp(&b.table_name).then(a.name.cmp(&b.name)));
    for (name, definition) in catalog.list_index_definitions()? {
        if !listed.contains(definition.table_name.as_str()) {
            continue;
        }
        let constraint_names: Vec<String> = catalog
            .load_table_constraints(&definition.table_name)
            .map(|c| c.unique_constraints.into_iter().map(|u| u.name).collect())
            .unwrap_or_default();
        if constraint_names.iter().any(|c| c.eq_ignore_ascii_case(&name)) {
            continue;
        }
        let tag = definition.index_type.as_deref();
        // How the definition reads as SQL: every column of a multi-column
        // index, an expression index's key text, UNIQUE, and a partial
        // index's predicate, which follows the key list (see `IndexDump::key`).
        let text = crate::storage::index_form::IndexDefinitionText::of(&definition, &quote_ident);
        let key = match &text.predicate {
            Some(predicate) => format!("{}) WHERE ({}", text.key, predicate),
            None => text.key.clone(),
        };
        // The key by which a PARTITION BY REFERENCE table refers to this one: no statement
        // makes it, the CREATE TABLE of that table does.
        if text.unique {
            if let Some(table) = crate::storage::partition_catalog::partitioned_table(storage, &definition.table_name)?
            {
                let shape =
                    crate::storage::index_form::IndexShape::of(&definition.column_name, tag, &definition.options);
                if table.key_came_with_a_reference(&shape.parts) {
                    if !table.referenced {
                        not_carried.push(format!(
                            "index {name} on {}: a unique key without the partition key, left by a table PARTITION BY \
                             REFERENCE that is gone",
                            definition.table_name
                        ));
                    }
                    continue;
                }
            }
        }
        if tag == Some("expression") {
            indexes.push(IndexDump {
                table: definition.table_name.clone(),
                name: name.clone(),
                unique: text.unique,
                method: text.method.clone(),
                key,
                with_options: String::new(),
            });
            continue;
        }
        match crate::storage::index_family(tag) {
            Some(crate::storage::IndexFamily::Art) => {
                indexes.push(IndexDump {
                    table: definition.table_name.clone(),
                    name,
                    unique: text.unique,
                    method: text.method.clone(),
                    key,
                    with_options: String::new(),
                });
            }
            Some(crate::storage::IndexFamily::DdlOnly) => {
                indexes.push(IndexDump {
                    table: definition.table_name.clone(),
                    name,
                    unique: false,
                    method: tag.unwrap_or("gin").to_string(),
                    key: quote_ident(&definition.column_name),
                    with_options: String::new(),
                });
            }
            // Vector indexes come from the vector manager below, which
            // knows the distance metric.
            Some(crate::storage::IndexFamily::Vector) => {
                vector_names.insert(name);
            }
            None => not_carried.push(format!(
                "index {name} on {}: index type {:?} is not known to this build",
                definition.table_name,
                tag.unwrap_or("")
            )),
        }
    }
    for meta in vectors {
        if !listed.contains(meta.table_name.as_str()) {
            continue;
        }
        vector_names.remove(&meta.name);
        let opclass = crate::sql::phase3::system_views::vector_index_opclass(&meta);
        let pq = matches!(meta.index_type, crate::storage::VectorIndexType::Quantized(_))
            || matches!(&meta.index_type, crate::storage::VectorIndexType::Persistent(cfg) if cfg.pq_enabled);
        if pq {
            not_carried.push(format!(
                "index {}: product quantization; restored as a plain HNSW index",
                meta.name
            ));
        }
        indexes.push(IndexDump {
            table: meta.table_name.clone(),
            name: meta.name.clone(),
            unique: false,
            method: "hnsw".to_string(),
            key: format!("{} {}", quote_ident(&meta.column_name), opclass),
            with_options: String::new(),
        });
    }

    // Plain views, oldest first (a view may read an earlier one).
    let views = storage.view_catalog();
    let mut defs = Vec::new();
    for name in views.list_views()? {
        let meta = views.get_view(&name)?;
        defs.push(meta);
    }
    defs.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.view_name.cmp(&b.view_name)));
    for meta in defs {
        if meta.creator_schema.is_some() {
            not_carried.push(format!(
                "view {}: created under a non-default search_path; restored as written, resolved against public",
                meta.view_name
            ));
        }
        view_dumps.push(ViewDump {
            name: meta.view_name,
            query_sql: meta.query_sql,
        });
    }
    Ok((indexes, view_dumps))
}

impl DatabaseRestoreInterface for EmbeddedDatabase {
    fn create_table(&mut self, name: &str, schema: Schema) -> Result<()> {
        let catalog = self.storage.catalog();
        catalog.create_table(name, schema)?;
        Ok(())
    }

    fn create_index(&mut self, table: &str, index: &IndexMetadata) -> Result<()> {
        // Build and execute CREATE INDEX SQL statement
        // Handle different index types (hnsw, btree, etc.)
        let using_clause = match index.index_type.as_str() {
            "hnsw" | "hnsw_pq" => "USING hnsw",
            "btree" => "", // Default type
            "hash" => "USING hash",
            "gin" => "USING gin",
            _ => "", // Default to btree
        };

        let columns = index.columns.join(", ");
        let unique_clause = if index.is_unique { "UNIQUE " } else { "" };

        let sql = format!(
            "CREATE {}INDEX {} ON {} {} ({})",
            unique_clause, index.name, table, using_clause, columns
        );

        // Execute the CREATE INDEX statement
        self.execute(&sql)?;
        Ok(())
    }

    fn insert_row(&mut self, table: &str, row: Tuple) -> Result<()> {
        if let Some(guard) = crate::shard::guard::ShardGuard::for_write(&self.storage, table)? {
            let _map_lock = self.storage.shard_state().map.map_lock.read();
            guard.check_insert(&row, None)?;
            self.storage.insert_tuple(table, row)?;
            guard.finish_direct_write(&self.storage)?;
            return Ok(());
        }
        self.storage.insert_tuple(table, row)?;
        Ok(())
    }

    /// Phase B — register the table's constraints through the SAME catalog
    /// funnels `CREATE TABLE` and `ALTER TABLE … ADD CONSTRAINT` use, so DDL
    /// and restore install identical enforcement.
    ///
    /// Order matters, and so does which helper does what:
    ///
    /// 1. CHECKs and the PRIMARY KEY records are saved directly: a CHECK needs
    ///    no index, and the PK's ART index was built by `catalog.create_table`
    ///    in phase A from the schema's column flags (so the rows inserted in
    ///    phase A are already in it).
    /// 2. Every non-PK UNIQUE goes through `alter_table_add_unique`, which
    ///    records the constraint, mints the enforcing ART index when the column
    ///    set has none — the composite `UNIQUE (a, b)` case, invisible to
    ///    `create_table`, which only sees `Schema` — and BACKFILLS it from the
    ///    rows already restored, failing closed on a duplicate. A
    ///    single-column UNIQUE that phase A already indexed from the column
    ///    flag is recorded without a second index (`constraint_owned_unique_index_on`).
    /// 3. Every FK goes through `catalog.add_foreign_key`, which appends it to
    ///    the saved record and creates the FK lookup ART index — and backfills
    ///    that index from the rows already in the table, which is exactly the
    ///    "FK added after the data" order a restore produces.
    fn restore_table_constraints(&mut self, table: &str, constraints: &crate::sql::TableConstraints) -> Result<()> {
        let mut base = crate::sql::TableConstraints::new();
        base.check_constraints = constraints.check_constraints.clone();
        base.unique_constraints = constraints
            .unique_constraints
            .iter()
            .filter(|uc| uc.is_primary_key)
            .cloned()
            .collect();
        self.storage.catalog().save_table_constraints(table, &base)?;

        for uc in &constraints.unique_constraints {
            if uc.is_primary_key || uc.columns.is_empty() {
                continue;
            }
            let _ = self.alter_table_add_unique(table, &Some(uc.name.clone()), &uc.columns)?;
        }

        for fk in &constraints.foreign_keys {
            // A partial restore can carry a child whose parent is in neither
            // the dump nor the target. `add_foreign_key` does not refuse a
            // dangling reference (only `CREATE TABLE` / `ALTER TABLE` validate
            // the target, through `validate_fk_reference`), so the constraint
            // is registered either way and starts enforcing as soon as the
            // parent appears; phase C skips it and says so.
            if !self
                .storage
                .catalog()
                .table_exists(&fk.references_table)
                .unwrap_or(false)
            {
                note_restore_warning(format!(
                    "{}.{}: referenced table \"{}\" is not in the dump and does not exist in the target; \
                     the constraint was registered but its rows could not be validated",
                    table, fk.name, fk.references_table
                ));
            }
            self.storage.catalog().add_foreign_key(fk.clone())?;
        }

        Ok(())
    }

    /// Phase C — check the restored ROWS against the constraint graph that
    /// phase B registered for every table.
    ///
    /// Every FK is probed with a key encoding identical to the write path's
    /// (`check_referencing_rows_exist` — both sides of the probe go through
    /// `coerce_fk_probe_values` + `ArtIndexManager::encode_key`), and every
    /// CHECK is evaluated with the same compiled expression the bulk write path
    /// uses (`compile_check_constraints`). Violations are collected — up to
    /// [`MAX_REPORTED_VIOLATIONS`] keys per constraint — into ONE error naming
    /// every constraint and its offending keys, because an operator restoring a
    /// bad dump wants the whole picture, not the first row of it. The manager
    /// aggregates the tables in turn, so the error names all of them.
    ///
    /// Not every violation is fatal. The write path has four non-fatal cases
    /// and this validator honours all of them, or a database that legitimately
    /// holds violating rows could be backed up but never restored:
    /// `NOT ENFORCED` (skipped outright), `LOCK-FREE`, a session in
    /// `helios.fk_validation = 'audit'`, and `fk_validation = 'off'` /
    /// `source = proxy`. [`RestoreValidation::Lenient`] (`--no-validate`) adds a
    /// fifth: the operator has asked for the data as it is. Every non-fatal
    /// case is recorded with [`note_restore_warning`] and reaches the caller in
    /// `RestoreReport::validation_warnings`.
    ///
    /// Memory: the table's rows are materialised once
    /// (`scan_table_with_schema` returns a `Vec<Tuple>`), and so are a parent
    /// table's FK keys. The engine's paged scan (`scan_table_with_offset_limit`)
    /// is deliberately NOT used here: it re-reads raw rows without the
    /// visibility handling `scan_table_with_schema` performs, and phase C must
    /// see exactly the rows the write path would.
    fn validate_restored_constraints(&mut self, table: &str, validation: RestoreValidation) -> Result<()> {
        let (constraints, schema) = {
            let catalog = self.storage.catalog();
            (catalog.load_table_constraints(table)?, catalog.get_table_schema(table)?)
        };
        if constraints.foreign_keys.is_empty() && constraints.check_constraints.is_empty() {
            return Ok(());
        }
        // The bound of a partition is a check that looks its table up.
        let _engine = crate::sql::sequences::EngineScope::enter(&self.storage);

        let rows = self.storage.scan_table_with_schema(table, &schema)?;
        let mut problems: Vec<String> = Vec::new();

        // The session's FK validation mode is an explicit operator opt-out of
        // FK enforcement; honour it here exactly as `check_fk_constraints_on_write`
        // does, rather than failing a restore the same session's writes would
        // have accepted.
        let fk_mode = *self.fk_validation_mode.read();
        let fk_checks_disabled = fk_mode == crate::FkValidationMode::Off
            || *self.fk_validation_source.read() == crate::FkValidationSource::Proxy;

        for fk in &constraints.foreign_keys {
            if fk.enforcement == crate::sql::ConstraintEnforcement::NotEnforced {
                continue;
            }
            if fk_checks_disabled {
                note_restore_warning(format!(
                    "{}.{}: foreign-key validation is disabled for this session; \
                     the constraint was registered but its rows were not validated",
                    table, fk.name
                ));
                continue;
            }
            if !self
                .storage
                .catalog()
                .table_exists(&fk.references_table)
                .unwrap_or(false)
            {
                // Already reported by phase B.
                continue;
            }
            let Some(positions) = fk
                .columns
                .iter()
                .map(|c| schema.columns.iter().position(|sc| sc.name.eq_ignore_ascii_case(c)))
                .collect::<Option<Vec<usize>>>()
            else {
                note_restore_warning(format!(
                    "{}.{}: the constraint names a column the restored schema does not have; \
                     its rows were not validated",
                    table, fk.name
                ));
                continue;
            };

            // ONE probe structure per FK, not one parent scan per distinct key.
            let Some(probe) = self.build_parent_probe(fk)? else {
                note_restore_warning(format!(
                    "{}.{}: the referenced table \"{}\" does not have the referenced column(s); \
                     its rows were not validated",
                    table, fk.name, fk.references_table
                ));
                continue;
            };

            let mut violations = 0u64;
            let mut samples: Vec<String> = Vec::new();
            // Used by the ART-index probe only: one lookup per DISTINCT key.
            // Deduped on the ART key encoding — a missed dedup (two equal
            // values of different declared types) only costs a lookup.
            let mut probed: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
            let mut missing: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();

            for row in &rows {
                let mut values: Vec<Value> = Vec::with_capacity(positions.len());
                let mut any_null = false;
                for &i in &positions {
                    match row.values.get(i) {
                        Some(Value::Null) | None => {
                            any_null = true;
                            break;
                        }
                        Some(v) => values.push(v.clone()),
                    }
                }
                // PostgreSQL MATCH SIMPLE: a NULL in any FK column makes the
                // row trivially valid. Same rule as the write path.
                if any_null {
                    continue;
                }

                let exists = match &probe {
                    ParentProbe::Keys(parent_schema, keys) => {
                        let key = Self::encode_fk_key(parent_schema, &fk.references_columns, &values);
                        keys.contains(&key)
                    }
                    ParentProbe::WritePath => {
                        let key = crate::storage::ArtIndexManager::encode_key(&values);
                        if probed.contains(&key) {
                            !missing.contains(&key)
                        } else {
                            let exists = self.check_referencing_rows_exist(
                                &fk.references_table,
                                &fk.references_columns,
                                &values,
                                None,
                            )?;
                            probed.insert(key.clone());
                            if !exists {
                                missing.insert(key);
                            }
                            exists
                        }
                    }
                };

                if !exists {
                    violations += 1;
                    if samples.len() < MAX_REPORTED_VIOLATIONS {
                        samples.push(fk_key_repr(&fk.columns, &values));
                    }
                }
            }

            if violations > 0 {
                let detail = format!(
                    "{}.{}: {} {} missing {} rows ({})",
                    table,
                    fk.name,
                    rows_phrase(violations),
                    references_verb(violations),
                    fk.references_table,
                    samples.join("; ")
                );
                match fk_violation_is_non_fatal(fk, fk_mode, validation) {
                    Some(reason) => note_restore_warning(format!("{detail}; {reason}")),
                    None => problems.push(detail),
                }
            }
        }

        for check in &constraints.check_constraints {
            // Which partition a row is in is no matter of a statement here, and that check
            // is one of statements. The dump has each row under the partition it was in.
            if check.name == crate::sql::partition::BOUND_CONSTRAINT_NAME {
                continue;
            }
            // FIX: compile ONCE per constraint — `compile_check_constraints` is
            // the same helper the bulk COPY path uses (one parse, one
            // `Evaluator::bind`, one `Arc<Schema>`), where the per-row
            // `evaluate_check_constraint` re-ran sqlparser AND cloned the
            // schema for every row of every table. Compiled per constraint
            // rather than for the whole set so one unevaluable expression is
            // attributed to its own constraint instead of hiding the others.
            let mut one = crate::sql::TableConstraints::new();
            one.check_constraints = vec![check.clone()];
            let compiled = match self.compile_check_constraints(&one, &schema) {
                Ok(compiled) => compiled,
                Err(e) => {
                    let reason = e.to_string();
                    note_restore_warning(unevaluable_check_warning(table, &check.name, &reason));
                    continue;
                }
            };
            let Some(bound) = compiled.checks.first() else {
                continue;
            };

            let mut violations = 0u64;
            let mut samples: Vec<String> = Vec::new();
            let mut unevaluable: Option<String> = None;

            for row in &rows {
                match compiled.evaluator.evaluate(&bound.expr, row) {
                    // SQL three-valued logic: NULL/UNKNOWN PASSES, exactly as
                    // `evaluate_check_constraint` and the write path do.
                    Ok(Value::Boolean(true)) | Ok(Value::Null) => {}
                    Ok(Value::Boolean(false)) => {
                        violations += 1;
                        if samples.len() < MAX_REPORTED_VIOLATIONS {
                            samples.push(row_key_repr(&schema, row));
                        }
                    }
                    Ok(_) => {
                        unevaluable = Some(format!(
                            "CHECK constraint expression '{}' did not evaluate to boolean",
                            check.expression
                        ));
                        break;
                    }
                    Err(e) => {
                        // The expression fails the same way for every row, so
                        // stop at the first. Not fatal: the constraint IS
                        // registered and the same failure will reject new
                        // writes, which is the fail-closed side.
                        unevaluable = Some(e.to_string());
                        break;
                    }
                }
            }

            if let Some(reason) = unevaluable {
                note_restore_warning(unevaluable_check_warning(table, &check.name, &reason));
                continue;
            }
            if violations > 0 {
                let detail = format!(
                    "{}.{}: {} {} the CHECK constraint; offending rows: {}",
                    table,
                    check.name,
                    rows_phrase(violations),
                    if violations == 1 { "violates" } else { "violate" },
                    samples.join("; ")
                );
                if validation.is_lenient() {
                    note_restore_warning(format!("{detail}; {LENIENT_REASON}"));
                } else {
                    problems.push(detail);
                }
            }
        }

        if problems.is_empty() {
            return Ok(());
        }
        // No "restore validation failed" prefix: the manager aggregates every
        // table's problems under one.
        Err(Error::constraint_violation(problems.join("; ")))
    }

    /// Refuse a restore that phase B could not finish: index state lives on
    /// main, so `alter_table_add_unique` (the funnel phase B registers every
    /// non-PK UNIQUE through) rejects a session with a branch checked out. Said
    /// here, the target is still untouched; said from inside phase B, it would
    /// arrive with every table already created and populated.
    fn begin_restore(&mut self) -> Result<()> {
        // sprinter 6bc4a4040eb7 (B1): the branch is SESSION state; a restore
        // runs on this handle's own session (`current_branch` installs it), so
        // ask that session, not whatever happens to be installed on the thread.
        if self.current_branch() != "main" {
            return Err(Error::query_execution(
                "restore must run on the main branch: registering the dump's UNIQUE and FOREIGN KEY \
                 constraints mints indexes, and index state lives on main. Run `USE BRANCH main;` \
                 and restore again.",
            ));
        }
        Ok(())
    }

    fn existing_tables(&self) -> Result<Vec<String>> {
        self.storage.catalog().list_tables()
    }

    /// `--clean`: through `DROP TABLE`, so its indexes, constraints and
    /// policies go with it exactly as they do for the statement.
    fn drop_table_for_restore(&mut self, table: &str) -> Result<()> {
        use crate::storage::dump::sql_text;
        // `table` is a catalog key: one of another schema is `schema.table`.
        // IF EXISTS: a table that went with an earlier drop of this restore
        // (dropping a table can take others with it) is dropped already.
        self.execute(&format!("DROP TABLE IF EXISTS {}", sql_text::quote_table_name(table)))?;
        Ok(())
    }

    fn take_restore_warnings(&mut self) -> Vec<String> {
        RESTORE_WARNINGS.with(|w| std::mem::take(&mut *w.borrow_mut()))
    }

    /// v10.12: through the same SQL the SQL dump writes, so the two formats
    /// recreate identical objects — and a UNIQUE index runs the normal
    /// `CREATE UNIQUE INDEX` validation over the restored rows.
    fn restore_partitions(&mut self, partitions: &[crate::storage::dump::PartitionDump]) -> Result<()> {
        use crate::sql::partition::{PartitionKey, PartitionStrategy};
        use crate::storage::partition_catalog::{self as records, PartitionKeyRecord};
        if partitions.is_empty() {
            return Ok(());
        }
        let exists = |table: &str| self.storage.catalog().table_exists(table).unwrap_or(false);
        let mut ddl = crate::storage::DdlBatch::new(&self.storage);
        for partition in partitions {
            if !exists(&partition.table) {
                continue;
            }
            if let Some(strategy) = &partition.strategy {
                let strategy = match strategy.as_str() {
                    "RANGE" => PartitionStrategy::Range,
                    "LIST" => PartitionStrategy::List,
                    "HASH" => PartitionStrategy::Hash,
                    // Their records follow (`restore_partition_records`).
                    "VECTOR" | "REFERENCE" | "HILBERT" | "ZORDER" | "COMMUNITY" => continue,
                    other => {
                        return Err(Error::storage(format!(
                            "the dump names partition strategy \"{other}\" for \"{}\", which this build does not know",
                            partition.table
                        )))
                    }
                };
                let record = PartitionKeyRecord {
                    key: PartitionKey {
                        strategy,
                        columns: partition.key_columns.clone(),
                        elems: Vec::new(),
                    },
                    unrouted_rows: partition.unrouted_rows,
                    hash_mode: crate::sql::partition::PartitionHashMode::HeliosV1,
                    auto_spec: None,
                    vector_spec: None,
                    vector_subpartition: None,
                    reference_spec: None,
                    curve_spec: None,
                    community_spec: None,
                };
                records::stage_key_record(&partition.table, &record, &mut ddl)?;
            }
        }
        ddl.commit()?.wait_replicated();
        // The links one at a time: a batch reads a parent's partition list as
        // it was before the batch.
        for partition in partitions {
            let (Some(parent), Some(bound)) = (&partition.parent, &partition.bound) else {
                continue;
            };
            if !exists(&partition.table) || !exists(parent) {
                continue;
            }
            let mut ddl = crate::storage::DdlBatch::new(&self.storage);
            records::stage_partition(parent, &partition.table, bound, &mut ddl)?;
            ddl.commit()?.wait_replicated();
        }
        records::forget(&self.storage);
        self.invalidate_plan_cache();
        Ok(())
    }

    fn restore_partition_records(&mut self, tables: &[crate::storage::dump::PartitionRecordsDump]) -> Result<()> {
        use crate::storage::partition_catalog as records;
        use crate::storage::partition_community::{self, CommunityHead};
        let exists = |table: &str| self.storage.catalog().table_exists(table).unwrap_or(false);
        let tables: Vec<_> = tables.iter().filter(|t| exists(&t.table)).collect();
        let mut ddl = crate::storage::DdlBatch::new(&self.storage);
        for table in &tables {
            for (kind, value) in table
                .records
                .iter()
                .filter(|(kind, _)| kind != LINKS_RECORD && kind != "community" && kind != "community_map")
            {
                records::stage_dumped_record(&table.table, kind, value, &mut ddl)?;
            }
        }
        ddl.commit()?.wait_replicated();
        records::forget(&self.storage);
        self.invalidate_plan_cache();
        for table in &tables {
            let Some(restored) = records::partitioned_table(&self.storage, &table.table)? else {
                continue;
            };
            // What its CREATE TABLE did to the table it refers to.
            if let Some(spec) = &restored.reference_spec {
                let mut ddl = crate::storage::DdlBatch::new(&self.storage);
                records::stage_reference_child(&spec.parent_table, &table.table, &mut ddl)?;
                ddl.commit()?.wait_replicated();
                self.reference_key_of_parent(spec, None)?;
            }
            if let Some(spec) = &restored.community_spec {
                if spec.edges != table.table && exists(&spec.edges) {
                    let mut ddl = crate::storage::DdlBatch::new(&self.storage);
                    records::stage_community_edges_ref(&spec.edges, &table.table, &mut ddl)?;
                    ddl.commit()?.wait_replicated();
                }
                let mut head = match table.records.iter().find(|(k, _)| k == "community") {
                    Some((_, bytes)) => partition_community::decode_head(bytes, &table.table)?,
                    None => CommunityHead::default(),
                };
                let mut pairs: Vec<(u64, u32)> = Vec::new();
                for (_, bytes) in table.records.iter().filter(|(k, _)| k == "community_map") {
                    let mut chunk: Vec<(u64, u32)> = bincode::deserialize(bytes)
                        .map_err(|e| Error::storage(format!("community map restore: {e}")))?;
                    pairs.append(&mut chunk);
                }
                let n_parts = spec.partitions.max(1);
                if !pairs.is_empty() || head.map != 0 {
                    let (new_map_id, _guard) = self.storage.community_rebalance().allocate_map_id(&self.storage);
                    let entities = partition_community::write_map(
                        &self.storage,
                        new_map_id,
                        &pairs,
                        n_parts,
                        || Ok(()),
                    )?;
                    head.map = new_map_id;
                    head.prev_map = None;
                    head.prev_partitions = 0;
                    head.entities = entities;
                    let all_ids: Vec<u32> = (0..n_parts).collect();
                    head.unsettled.clear();
                    head.strays.clear();
                    head.mark_strays(&all_ids);
                    let mut ddl = crate::storage::DdlBatch::new(&self.storage);
                    records::stage_community_head(&table.table, &head, &mut ddl)?;
                    ddl.commit()?.wait_replicated();
                } else {
                    head.map = 0;
                    head.prev_map = None;
                    head.prev_partitions = 0;
                    head.unsettled.clear();
                    head.strays.clear();
                    let mut ddl = crate::storage::DdlBatch::new(&self.storage);
                    records::stage_community_head(&table.table, &head, &mut ddl)?;
                    ddl.commit()?.wait_replicated();
                }
                records::forget(&self.storage);
            }
            // The rows are as old as the dump's snapshot, the placement metadata may be a little newer.
            self.placement_settle_restored(&table.table)?;
        }
        Ok(())
    }

    fn restore_partition_links(
        &mut self,
        partitions: &[crate::storage::dump::PartitionDump],
        records: &[crate::storage::dump::PartitionRecordsDump],
    ) -> Result<()> {
        use crate::storage::dump::PartitionLinksDump;
        let ends = LinkEnds::read(&self.storage, &self.trigger_registry)?;
        let mut ddl = crate::storage::DdlBatch::new(&self.storage);
        // Also of a partition whose table is not here: it may have links of an earlier one.
        for partition in partitions.iter().filter(|p| p.parent.is_some()) {
            let table = &partition.table;
            let dumped = records
                .iter()
                .find(|r| r.table == *table)
                .and_then(|r| r.records.iter().find(|(kind, _)| kind == LINKS_RECORD));
            let links = match dumped {
                Some((_, value)) => ends.that_hold(PartitionLinksDump::from_record(value, table)?)?,
                None => ends.by_definition(table)?,
            };
            ends.stage(&links, &mut ddl)?;
        }
        ddl.commit()?.wait_replicated();
        crate::storage::partition_catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        Ok(())
    }

    fn restore_shard_tables(&mut self, shard_tables: &[crate::storage::dump::ShardTableDump]) -> Result<()> {
        use crate::storage::shard_catalog::{self, ShardKeyRecord, StoredShardClass};
        if shard_tables.is_empty() {
            return Ok(());
        }
        let mut ddl = crate::storage::DdlBatch::new(&self.storage);
        for st in shard_tables {
            if !self.storage.catalog().table_exists(&st.table).unwrap_or(false) {
                continue;
            }
            if !st.key_columns.is_empty() {
                let rec = ShardKeyRecord::new(st.key_columns.clone());
                shard_catalog::stage_key_record(&st.table, &rec, &mut ddl)?;
            } else if st.is_local {
                shard_catalog::stage_class_record(&st.table, StoredShardClass::Local, &mut ddl)?;
            }
        }
        ddl.commit()?.wait_replicated();
        shard_catalog::forget(&self.storage);
        self.invalidate_plan_cache();
        Ok(())
    }

    fn number_restored_columns(&mut self) -> Result<()> {
        self.number_unnumbered_columns()
    }

    fn raise_restored_sequences(&mut self, tables: &[String]) -> Result<()> {
        self.raise_sequences_of(tables)
    }

    fn restore_schema_objects(&mut self, objects: &SchemaObjects) -> Result<()> {
        use crate::storage::dump::sql_text;
        for line in &objects.not_carried {
            note_restore_warning(format!("the dump did not carry: {line}"));
        }
        for seq in &objects.sequences {
            self.execute(&sql_text::sequence_ddl(seq))?;
            if let Some(statement) = sql_text::sequence_setval(seq) {
                self.query(&statement, &[])?;
            }
        }
        for (table, columns) in &objects.identity_columns {
            if !self.storage.catalog().table_exists(table).unwrap_or(false) {
                continue;
            }
            self.storage.catalog().register_identity_columns(table, columns)?;
            // The dump keeps the sequences' owners in this way only.
            crate::serial_columns::own_restored_sequences(&self.storage.catalog(), table)?;
        }
        for index in &objects.indexes {
            self.execute(&sql_text::index_dump_ddl(index))?;
        }
        for view in &objects.views {
            self.execute(&sql_text::view_ddl(view))?;
        }
        for comment in &objects.comments {
            self.execute(&comment.statement)?;
        }
        // Last, after the rows. A statement that fails (a policy naming a role
        // that does not exist here) fails the restore: a table restored without
        // one of its policies would show rows the dump's database hid.
        for table in &objects.row_security {
            for statement in &table.statements {
                self.execute(statement).map_err(|e| {
                    Error::query_execution(format!(
                        "restoring the row-level security of table \"{}\" failed at `{statement}`: {e}",
                        table.table
                    ))
                })?;
            }
        }
        Ok(())
    }

    /// The triggers and the functions they run, through the statements the
    /// SQL dump writes. Last, so the restored rows did not fire them.
    fn restore_trigger_statements(&mut self, statements: &[crate::storage::dump::TriggerDump]) -> Result<()> {
        for trigger in statements {
            self.execute(&trigger.statement).map_err(|e| {
                Error::storage(format!(
                    "restoring the dump's triggers failed at \"{}\": {e}",
                    trigger.statement.lines().next().unwrap_or_default()
                ))
            })?;
        }
        Ok(())
    }

    fn active_restore_dek(&self) -> Option<[u8; 32]> {
        self.storage
            .key_manager_ref()
            .and_then(|km| km.active_data_key().ok().map(|(_, dek)| dek))
    }

    fn restore_keys(&self) -> Option<crate::crypto::BackupKeyring> {
        self.storage.key_manager_ref().map(|km| km.backup_keyring())
    }

    fn restore_extended_pre_schema(&mut self, objects: &crate::storage::dump::ExtendedDumpObjects) -> Result<()> {
        for (k, v) in &objects.pre_schema_records {
            self.storage.put(k, v)?;
            if k.starts_with(b"meta:function:") {
                if let Ok(mut f) = bincode::deserialize::<crate::sql::StoredFunction>(v) {
                    f.or_replace = true;
                    let _ = self.function_registry.register_function(f);
                }
            } else if k.starts_with(b"meta:procedure:") {
                if let Ok(mut p) = bincode::deserialize::<crate::sql::StoredProcedure>(v) {
                    p.or_replace = true;
                    let _ = self.function_registry.register_procedure(p);
                }
            }
        }
        self.storage.bump_schema_generation();
        self.invalidate_plan_cache();
        Ok(())
    }

    fn restore_extended_post_schema(
        &mut self,
        objects: &crate::storage::dump::ExtendedDumpObjects,
        schema_only: bool,
    ) -> Result<()> {
        for mv in &objects.materialized_views {
            if !self.storage.catalog().table_exists(&mv.data_table).unwrap_or(false) {
                self.storage.catalog().create_table(&mv.data_table, mv.schema.clone())?;
                if !schema_only && !mv.refresh_on_restore {
                    for row in &mv.rows {
                        self.storage.insert_tuple(&mv.data_table, row.clone())?;
                    }
                }
            }
            let mv_key = format!("meta:mv:{}", mv.name).into_bytes();
            self.storage.put(&mv_key, &mv.metadata_bytes)?;
            if !schema_only && mv.refresh_on_restore {
                let qname = crate::storage::dump::sql_text::quote_table_name(&mv.name);
                self.execute(&format!("REFRESH MATERIALIZED VIEW {qname}"))?;
            }
        }

        let mut wrote_post_schema = false;
        for (k, v) in &objects.post_schema_records {
            // Table ownership comes solely from the privilege catalog (`meta:acl:owner:`);
            // never restore legacy `meta:relowner:{old_id}` records.
            if k.starts_with(b"meta:relowner:") {
                continue;
            }
            self.storage.put(k, v)?;
            wrote_post_schema = true;
        }
        if wrote_post_schema {
            self.storage.bump_schema_generation();
        }
        if objects
            .post_schema_records
            .iter()
            .any(|(k, _)| k.starts_with(b"meta:rule:"))
        {
            self.storage.refresh_inherits_and_rules_flags();
        }

        if let Some(toml_str) = &objects.alter_system_toml {
            if let Some(dir) = self.storage.data_dir() {
                let auto_path = dir.join(crate::runtime_config::AUTO_CONF_FILE);
                std::fs::write(&auto_path, toml_str).map_err(|e| {
                    Error::storage(format!(
                        "failed to restore {}: {e}",
                        crate::runtime_config::AUTO_CONF_FILE
                    ))
                })?;
            }
        }

        if !objects.branch_records.is_empty() {
            let _allowed = crate::storage::table_locks::allow_unlocked_row_writes("restore branch records");
            let mut batch = rocksdb::WriteBatch::default();
            for (k, plain) in &objects.branch_records {
                let stored = if crate::storage::tde::is_row_value_key(k) || k.starts_with(b"bmeta:") {
                    crate::storage::tde::seal(self.storage.key_manager_ref(), plain)?
                } else {
                    std::borrow::Cow::Borrowed(plain.as_slice())
                };
                batch.put(k, stored.as_ref());
            }
            self.storage
                .write_gate()
                .write(self.storage.db().as_ref(), batch, None)
                .map_err(|e| Error::storage(format!("failed to restore branch records: {e}")))?;
            let _ = self.storage.reload_branch_manager();
        }

        if !objects.history_records.is_empty() {
            let _allowed = crate::storage::table_locks::allow_unlocked_row_writes("restore history records");
            let mut batch = rocksdb::WriteBatch::default();
            for (k, plain) in &objects.history_records {
                let stored = if k.starts_with(b"v:") || k.starts_with(b"cath:") {
                    crate::storage::tde::seal(self.storage.key_manager_ref(), plain)?
                } else {
                    std::borrow::Cow::Borrowed(plain.as_slice())
                };
                batch.put(k, stored.as_ref());
            }
            self.storage
                .write_gate()
                .write(self.storage.db().as_ref(), batch, None)
                .map_err(|e| Error::storage(format!("failed to restore history records: {e}")))?;
            let snapshots = self.storage.snapshot_manager();
            for (k, plain) in &objects.history_records {
                if k.starts_with(b"snapshot:") {
                    if let Ok(ts) = snapshots.ingest_snapshot_record(k, plain) {
                        self.storage.raise_timestamp(ts);
                    }
                }
            }
        }

        if !objects.materialized_views.is_empty() {
            self.storage.refresh_has_materialized_views();
        }
        self.storage.bump_schema_generation();
        self.invalidate_plan_cache();
        Ok(())
    }
}
