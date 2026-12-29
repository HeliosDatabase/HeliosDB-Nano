#![forbid(unsafe_code)]
//! Persistent catalog storage for PostgreSQL 18 types, domains, rules,
//! statistics objects, publications, collations, inheritance links, and
//! table/column catalog options.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::Catalog;
use crate::sql::LogicalExpr;
use crate::{DataType, Error, Result, Value};

/// One field of a `CREATE TYPE name AS (...)` composite type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompositeFieldDef {
    /// Field name.
    pub name: String,
    /// SQL data type string as written.
    pub type_sql: String,
    /// Resolved internal `DataType`.
    pub data_type: DataType,
    /// Optional field-level `COLLATE` clause.
    pub collation: Option<String>,
}

/// Kind of non-enum user-defined PostgreSQL type stored in `meta:user_type:`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum UserTypeKind {
    /// Forward-declared shell type (`CREATE TYPE name;`).
    Shell,
    /// Base I/O type (`CREATE TYPE name (INPUT = ..., OUTPUT = ...)`).
    Base {
        /// Key/value type definition parameters.
        options: Vec<(String, String)>,
    },
    /// Composite row type (`CREATE TYPE name AS (field type, ...)`).
    Composite {
        /// Fields in declaration order.
        fields: Vec<CompositeFieldDef>,
    },
    /// Range type (`CREATE TYPE name AS RANGE (SUBTYPE = ..., ...)`).
    Range {
        /// Subtype SQL name.
        subtype: String,
        /// Additional range parameters (`SUBTYPE_OPCLASS`, `CANONICAL`, ...).
        options: Vec<(String, String)>,
    },
}

/// Persisted custom user type record (`meta:user_type:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UserTypeDef {
    /// Canonical lowercase name (without `public.`).
    pub name: String,
    /// Kind and payload.
    pub kind: UserTypeKind,
}

/// One `CHECK` constraint attached to a PostgreSQL `DOMAIN`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DomainCheckDef {
    /// Optional constraint name.
    pub name: Option<String>,
    /// Original SQL expression (with `VALUE` placeholders).
    pub expr_sql: String,
}

/// Persisted `CREATE DOMAIN` record (`meta:domain:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DomainDef {
    /// Canonical lowercase domain name.
    pub name: String,
    /// Underlying base type SQL spelling.
    pub base_type_sql: String,
    /// Resolved base `DataType`.
    pub base_type: DataType,
    /// Optional `COLLATE`.
    pub collation: Option<String>,
    /// Optional `DEFAULT` expression SQL.
    pub default_sql: Option<String>,
    /// `NOT NULL` enforcement flag.
    pub not_null: bool,
    /// Declared `CHECK (...)` constraints.
    pub checks: Vec<DomainCheckDef>,
    /// Optional owner role.
    pub owner: Option<String>,
}

/// Persisted `CREATE RULE` definition (`meta:rule:<table>:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleDef {
    /// Rule name.
    pub name: String,
    /// Target relation key.
    pub table_name: String,
    /// `"SELECT"`, `"INSERT"`, `"UPDATE"`, or `"DELETE"`.
    pub event: String,
    /// `DO INSTEAD` when `true`, `DO ALSO` when `false`.
    pub instead: bool,
    /// Optional `WHERE` qualification SQL.
    pub where_sql: Option<String>,
    /// Rewrite action SQL statements (`DO NOTHING` -> empty).
    pub actions_sql: Vec<String>,
    /// PG `pg_rewrite.ev_enabled` mode: `'O'`, `'D'`, `'R'`, `'A'`.
    pub enabled: char,
}

/// Persisted `CREATE STATISTICS` object (`meta:stat_obj:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatisticsDef {
    /// Extended statistics name.
    pub name: String,
    /// Target table key.
    pub table_name: String,
    /// Requested statistic kinds (`ndistinct`, `dependencies`, `mcv`).
    pub kinds: Vec<String>,
    /// Target column/expression SQL list.
    pub columns_sql: Vec<String>,
    /// Optional `ALTER STATISTICS ... SET STATISTICS target`.
    pub target: Option<i32>,
}

/// Persisted `CREATE PUBLICATION` object (`meta:publication:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationDef {
    /// Publication name.
    pub name: String,
    /// `FOR ALL TABLES` when `true`.
    pub all_tables: bool,
    /// Listed relation names.
    pub tables: Vec<String>,
    /// Published DML list (`"insert, update, delete, truncate"`).
    pub publish_ops: String,
    /// Optional owner role.
    pub owner: Option<String>,
}

/// Persisted `CREATE COLLATION` object (`meta:collation:<name>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollationDef {
    /// Canonical lowercase collation name.
    pub name: String,
    /// Provider (`libc`, `icu`, `builtin`).
    pub provider: Option<String>,
    /// Locale tag.
    pub locale: Option<String>,
    /// `LC_COLLATE`.
    pub lc_collate: Option<String>,
    /// `LC_CTYPE`.
    pub lc_ctype: Option<String>,
    /// Deterministic collation flag (`true` default).
    pub deterministic: bool,
}

/// Table & per-column PG catalog metadata (`meta:table_options:<table>`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableOptionsMeta {
    /// `pg_class.relpersistence`: `'p'` permanent/logged, `'u'` unlogged.
    pub persistence: char,
    /// `pg_class.relreplident`: `'d'` default, `'i'` index, `'f'` full, `'n'` nothing.
    pub replica_identity: char,
    /// Backing index for `REPLICA IDENTITY USING INDEX`.
    pub replica_identity_index: Option<String>,
    /// Clustered index name for `CLUSTER ON <idx>`.
    pub clustered_index: Option<String>,
    /// Table-level `SET (k = v)` options.
    pub reloptions: BTreeMap<String, String>,
    /// Per-column compression method (`"pglz"`, `"lz4"`, `"zstd"`).
    pub column_compression: BTreeMap<String, String>,
    /// Per-column `ALTER COLUMN c SET (k = v)` options.
    pub column_attoptions: BTreeMap<String, BTreeMap<String, String>>,
    /// Per-trigger `ENABLE/DISABLE [REPLICA|ALWAYS] TRIGGER` mode (`'O'|'D'|'R'|'A'`).
    pub trigger_modes: BTreeMap<String, char>,
}

impl Default for TableOptionsMeta {
    fn default() -> Self {
        Self {
            persistence: 'p',
            replica_identity: 'd',
            replica_identity_index: None,
            clustered_index: None,
            reloptions: BTreeMap::new(),
            column_compression: BTreeMap::new(),
            column_attoptions: BTreeMap::new(),
            trigger_modes: BTreeMap::new(),
        }
    }
}

/// Insertion position for `ALTER TYPE <name> ADD VALUE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EnumAddValuePosition {
    /// Append to the end (default).
    Append,
    /// Insert immediately before the named label.
    Before(String),
    /// Insert immediately after the named label.
    After(String),
}

pub(super) fn normalize_pg_object_name(name: &str) -> String {
    let trimmed = name.trim().to_ascii_lowercase();
    trimmed.strip_prefix("public.").unwrap_or(&trimmed).to_string()
}

fn get_bincode<T: serde::de::DeserializeOwned>(catalog: &Catalog<'_>, key: &Vec<u8>) -> Result<Option<T>> {
    match catalog.storage().get(key)? {
        Some(bytes) => bincode::deserialize(&bytes)
            .map(Some)
            .map_err(|e| Error::storage(format!("Catalog decode error: {e}"))),
        None => Ok(None),
    }
}

fn put_bincode<T: Serialize>(catalog: &Catalog<'_>, key: &Vec<u8>, val: &T) -> Result<()> {
    let bytes = bincode::serialize(val).map_err(|e| Error::storage(format!("Catalog encode error: {e}")))?;
    let mut ddl = super::DdlBatch::new(catalog.storage());
    ddl.put(key, &bytes)?;
    ddl.commit()?.wait_replicated();
    Ok(())
}

fn delete_catalog_key(catalog: &Catalog<'_>, key: &Vec<u8>) -> Result<()> {
    let mut ddl = super::DdlBatch::new(catalog.storage());
    ddl.delete(key);
    ddl.commit()?.wait_replicated();
    Ok(())
}

fn list_bincode<T: serde::de::DeserializeOwned>(catalog: &Catalog<'_>, prefix: &str) -> Result<Vec<T>> {
    let mut out = Vec::new();
    for (_k, bytes) in catalog.storage().meta_blobs_with_prefix(prefix)? {
        if let Ok(item) = bincode::deserialize::<T>(&bytes) {
            out.push(item);
        }
    }
    Ok(out)
}

impl Catalog<'_> {
    fn user_type_key(name: &str) -> Vec<u8> {
        format!("meta:user_type:{}", normalize_pg_object_name(name)).into_bytes()
    }

    fn domain_key(name: &str) -> Vec<u8> {
        format!("meta:domain:{}", normalize_pg_object_name(name)).into_bytes()
    }

    pub(super) fn rule_key(table_name: &str, rule_name: &str) -> Vec<u8> {
        format!(
            "meta:rule:{}:{}",
            normalize_pg_object_name(table_name),
            normalize_pg_object_name(rule_name)
        )
        .into_bytes()
    }

    fn stat_obj_key(name: &str) -> Vec<u8> {
        format!("meta:stat_obj:{}", normalize_pg_object_name(name)).into_bytes()
    }

    fn publication_key(name: &str) -> Vec<u8> {
        format!("meta:publication:{}", normalize_pg_object_name(name)).into_bytes()
    }

    fn collation_key(name: &str) -> Vec<u8> {
        format!("meta:collation:{}", normalize_pg_object_name(name)).into_bytes()
    }

    pub(super) fn inherits_key(child_table: &str) -> Vec<u8> {
        format!("meta:inherits:{}", normalize_pg_object_name(child_table)).into_bytes()
    }

    pub(super) fn table_options_key(table_name: &str) -> Vec<u8> {
        format!("meta:table_options:{}", normalize_pg_object_name(table_name)).into_bytes()
    }

    /// Persist a non-enum user type (`CREATE TYPE` shell, base, composite, or range).
    pub fn register_user_type(&self, def: &UserTypeDef) -> Result<()> {
        let mut normalized = def.clone();
        normalized.name = normalize_pg_object_name(&def.name);
        put_bincode(self, &Self::user_type_key(&normalized.name), &normalized)
    }

    /// Look up a persisted non-enum user type.
    pub fn get_user_type(&self, name: &str) -> Result<Option<UserTypeDef>> {
        get_bincode(self, &Self::user_type_key(name))
    }

    /// List all persisted non-enum user types.
    pub fn list_user_types(&self) -> Result<Vec<UserTypeDef>> {
        list_bincode(self, "meta:user_type:")
    }

    /// Persist a `CREATE DOMAIN` definition.
    pub fn register_domain(&self, def: &DomainDef) -> Result<()> {
        let mut normalized = def.clone();
        normalized.name = normalize_pg_object_name(&def.name);
        put_bincode(self, &Self::domain_key(&normalized.name), &normalized)
    }

    /// Look up a registered domain by name.
    pub fn get_domain(&self, name: &str) -> Result<Option<DomainDef>> {
        get_bincode(self, &Self::domain_key(name))
    }

    /// List all registered domains.
    pub fn list_domains(&self) -> Result<Vec<DomainDef>> {
        list_bincode(self, "meta:domain:")
    }

    /// Drop a registered domain (`42704` if missing and `!if_exists`).
    pub fn drop_domain(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let key = Self::domain_key(&norm);
        if self.storage().get(&key)?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::sql_state("42704", format!("type \"{norm}\" does not exist")));
        }
        delete_catalog_key(self, &key)
    }

    /// Check whether a user type (enum, shell, base, composite, range, or domain) exists.
    pub fn pg_type_exists_any(&self, name: &str) -> Result<bool> {
        let norm = normalize_pg_object_name(name);
        if self.enum_type_exists(&norm)? {
            return Ok(true);
        }
        if self.storage().get(&Self::user_type_key(&norm))?.is_some() {
            return Ok(true);
        }
        Ok(self.storage().get(&Self::domain_key(&norm))?.is_some())
    }

    /// Drop an enum or custom user type (`42704` when absent unless `if_exists`).
    pub fn drop_pg_type(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let enum_removed = if self.enum_type_exists(&norm)? {
            self.drop_enum_type(&norm)?;
            true
        } else {
            false
        };
        let user_key = Self::user_type_key(&norm);
        let user_removed = if self.storage().get(&user_key)?.is_some() {
            delete_catalog_key(self, &user_key)?;
            true
        } else {
            false
        };
        if !enum_removed && !user_removed && !if_exists {
            return Err(Error::sql_state("42704", format!("type \"{norm}\" does not exist")));
        }
        Ok(())
    }

    /// Execute `ALTER TYPE <name> ADD VALUE [IF NOT EXISTS] '<val>' [BEFORE|AFTER '<ref>']`.
    /// Also updates synchronized enum `CHECK` constraints across tables.
    pub fn alter_enum_type_add_value(
        &self,
        name: &str,
        value: &str,
        if_not_exists: bool,
        position: &EnumAddValuePosition,
    ) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let mut labels = self
            .get_enum_labels(&norm)?
            .ok_or_else(|| Error::sql_state("42704", format!("type \"{norm}\" does not exist")))?;

        if labels.iter().any(|existing| existing == value) {
            if if_not_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42710",
                format!("enum label \"{value}\" already exists"),
            ));
        }

        let old_labels = labels.clone();
        match position {
            EnumAddValuePosition::Append => labels.push(value.to_string()),
            EnumAddValuePosition::Before(target) => {
                let idx = labels.iter().position(|existing| existing == target).ok_or_else(|| {
                    Error::sql_state(
                        "22023",
                        format!("enum label \"{target}\" does not exist in type \"{norm}\""),
                    )
                })?;
                labels.insert(idx, value.to_string());
            }
            EnumAddValuePosition::After(target) => {
                let idx = labels.iter().position(|existing| existing == target).ok_or_else(|| {
                    Error::sql_state(
                        "22023",
                        format!("enum label \"{target}\" does not exist in type \"{norm}\""),
                    )
                })?;
                labels.insert(idx + 1, value.to_string());
            }
        }

        self.register_enum_type(&norm, &labels)?;
        let _affected = self.sync_enum_table_checks(&norm, &old_labels, &labels)?;
        Ok(())
    }

    /// Execute `ALTER TYPE <name> RENAME VALUE '<old>' TO '<new>'`.
    /// Returns affected `(table_name, col_name)` pairs whose stored rows may carry `old_value`.
    pub fn alter_enum_type_rename_value(
        &self,
        name: &str,
        old_value: &str,
        new_value: &str,
    ) -> Result<Vec<(String, String)>> {
        let norm = normalize_pg_object_name(name);
        let mut labels = self
            .get_enum_labels(&norm)?
            .ok_or_else(|| Error::sql_state("42704", format!("type \"{norm}\" does not exist")))?;

        let idx = labels
            .iter()
            .position(|existing| existing == old_value)
            .ok_or_else(|| {
                Error::sql_state(
                    "22023",
                    format!("enum label \"{old_value}\" does not exist in type \"{norm}\""),
                )
            })?;
        if old_value != new_value && labels.iter().any(|existing| existing == new_value) {
            return Err(Error::sql_state(
                "42710",
                format!("enum label \"{new_value}\" already exists"),
            ));
        }
        let old_labels = labels.clone();
        if let Some(slot) = labels.get_mut(idx) {
            *slot = new_value.to_string();
        }
        self.register_enum_type(&norm, &labels)?;
        self.sync_enum_table_checks(&norm, &old_labels, &labels)
    }

    fn sync_enum_table_checks(
        &self,
        enum_name: &str,
        old_labels: &[String],
        new_labels: &[String],
    ) -> Result<Vec<(String, String)>> {
        let tagged_prefix = format!("__hdb_enum_check__{enum_name}__");
        let mut touched_cols = Vec::new();
        let tables = self.list_tables()?;
        for table in tables {
            let mut constraints = self.load_table_constraints(&table)?;
            let mut modified = false;
            for check in &mut constraints.check_constraints {
                let Ok(mut expr) = serde_json::from_str::<LogicalExpr>(&check.expression) else {
                    continue;
                };
                let is_tagged = check.name.starts_with(&tagged_prefix);
                let matched_legacy = !is_tagged && enum_in_list_matches(&expr, old_labels);
                if !is_tagged && !matched_legacy {
                    continue;
                }
                if let LogicalExpr::InList {
                    expr: inner,
                    list,
                    negated: false,
                } = &mut expr
                {
                    if let LogicalExpr::Column { name: col_name, .. } = inner.as_ref() {
                        touched_cols.push((table.clone(), col_name.clone()));
                    }
                    *list = new_labels
                        .iter()
                        .map(|label| LogicalExpr::Literal(Value::String(label.clone())))
                        .collect();
                    check.expression = serde_json::to_string(&expr)
                        .map_err(|e| Error::storage(format!("Failed to serialize enum check: {e}")))?;
                    modified = true;
                }
            }
            if modified {
                self.save_table_constraints(&table, &constraints)?;
            }
        }
        Ok(touched_cols)
    }

    /// Persist a rewrite `RULE` definition (`42710` unless `or_replace`).
    pub fn register_rule(&self, rule: &RuleDef, or_replace: bool) -> Result<()> {
        let mut normalized = rule.clone();
        normalized.name = normalize_pg_object_name(&rule.name);
        normalized.table_name = normalize_pg_object_name(&rule.table_name);
        let key = Self::rule_key(&normalized.table_name, &normalized.name);
        if !or_replace && self.storage().get(&key)?.is_some() {
            return Err(Error::sql_state(
                "42710",
                format!(
                    "rule \"{}\" for relation \"{}\" already exists",
                    normalized.name, normalized.table_name
                ),
            ));
        }
        put_bincode(self, &key, &normalized)
    }

    /// Look up a `RULE` by `(table, rule)`.
    pub fn get_rule(&self, table_name: &str, rule_name: &str) -> Result<Option<RuleDef>> {
        get_bincode(self, &Self::rule_key(table_name, rule_name))
    }

    /// List all `RULE` definitions registered on `table_name`.
    pub fn list_rules_for_table(&self, table_name: &str) -> Result<Vec<RuleDef>> {
        let prefix = format!("meta:rule:{}:", normalize_pg_object_name(table_name));
        list_bincode(self, &prefix)
    }

    /// List all `RULE` definitions across the catalog.
    pub fn list_all_rules(&self) -> Result<Vec<RuleDef>> {
        list_bincode(self, "meta:rule:")
    }

    /// Drop a `RULE` (`42704` when absent unless `if_exists`).
    pub fn drop_rule(&self, table_name: &str, rule_name: &str, if_exists: bool) -> Result<()> {
        let tbl = normalize_pg_object_name(table_name);
        let rname = normalize_pg_object_name(rule_name);
        let key = Self::rule_key(&tbl, &rname);
        if self.storage().get(&key)?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42704",
                format!("rule \"{rname}\" for relation \"{tbl}\" does not exist"),
            ));
        }
        delete_catalog_key(self, &key)
    }

    /// Persist a `CREATE STATISTICS` object.
    pub fn register_statistics(&self, stat: &StatisticsDef, if_not_exists: bool) -> Result<()> {
        let mut normalized = stat.clone();
        normalized.name = normalize_pg_object_name(&stat.name);
        normalized.table_name = normalize_pg_object_name(&stat.table_name);
        let key = Self::stat_obj_key(&normalized.name);
        if self.storage().get(&key)?.is_some() {
            if if_not_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42710",
                format!("statistics object \"{}\" already exists", normalized.name),
            ));
        }
        put_bincode(self, &key, &normalized)
    }

    /// Look up a statistics object.
    pub fn get_statistics(&self, name: &str) -> Result<Option<StatisticsDef>> {
        get_bincode(self, &Self::stat_obj_key(name))
    }

    /// Drop a statistics object (`42704` when absent unless `if_exists`).
    pub fn drop_statistics(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let key = Self::stat_obj_key(&norm);
        if self.storage().get(&key)?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42704",
                format!("statistics object \"{norm}\" does not exist"),
            ));
        }
        delete_catalog_key(self, &key)
    }

    /// Save an extended statistics object overwrite.
    pub fn save_statistics(&self, stat: &StatisticsDef) -> Result<()> {
        let norm = normalize_pg_object_name(&stat.name);
        put_bincode(self, &Self::stat_obj_key(&norm), stat)
    }

    /// List all statistics objects.
    pub fn list_statistics(&self) -> Result<Vec<StatisticsDef>> {
        list_bincode(self, "meta:stat_obj:")
    }

    /// Persist a publication.
    pub fn register_publication(&self, publication: &PublicationDef) -> Result<()> {
        let mut normalized = publication.clone();
        normalized.name = normalize_pg_object_name(&publication.name);
        let key = Self::publication_key(&normalized.name);
        if self.storage().get(&key)?.is_some() {
            return Err(Error::sql_state(
                "42710",
                format!("publication \"{}\" already exists", normalized.name),
            ));
        }
        put_bincode(self, &key, &normalized)
    }

    /// Look up a publication.
    pub fn get_publication(&self, name: &str) -> Result<Option<PublicationDef>> {
        get_bincode(self, &Self::publication_key(name))
    }

    /// Save an existing publication update.
    pub fn save_publication(&self, publication: &PublicationDef) -> Result<()> {
        put_bincode(self, &Self::publication_key(&publication.name), publication)
    }

    /// Drop a publication (`42704` unless `if_exists`).
    pub fn drop_publication(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let key = Self::publication_key(&norm);
        if self.storage().get(&key)?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42704",
                format!("publication \"{norm}\" does not exist"),
            ));
        }
        delete_catalog_key(self, &key)
    }

    /// Persist a collation definition.
    pub fn register_collation(&self, collation: &CollationDef, if_not_exists: bool) -> Result<()> {
        let mut normalized = collation.clone();
        normalized.name = normalize_pg_object_name(&collation.name);
        let key = Self::collation_key(&normalized.name);
        if self.storage().get(&key)?.is_some() {
            if if_not_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42710",
                format!("collation \"{}\" already exists", normalized.name),
            ));
        }
        put_bincode(self, &key, &normalized)
    }

    /// Look up a user collation.
    pub fn get_collation(&self, name: &str) -> Result<Option<CollationDef>> {
        get_bincode(self, &Self::collation_key(name))
    }

    /// List all user collations.
    pub fn list_collations(&self) -> Result<Vec<CollationDef>> {
        list_bincode(self, "meta:collation:")
    }

    /// Drop a user collation (`42704` unless `if_exists`).
    pub fn drop_collation(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_pg_object_name(name);
        let key = Self::collation_key(&norm);
        if self.storage().get(&key)?.is_none() {
            if if_exists {
                return Ok(());
            }
            return Err(Error::sql_state(
                "42704",
                format!("collation \"{norm}\" does not exist"),
            ));
        }
        delete_catalog_key(self, &key)
    }

    /// Get ordered inheritance parents for a child relation.
    pub fn get_inherits_parents(&self, child_table: &str) -> Result<Vec<String>> {
        Ok(get_bincode::<Vec<String>>(self, &Self::inherits_key(child_table))?.unwrap_or_default())
    }

    /// Set ordered inheritance parents for a child relation.
    pub fn set_inherits_parents(&self, child_table: &str, parents: &[String]) -> Result<()> {
        let key = Self::inherits_key(child_table);
        if parents.is_empty() {
            return delete_catalog_key(self, &key);
        }
        let normalized: Vec<String> = parents.iter().map(|p| normalize_pg_object_name(p)).collect();
        put_bincode(self, &key, &normalized)
    }

    /// Enumerate all `(child, parents)` inheritance mappings.
    pub fn list_all_inherits(&self) -> Result<Vec<(String, Vec<String>)>> {
        let mut out = Vec::new();
        for (child, bytes) in self.storage().meta_blobs_with_prefix("meta:inherits:")? {
            if let Ok(parents) = bincode::deserialize::<Vec<String>>(&bytes) {
                out.push((child, parents));
            }
        }
        Ok(out)
    }

    /// Load PG table/column catalog options for `table_name`.
    pub fn get_table_options(&self, table_name: &str) -> Result<TableOptionsMeta> {
        Ok(get_bincode::<TableOptionsMeta>(self, &Self::table_options_key(table_name))?.unwrap_or_default())
    }

    /// Persist PG table/column catalog options for `table_name`.
    pub fn save_table_options(&self, table_name: &str, opts: &TableOptionsMeta) -> Result<()> {
        put_bincode(self, &Self::table_options_key(table_name), opts)
    }
}

fn enum_in_list_matches(expr: &LogicalExpr, old_labels: &[String]) -> bool {
    let LogicalExpr::InList {
        list, negated: false, ..
    } = expr
    else {
        return false;
    };
    if list.len() != old_labels.len() {
        return false;
    }
    list.iter()
        .zip(old_labels.iter())
        .all(|(item, label)| matches!(item, LogicalExpr::Literal(Value::String(s)) if s == label))
}
