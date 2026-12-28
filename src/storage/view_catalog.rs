//! Regular View catalog management
//!
//! This module implements metadata storage for regular (non-materialized) views.
//! Regular views are virtual tables whose contents are defined by a SQL query.
//! Unlike materialized views, they don't store data - the query is executed
//! at query time by expanding the view definition.

use super::StorageEngine;
use crate::{Error, Result, Schema};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Key prefix for view metadata in storage
const VIEW_METADATA_PREFIX: &str = "__view_metadata__";

/// Metadata for a regular view
///
/// `creator_schema` and `creator_search_path` are declared LAST on purpose: bincode
/// is positional and not self-describing, so appending fields keeps the layout
/// append-compatible with older serialized views (`LegacyViewMetadataV1` and
/// `LegacyViewMetadataV0` fallbacks in [`ViewCatalog::get_view`] read those
/// older blobs).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViewMetadata {
    /// Unique view name
    pub view_name: String,
    /// SQL query definition (stored as text for expansion)
    pub query_sql: String,
    /// Schema of the view result (column names and types)
    pub schema: Schema,
    /// Timestamp when the view was created
    pub created_at: DateTime<Utc>,
    /// Whether this view was created with OR REPLACE
    pub or_replace: bool,
    /// The creating session's `search_path` schema (first non-`public` entry),
    /// captured at CREATE so the view body BINDS to the schema it was defined
    /// under — not the reading session's `search_path`. `None` = created under
    /// `public` (bare names in the body resolve as `public`), which also matches
    /// the pre-namespacing semantics of any view stored without this field.
    pub creator_schema: Option<String>,
    /// Full ordered `search_path` captured at CREATE so multi-schema views
    /// (`SET search_path = s1, s2`) preserve precedence for all schemas.
    pub creator_search_path: Vec<String>,
}

/// Pre-namespacing on-disk layout of [`ViewMetadata`] (no `creator_schema` or `creator_search_path`).
#[derive(Deserialize)]
struct LegacyViewMetadataV0 {
    view_name: String,
    query_sql: String,
    schema: Schema,
    created_at: DateTime<Utc>,
    or_replace: bool,
}

impl From<LegacyViewMetadataV0> for ViewMetadata {
    fn from(legacy: LegacyViewMetadataV0) -> Self {
        Self {
            view_name: legacy.view_name,
            query_sql: legacy.query_sql,
            schema: legacy.schema,
            created_at: legacy.created_at,
            or_replace: legacy.or_replace,
            creator_schema: None,
            creator_search_path: Vec::new(),
        }
    }
}

/// Single-schema namespaced on-disk layout of [`ViewMetadata`] (no `creator_search_path`).
#[derive(Deserialize)]
struct LegacyViewMetadataV1 {
    view_name: String,
    query_sql: String,
    schema: Schema,
    created_at: DateTime<Utc>,
    or_replace: bool,
    creator_schema: Option<String>,
}

impl From<LegacyViewMetadataV1> for ViewMetadata {
    fn from(legacy: LegacyViewMetadataV1) -> Self {
        let creator_search_path = legacy.creator_schema.iter().cloned().collect();
        Self {
            view_name: legacy.view_name,
            query_sql: legacy.query_sql,
            schema: legacy.schema,
            created_at: legacy.created_at,
            or_replace: legacy.or_replace,
            creator_schema: legacy.creator_schema,
            creator_search_path,
        }
    }
}

impl ViewMetadata {
    /// Create a new view metadata
    pub fn new(view_name: String, query_sql: String, schema: Schema) -> Self {
        Self {
            view_name,
            query_sql,
            schema,
            created_at: Utc::now(),
            or_replace: false,
            creator_schema: None,
            creator_search_path: Vec::new(),
        }
    }

    /// Create with OR REPLACE flag
    pub fn with_or_replace(mut self, or_replace: bool) -> Self {
        self.or_replace = or_replace;
        self
    }

    /// Set the creating session's schema (from `search_path`) so the view body
    /// binds at CREATE, not per-reader. `None` = created under `public`.
    pub fn with_creator_schema(mut self, creator_schema: Option<String>) -> Self {
        self.creator_schema = creator_schema;
        self
    }

    /// Set the creating session's full ordered `search_path`.
    pub fn with_creator_search_path(mut self, creator_search_path: Vec<String>) -> Self {
        self.creator_search_path = creator_search_path;
        self
    }
}

/// Regular view catalog manager
pub struct ViewCatalog<'a> {
    storage: &'a StorageEngine,
}

impl<'a> ViewCatalog<'a> {
    /// Create a new view catalog
    pub fn new(storage: &'a StorageEngine) -> Self {
        Self { storage }
    }

    /// Generate the storage key for a view
    fn view_key(view_name: &str) -> Vec<u8> {
        format!("{}{}", VIEW_METADATA_PREFIX, view_name).into_bytes()
    }

    /// Create a new view in the catalog
    pub fn create_view(&self, metadata: ViewMetadata, if_not_exists: bool, or_replace: bool) -> Result<()> {
        let key = Self::view_key(&metadata.view_name);

        // Check if view already exists
        if let Some(_existing) = self.storage.get(&key)? {
            if or_replace {
                // Replace existing view
                tracing::info!("Replacing existing view '{}'", metadata.view_name);
            } else if if_not_exists {
                // Silently ignore
                tracing::debug!("View '{}' already exists, IF NOT EXISTS specified", metadata.view_name);
                return Ok(());
            } else {
                return Err(Error::query_execution(format!(
                    "View '{}' already exists",
                    metadata.view_name
                )));
            }
        }

        // Serialize and store
        let value = bincode::serialize(&metadata)
            .map_err(|e| Error::storage(format!("Failed to serialize view metadata: {}", e)))?;

        // GH#36: represent the view in the logical WAL, or a replica never learns
        // it exists. Spec R5.3: the record and the entry are ONE write group.
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(&key, &value)?;
        ddl.log(super::WalOperation::CreateView {
            name: metadata.view_name.clone(),
            definition: value,
        });
        ddl.commit()?.wait_replicated();
        tracing::info!("Created view '{}'", metadata.view_name);

        Ok(())
    }

    /// Check if a view exists
    pub fn view_exists(&self, view_name: &str) -> Result<bool> {
        let key = Self::view_key(view_name);
        Ok(self.storage.get(&key)?.is_some())
    }

    /// Get view metadata
    pub fn get_view(&self, view_name: &str) -> Result<ViewMetadata> {
        let key = Self::view_key(view_name);
        match self.storage.get(&key)? {
            // Try the current layout first, then V1 (with creator_schema only),
            // then V0 (pre-namespacing).
            Some(data) => bincode::deserialize::<ViewMetadata>(&data)
                .or_else(|_| bincode::deserialize::<LegacyViewMetadataV1>(&data).map(ViewMetadata::from))
                .or_else(|_| {
                    bincode::deserialize::<LegacyViewMetadataV0>(&data)
                        .map(ViewMetadata::from)
                        .map_err(|e| Error::storage(format!("Failed to deserialize view metadata: {}", e)))
                }),
            None => Err(Error::query_execution(format!("View '{}' does not exist", view_name))),
        }
    }

    /// Exact current or legacy layout: corrupt current tails must not silently
    /// erase creator_schema by falling back to a valid legacy prefix.
    pub(crate) fn get_view_for_physical_snapshot(&self, name: &str) -> Result<ViewMetadata> {
        use bincode::Options as _;
        let bytes = self
            .storage
            .get(&Self::view_key(name))?
            .ok_or_else(|| Error::storage(format!("physical snapshot view '{name}' disappeared")))?;
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize::<ViewMetadata>(&bytes)
            .or_else(|_| {
                bincode::DefaultOptions::new()
                    .with_fixint_encoding()
                    .reject_trailing_bytes()
                    .deserialize::<LegacyViewMetadataV1>(&bytes)
                    .map(ViewMetadata::from)
            })
            .or_else(|_| {
                bincode::DefaultOptions::new()
                    .with_fixint_encoding()
                    .reject_trailing_bytes()
                    .deserialize::<LegacyViewMetadataV0>(&bytes)
                    .map(ViewMetadata::from)
            })
            .map_err(|e| Error::storage(format!("physical snapshot view '{name}' cannot be decoded: {e}")))
    }

    /// Drop a view
    pub fn drop_view(&self, view_name: &str, if_exists: bool) -> Result<()> {
        let key = Self::view_key(view_name);

        if !self.view_exists(view_name)? {
            if if_exists {
                return Ok(());
            } else {
                return Err(Error::query_execution(format!("View '{}' does not exist", view_name)));
            }
        }

        // GH#36: represent the drop; without this the metadata delete reached
        // `StorageEngine::delete`, which (for a non-`meta:` key) logged a bogus
        // `Delete { table: "unknown" }` row operation into the CDC stream. Spec
        // R5.3: the delete and the entry are ONE write group.
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.delete(&key);
        super::Catalog::stage_object_comment_drop("view", view_name, &mut ddl);
        ddl.log(super::WalOperation::DropView {
            name: view_name.to_string(),
        });
        ddl.commit()?.wait_replicated();
        tracing::info!("Dropped view '{}'", view_name);

        Ok(())
    }

    /// GH#36: restore a plain view definition from a replicated WAL entry.
    pub fn restore_view_from_wal(&self, view_name: &str, definition: &[u8]) -> Result<()> {
        self.storage.put(&Self::view_key(view_name), definition)
    }

    /// GH#36: drop a view during replay, tolerating an already-absent record.
    pub fn drop_view_from_wal(&self, view_name: &str) -> Result<()> {
        let key = Self::view_key(view_name);
        if self.storage.get(&key)?.is_some() {
            self.storage.delete(&key)?;
        }
        Ok(())
    }

    /// List all views (including any uncommitted view creations/drops in the active `DdlJournal`).
    pub fn list_views(&self) -> Result<Vec<String>> {
        Ok(self.storage.keys_with_prefix_suffixes(VIEW_METADATA_PREFIX))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::Config;
    use crate::{Column, DataType};
    use tempfile::tempdir;

    #[test]
    fn test_create_view() {
        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("name", DataType::Text),
        ]);

        let metadata = ViewMetadata::new(
            "test_view".to_string(),
            "SELECT id, name FROM users WHERE active = true".to_string(),
            schema,
        );

        catalog.create_view(metadata, false, false).unwrap();
        assert!(catalog.view_exists("test_view").unwrap());
    }

    #[test]
    fn test_view_or_replace() {
        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);

        let metadata1 = ViewMetadata::new("test_view".to_string(), "SELECT id FROM t1".to_string(), schema.clone());
        catalog.create_view(metadata1, false, false).unwrap();

        // Should fail without OR REPLACE
        let metadata2 = ViewMetadata::new("test_view".to_string(), "SELECT id FROM t2".to_string(), schema.clone());
        assert!(catalog.create_view(metadata2.clone(), false, false).is_err());

        // Should succeed with OR REPLACE
        catalog.create_view(metadata2, false, true).unwrap();

        let retrieved = catalog.get_view("test_view").unwrap();
        assert!(retrieved.query_sql.contains("t2"));
    }

    #[test]
    fn test_drop_view() {
        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        let metadata = ViewMetadata::new("test_view".to_string(), "SELECT id FROM t".to_string(), schema);

        catalog.create_view(metadata, false, false).unwrap();
        assert!(catalog.view_exists("test_view").unwrap());

        catalog.drop_view("test_view", false).unwrap();
        assert!(!catalog.view_exists("test_view").unwrap());
    }

    #[test]
    fn test_drop_view_if_exists() {
        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        // Should fail without IF EXISTS
        assert!(catalog.drop_view("nonexistent", false).is_err());

        // Should succeed with IF EXISTS
        catalog.drop_view("nonexistent", true).unwrap();
    }

    /// A round-tripped view carries its `creator_schema` (view body binds at
    /// CREATE).
    #[test]
    fn test_creator_schema_round_trips() {
        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        let metadata = ViewMetadata::new("cs_view".to_string(), "SELECT id FROM t".to_string(), schema)
            .with_creator_schema(Some("a".to_string()));
        catalog.create_view(metadata, false, false).unwrap();

        let got = catalog.get_view("cs_view").unwrap();
        assert_eq!(got.creator_schema.as_deref(), Some("a"));
    }

    /// BACKWARD COMPAT: a view serialized in the PRE-namespacing layout (no
    /// `creator_schema` field) must still deserialize, defaulting the field to
    /// `None` (created under `public`). Proves the bincode append-compat +
    /// legacy fallback in `get_view`.
    #[test]
    fn test_legacy_view_without_creator_schema_defaults_none() {
        use serde::Serialize;

        // The exact pre-change field layout (creator_schema absent).
        #[derive(Serialize)]
        struct OldViewMetadata {
            view_name: String,
            query_sql: String,
            schema: Schema,
            created_at: DateTime<Utc>,
            or_replace: bool,
        }

        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let old = OldViewMetadata {
            view_name: "legacy_view".to_string(),
            query_sql: "SELECT id FROM t".to_string(),
            schema: Schema::new(vec![Column::new("id", DataType::Int4)]),
            created_at: Utc::now(),
            or_replace: false,
        };
        // Store it under the same key the catalog uses, in the OLD layout.
        let bytes = bincode::serialize(&old).unwrap();
        storage.put(&ViewCatalog::view_key("legacy_view"), &bytes).unwrap();

        // get_view must fall back to the legacy shape and yield creator_schema=None.
        let got = catalog.get_view("legacy_view").unwrap();
        assert_eq!(got.view_name, "legacy_view");
        assert_eq!(got.query_sql, "SELECT id FROM t");
        assert_eq!(got.creator_schema, None, "absent field must default to None (public)");
        assert!(
            got.creator_search_path.is_empty(),
            "absent creator_search_path must default to empty"
        );
    }

    #[test]
    fn test_creator_search_path_round_trips_and_v1_fallback() {
        use serde::Serialize;

        #[derive(Serialize)]
        struct LegacyV1ViewMetadata {
            view_name: String,
            query_sql: String,
            schema: Schema,
            created_at: DateTime<Utc>,
            or_replace: bool,
            creator_schema: Option<String>,
        }

        let _dir = tempdir().unwrap();
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).unwrap();
        let catalog = ViewCatalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        let metadata = ViewMetadata::new(
            "multi_sp_view".to_string(),
            "SELECT id FROM t".to_string(),
            schema.clone(),
        )
        .with_creator_schema(Some("s1".to_string()))
        .with_creator_search_path(vec!["s1".to_string(), "s2".to_string(), "public".to_string()]);
        catalog.create_view(metadata, false, false).unwrap();

        let got = catalog.get_view("multi_sp_view").unwrap();
        assert_eq!(got.creator_schema.as_deref(), Some("s1"));
        assert_eq!(got.creator_search_path, vec!["s1", "s2", "public"]);

        let got_snap = catalog.get_view_for_physical_snapshot("multi_sp_view").unwrap();
        assert_eq!(got_snap.creator_search_path, vec!["s1", "s2", "public"]);

        // Legacy V1 (creator_schema present, creator_search_path absent) must derive creator_search_path.
        let v1 = LegacyV1ViewMetadata {
            view_name: "legacy_v1_view".to_string(),
            query_sql: "SELECT id FROM t".to_string(),
            schema,
            created_at: Utc::now(),
            or_replace: false,
            creator_schema: Some("s1".to_string()),
        };
        let bytes = bincode::serialize(&v1).unwrap();
        storage.put(&ViewCatalog::view_key("legacy_v1_view"), &bytes).unwrap();

        let got_v1 = catalog.get_view("legacy_v1_view").unwrap();
        assert_eq!(got_v1.creator_schema.as_deref(), Some("s1"));
        assert_eq!(got_v1.creator_search_path, vec!["s1"]);

        let got_v1_snap = catalog.get_view_for_physical_snapshot("legacy_v1_view").unwrap();
        assert_eq!(got_v1_snap.creator_schema.as_deref(), Some("s1"));
        assert_eq!(got_v1_snap.creator_search_path, vec!["s1"]);

        // Corrupt trailing bytes on a current-format blob must NOT silently fall back to V1/V0.
        let mut corrupt = bincode::serialize(&got).unwrap();
        corrupt.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        storage.put(&ViewCatalog::view_key("corrupt_view"), &corrupt).unwrap();
        assert!(catalog.get_view_for_physical_snapshot("corrupt_view").is_err());
    }
}
