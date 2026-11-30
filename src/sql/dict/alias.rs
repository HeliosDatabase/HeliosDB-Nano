//! Aliases: other names for a canonical dictionary view.
//!
//! An alias is not a second implementation. It is a name, the canonical view
//! it reads, for each of its columns the expression over the canonical
//! view's columns that produces it, and a filter that drops the rows the
//! foreign catalog would not show. The planner expands an alias into that
//! projection over a scan of the canonical view, exactly as it expands a
//! stored view, so an alias filters, joins, aggregates and describes like any
//! other relation and can never disagree with its canonical view.
//!
//! The same name may look different to different clients: an alias carries
//! the wire it answers on ([`AliasWire`]), and the calling session's
//! [`CatalogDialect`] picks the entry. Canonical `hdb_*` views look the same
//! everywhere.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::LazyLock;

use sqlparser::ast::{Ident, ObjectName, TableAlias};

use super::dictionary::DictFamily;
use crate::sql::logical_plan::LogicalPlan;
use crate::sql::planner::Planner;
use crate::storage::Catalog;
use crate::{Column, Result, Schema};

/// Which catalog shape a session sees where a name has more than one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogDialect {
    /// The embedded route and the PostgreSQL wire.
    #[default]
    PostgreSql,
    /// The MySQL wire.
    MySql,
}

/// The wire an alias answers on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AliasWire {
    /// Every route.
    Any,
    /// Only where the session's dialect is [`CatalogDialect::PostgreSql`].
    PostgreSql,
    /// Only where the session's dialect is [`CatalogDialect::MySql`].
    MySql,
}

impl AliasWire {
    fn serves(self, dialect: CatalogDialect) -> bool {
        match self {
            Self::Any => true,
            Self::PostgreSql => dialect == CatalogDialect::PostgreSql,
            Self::MySql => dialect == CatalogDialect::MySql,
        }
    }
}

thread_local! {
    static DIALECT: Cell<CatalogDialect> = const { Cell::new(CatalogDialect::PostgreSql) };
}

/// The catalog dialect of the statement the calling thread plans.
pub fn catalog_dialect() -> CatalogDialect {
    DIALECT.with(Cell::get)
}

/// Restores the previous dialect when dropped.
#[must_use = "the dialect is reset when the guard is dropped"]
pub struct DialectGuard {
    previous: CatalogDialect,
}

impl Drop for DialectGuard {
    fn drop(&mut self) {
        DIALECT.with(|cell| cell.set(self.previous));
    }
}

/// Plan the statements of the calling thread in `dialect` until the guard is
/// dropped. The MySQL wire enters [`CatalogDialect::MySql`] around a statement
/// that names a dialect-switched relation ([`mentions_dialect_switched_name`]):
/// such a statement bypasses the shared, SQL-text-keyed plan caches (see
/// `EmbeddedDatabase::current_schema_is_set`), so a plan of one shape is
/// never served to a session of the other.
pub fn enter_dialect(dialect: CatalogDialect) -> DialectGuard {
    let previous = DIALECT.with(|cell| cell.replace(dialect));
    DialectGuard { previous }
}

/// One alias of a canonical dictionary view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DictAlias {
    /// The alias, as the planner resolves it (`pg_x`, `information_schema.x`).
    pub alias: &'static str,
    /// The canonical view the alias reads.
    pub canonical: &'static str,
    /// The naming family the alias belongs to.
    pub family: DictFamily,
    /// The wire the alias answers on.
    pub wire: AliasWire,
    /// The alias's columns in order: its column name, and the SQL expression
    /// over the canonical view's columns that yields it.
    pub columns: &'static [(&'static str, &'static str)],
    /// A condition over the canonical view's columns: the rows the alias
    /// shows. `None`: every row.
    pub filter: Option<&'static str>,
}

/// The `sqlite_master` shape over `hdb_schema_objects`.
const SQLITE_MASTER_COLUMNS: &[(&str, &str)] = &[
    ("type", "object_type"),
    ("name", "object_name"),
    ("tbl_name", "table_name"),
    ("rootpage", "rootpage"),
    ("sql", "sql"),
];

/// Every alias. A name appears once per wire at most.
pub static ALIASES: &[DictAlias] = &[
    DictAlias {
        alias: "heliosdb_features",
        canonical: "hdb_features",
        family: DictFamily::Legacy,
        wire: AliasWire::Any,
        columns: &[("name", "name"), ("compiled", "compiled"), ("source", "source")],
        filter: None,
    },
    DictAlias {
        alias: "sqlite_master",
        canonical: "hdb_schema_objects",
        family: DictFamily::Sqlite,
        wire: AliasWire::Any,
        columns: SQLITE_MASTER_COLUMNS,
        filter: Some("NOT is_temporary"),
    },
    DictAlias {
        alias: "sqlite_schema",
        canonical: "hdb_schema_objects",
        family: DictFamily::Sqlite,
        wire: AliasWire::Any,
        columns: SQLITE_MASTER_COLUMNS,
        filter: Some("NOT is_temporary"),
    },
    DictAlias {
        alias: "sqlite_temp_master",
        canonical: "hdb_schema_objects",
        family: DictFamily::Sqlite,
        wire: AliasWire::Any,
        columns: SQLITE_MASTER_COLUMNS,
        filter: Some("is_temporary"),
    },
    DictAlias {
        alias: "sqlite_temp_schema",
        canonical: "hdb_schema_objects",
        family: DictFamily::Sqlite,
        wire: AliasWire::Any,
        columns: SQLITE_MASTER_COLUMNS,
        filter: Some("is_temporary"),
    },
    DictAlias {
        alias: "information_schema.processlist",
        canonical: "hdb_sessions",
        family: DictFamily::InformationSchema,
        wire: AliasWire::Any,
        columns: &[
            ("id", "pid"),
            ("user", "role_name"),
            ("host", "COALESCE(client_address, 'localhost')"),
            ("db", "database_name"),
            ("command", "CASE WHEN state = 'active' THEN 'Query' ELSE 'Sleep' END"),
            ("time", "0"),
            ("state", "state"),
            ("info", "current_statement"),
        ],
        filter: None,
    },
];

static BY_NAME: LazyLock<HashMap<&'static str, Vec<&'static DictAlias>>> = LazyLock::new(|| {
    let mut map: HashMap<&'static str, Vec<&'static DictAlias>> = HashMap::new();
    for alias in ALIASES {
        map.entry(alias.alias).or_default().push(alias);
    }
    map
});

/// The alias called `name` as the calling session's dialect sees it, if
/// `name` is one there.
pub fn alias_for(name: &str) -> Option<&'static DictAlias> {
    alias_for_dialect(name, catalog_dialect())
}

/// The alias called `name` in `dialect`.
pub fn alias_for_dialect(name: &str, dialect: CatalogDialect) -> Option<&'static DictAlias> {
    BY_NAME
        .get(name)?
        .iter()
        .find(|alias| alias.wire.serves(dialect))
        .copied()
}

/// Every entry of the alias `name`, on whichever wire (empty: not an alias).
pub fn alias_entries(name: &str) -> &'static [&'static DictAlias] {
    BY_NAME.get(name).map(Vec::as_slice).unwrap_or_default()
}

/// Whether `name` is an alias on some wire. A name of the dictionary is
/// reserved whatever wire asks.
pub fn is_alias_name(name: &str) -> bool {
    BY_NAME.contains_key(name)
}

/// Whether `sql` names a relation whose shape depends on the wire (an alias
/// with more than one entry). A cheap, case-insensitive text test the MySQL
/// wire runs before deciding to plan a statement in its own dialect.
pub fn mentions_dialect_switched_name(sql: &str) -> bool {
    static SWITCHED: LazyLock<Vec<String>> = LazyLock::new(|| {
        BY_NAME
            .iter()
            .filter(|(_, entries)| entries.iter().any(|alias| alias.wire != AliasWire::Any))
            .map(|(name, _)| name.rsplit('.').next().unwrap_or(name).to_string())
            .collect()
    });
    if SWITCHED.is_empty() {
        return false;
    }
    let lower = sql.to_ascii_lowercase();
    SWITCHED.iter().any(|name| lower.contains(name.as_str()))
}

/// The dictionary name a written relation name stands for, whatever its
/// case, quoting and qualifier: `"information_schema"."TABLES"`,
/// `heliosdb.pg_catalog.pg_class`, `main.sqlite_master`,
/// `db.information_schema.tables`. `None` when the name is no dictionary name
/// (the caller keeps resolving it as a table).
///
/// A third, leading part is the database (catalog) and is not checked: there
/// is one database per server process.
pub fn dictionary_key(parts: &[Ident]) -> Option<String> {
    let lower: Vec<String> = parts.iter().map(|part| part.value.to_ascii_lowercase()).collect();
    let (schema, name) = match lower.as_slice() {
        [name] => (None, name.as_str()),
        [schema, name] | [_, schema, name] => (Some(schema.as_str()), name.as_str()),
        _ => return None,
    };
    let candidate = match schema {
        None | Some("pg_catalog") => name.to_string(),
        Some("information_schema") => format!("information_schema.{name}"),
        // SQLite: `main` is the database file, `temp` the temporary one.
        Some("main") if name.starts_with("sqlite_") => name.to_string(),
        Some("temp") => match name {
            "sqlite_master" => "sqlite_temp_master".to_string(),
            "sqlite_schema" => "sqlite_temp_schema".to_string(),
            other => other.to_string(),
        },
        Some("hdb") => format!("hdb_{name}"),
        Some(schema @ ("mysql" | "performance_schema" | "sys")) => format!("{schema}.{name}"),
        Some(_) => return None,
    };
    super::is_dictionary_name(&candidate).then_some(candidate)
}

/// Whether `parts` qualify a name with `pg_catalog`. Such a name that is no
/// dictionary name names nothing: `pg_catalog.users` is not the user table
/// `users`.
pub fn qualified_by_pg_catalog(parts: &[Ident]) -> bool {
    parts.len() >= 2
        && parts
            .get(parts.len() - 2)
            .is_some_and(|schema| schema.value.eq_ignore_ascii_case("pg_catalog"))
}

/// A double-quoted SQL identifier.
fn quoted(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// A relation name, each dotted part quoted.
fn quoted_relation(name: &str) -> String {
    name.split('.').map(quoted).collect::<Vec<_>>().join(".")
}

impl DictAlias {
    /// The query the alias stands for.
    pub fn select_sql(&self) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|(column, expression)| format!("{expression} AS {}", quoted(column)))
            .collect();
        let mut sql = format!("SELECT {} FROM {}", columns.join(", "), quoted_relation(self.canonical));
        if let Some(filter) = self.filter {
            sql.push_str(" WHERE ");
            sql.push_str(filter);
        }
        sql
    }

    /// The alias's columns, typed, when every one of them is a plain column of
    /// the canonical view. `None` when a column is a computed expression: its
    /// type is then only known to the planner.
    pub fn schema(&self) -> Option<Schema> {
        let canonical = crate::sql::phase3::SystemViewRegistry::shared().get_schema(self.canonical)?;
        let mut columns = Vec::with_capacity(self.columns.len());
        for (name, expression) in self.columns {
            let source = canonical.columns.iter().find(|column| column.name == *expression)?;
            let mut column: Column = source.clone();
            column.name = (*name).to_string();
            columns.push(column);
        }
        Some(Schema { columns })
    }
}

/// The columns of the dictionary relation `name`: a registered view's, or an
/// alias's when they can be typed without planning.
pub fn dictionary_schema(name: &str) -> Option<Schema> {
    crate::sql::phase3::SystemViewRegistry::shared()
        .get_schema(name)
        .cloned()
        .or_else(|| alias_for(name).and_then(DictAlias::schema))
}

impl Planner<'_> {
    /// Plan a reference to a dictionary alias: the alias's projection over a
    /// scan of its canonical view, known by the name the statement uses for
    /// it. `Ok(None)` when `table_name` is not an alias, or when a user table
    /// of that name exists and therefore wins.
    pub(crate) fn dictionary_alias_to_plan(
        &self,
        table_name: &str,
        written_name: &ObjectName,
        table_alias: Option<&TableAlias>,
        catalog: Option<&Catalog<'_>>,
    ) -> Result<Option<LogicalPlan>> {
        let Some(dict_alias) = alias_for(table_name) else {
            return Ok(None);
        };
        if !super::reserved::names_dictionary_view(table_name, catalog) {
            return Ok(None);
        }
        let marked = dict_alias.select_sql().replace(
            &quoted_relation(dict_alias.canonical),
            &quoted(&format!(
                "{}{}",
                super::reserved::CANONICAL_SCAN_MARKER,
                dict_alias.canonical
            )),
        );
        let statement = crate::sql::Parser::new().parse_one(&marked)?;
        let planner = match catalog {
            Some(catalog) => Planner::with_catalog(catalog),
            None => Planner::new(),
        };
        let plan = planner.statement_to_plan(statement)?;
        let known_as = match table_alias {
            Some(alias) => Self::normalize_ident(&alias.name),
            None => written_name
                .0
                .last()
                .map_or_else(|| table_name.to_string(), Self::normalize_ident),
        };
        let stamped = Self::stamp_derived_plan(plan, &known_as, &[])?;
        // The projection names each of its columns: no wildcard is involved.
        self.set_written_select_list_of_factor(true);
        Ok(Some(stamped))
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)]
mod tests {
    use super::*;

    #[test]
    fn every_alias_reads_a_registered_view_and_is_not_one_itself() {
        let registry = crate::sql::phase3::SystemViewRegistry::shared();
        let mut seen = std::collections::HashSet::new();
        for alias in ALIASES {
            assert!(
                seen.insert((alias.alias, format!("{:?}", alias.wire))),
                "{} is listed twice for one wire",
                alias.alias
            );
            assert!(
                registry.is_system_view(alias.canonical),
                "{} reads {}, which is not registered",
                alias.alias,
                alias.canonical
            );
            assert!(
                !registry.is_system_view(alias.alias),
                "{} is both an alias and a view",
                alias.alias
            );
            assert!(
                alias_for(alias.canonical).is_none(),
                "an alias of an alias: {}",
                alias.alias
            );
            assert!(!alias.columns.is_empty());
            // The alias's query parses.
            crate::sql::Parser::new().parse_one(&alias.select_sql()).unwrap();
        }
    }

    #[test]
    fn names_resolve_whatever_their_case_quoting_or_qualifier() {
        let unquoted = |parts: &[&str]| -> Vec<Ident> { parts.iter().map(|p| Ident::new(*p)).collect() };
        let quoted_parts =
            |parts: &[&str]| -> Vec<Ident> { parts.iter().map(|p| Ident::with_quote('"', *p)).collect() };
        assert_eq!(
            dictionary_key(&quoted_parts(&["information_schema", "TABLES"])).as_deref(),
            Some("information_schema.tables")
        );
        assert_eq!(
            dictionary_key(&unquoted(&["INFORMATION_SCHEMA", "TABLES"])).as_deref(),
            Some("information_schema.tables")
        );
        assert_eq!(
            dictionary_key(&unquoted(&["heliosdb", "pg_catalog", "pg_class"])).as_deref(),
            Some("pg_class")
        );
        assert_eq!(
            dictionary_key(&unquoted(&["db", "information_schema", "tables"])).as_deref(),
            Some("information_schema.tables")
        );
        assert_eq!(
            dictionary_key(&unquoted(&["main", "sqlite_master"])).as_deref(),
            Some("sqlite_master")
        );
        assert_eq!(
            dictionary_key(&unquoted(&["temp", "sqlite_master"])).as_deref(),
            Some("sqlite_temp_master")
        );
        assert_eq!(dictionary_key(&unquoted(&["pg_catalog", "users"])), None);
        assert_eq!(dictionary_key(&unquoted(&["app", "pg_class"])), None);
        assert!(qualified_by_pg_catalog(&unquoted(&["pg_catalog", "users"])));
        assert!(qualified_by_pg_catalog(&quoted_parts(&["x", "PG_CATALOG", "users"])));
        assert!(!qualified_by_pg_catalog(&unquoted(&["users"])));
    }

    #[test]
    fn the_dialect_guard_restores_the_previous_dialect() {
        assert_eq!(catalog_dialect(), CatalogDialect::PostgreSql);
        {
            let _guard = enter_dialect(CatalogDialect::MySql);
            assert_eq!(catalog_dialect(), CatalogDialect::MySql);
            {
                let _inner = enter_dialect(CatalogDialect::PostgreSql);
                assert_eq!(catalog_dialect(), CatalogDialect::PostgreSql);
            }
            assert_eq!(catalog_dialect(), CatalogDialect::MySql);
        }
        assert_eq!(catalog_dialect(), CatalogDialect::PostgreSql);
    }

    #[test]
    fn a_filter_is_the_where_clause() {
        let alias = alias_for("sqlite_temp_master").expect("alias");
        assert!(alias
            .select_sql()
            .ends_with(" FROM \"hdb_schema_objects\" WHERE is_temporary"));
    }

    #[test]
    fn the_first_alias() {
        let alias = alias_for("heliosdb_features").expect("alias");
        assert_eq!(alias.canonical, "hdb_features");
        assert_eq!(
            alias.select_sql(),
            "SELECT name AS \"name\", compiled AS \"compiled\", source AS \"source\" FROM \"hdb_features\""
        );
        let schema = alias.schema().expect("plain columns are typed");
        let canonical = dictionary_schema("hdb_features").expect("canonical");
        assert_eq!(
            schema
                .columns
                .iter()
                .map(|c| (&c.name, &c.data_type))
                .collect::<Vec<_>>(),
            canonical
                .columns
                .iter()
                .map(|c| (&c.name, &c.data_type))
                .collect::<Vec<_>>()
        );
        assert!(alias_for("hdb_features").is_none());
        assert!(dictionary_schema("heliosdb_features").is_some());
        assert!(dictionary_schema("no_such_view").is_none());
        assert_eq!(
            quoted_relation("information_schema.tables"),
            "\"information_schema\".\"tables\""
        );
    }
}
