//! PostgreSQL 18 4-tier SQL keyword classification (`kwlist.h`).
//!
//! Used by the pure-Rust `pg18-parser` lexer, Pratt expression parser, and
//! DDL recursive-descent parser so unreserved keywords (`rule`, `domain`,
//! `value`, `cluster`, `statistics`, `publication`, `compression`, etc.) can
//! act freely as column/type/table names where PostgreSQL permits them.

/// PostgreSQL keyword reservation category.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeywordCategory {
    /// Unreserved keyword: allowed as column, type, function, or alias name.
    Unreserved,
    /// Column name keyword: allowed as column/table name, not as type/function name.
    ColName,
    /// Type or function name keyword: allowed as type/function name, not bare column name.
    TypeFuncName,
    /// Fully reserved SQL keyword (must be double-quoted to be used as an identifier).
    Reserved,
}

/// Returns the PostgreSQL 18 keyword category for `word` (case-insensitive, zero allocation).
pub fn classify(word: &str) -> Option<KeywordCategory> {
    if word.is_empty() || word.len() > 32 || !word.is_ascii() {
        return None;
    }
    let mut buf = [0u8; 32];
    for (slot, byte) in buf.iter_mut().zip(word.as_bytes().iter()) {
        *slot = byte.to_ascii_lowercase();
    }
    let lower = std::str::from_utf8(buf.get(..word.len())?).ok()?;
    classify_lower(lower)
}

/// True when `word` may appear as a column or table identifier without quoting.
pub fn is_col_id(word: &str) -> bool {
    !matches!(
        classify(word),
        Some(KeywordCategory::Reserved | KeywordCategory::TypeFuncName)
    )
}

/// True when `word` may appear as a type or function name without quoting.
pub fn is_type_func_name(word: &str) -> bool {
    !matches!(
        classify(word),
        Some(KeywordCategory::Reserved | KeywordCategory::ColName)
    )
}

/// True when `word` is a fully reserved PostgreSQL keyword.
pub fn is_reserved(word: &str) -> bool {
    matches!(classify(word), Some(KeywordCategory::Reserved))
}

fn classify_lower(word: &str) -> Option<KeywordCategory> {
    use KeywordCategory::{ColName, Reserved, TypeFuncName, Unreserved};
    let cat = match word {
        "abort" | "absent" | "absolute" | "access" | "action" | "add" | "admin" | "after"
        | "aggregate" | "also" | "alter" | "always" | "archive" | "asensitive" | "assertion"
        | "assignment" | "at" | "atomic" | "attach" | "attribute" | "backward" | "before"
        | "begin" | "breadth" | "by" | "cache" | "call" | "called" | "cascade" | "cascaded"
        | "catalog" | "chain" | "characteristics" | "checkpoint" | "class" | "close" | "cluster"
        | "columns" | "comment" | "comments" | "commit" | "committed" | "compression"
        | "conditional" | "configuration" | "conflict" | "connection" | "constraints"
        | "content" | "continue" | "conversion" | "copy" | "cost" | "csv" | "cube" | "current"
        | "cursor" | "cycle" | "data" | "database" | "day" | "deallocate" | "declare"
        | "defaults" | "deferred" | "definer" | "delete" | "delimiter" | "delimiters"
        | "depends" | "depth" | "detach" | "dictionary" | "disable" | "discard" | "document"
        | "domain" | "double" | "drop" | "each" | "empty" | "enable" | "encoding" | "encrypted"
        | "enforced" | "enum" | "error" | "escape" | "event" | "exclude" | "excluding"
        | "exclusive" | "execute" | "explain" | "expression" | "extension" | "external"
        | "family" | "filter" | "finalize" | "first" | "following" | "force" | "format"
        | "forward" | "function" | "functions" | "generated" | "global" | "granted" | "groups"
        | "handler" | "header" | "hold" | "hour" | "identity" | "if" | "immediate"
        | "immutable" | "implicit" | "import" | "include" | "including" | "increment" | "indent"
        | "index" | "indexes" | "inherit" | "inherits" | "inline" | "input" | "insensitive"
        | "insert" | "instead" | "invoker" | "isolation" | "keep" | "key" | "keys" | "label"
        | "language" | "large" | "last" | "leakproof" | "level" | "listen" | "load" | "local"
        | "location" | "lock" | "locked" | "logged" | "mapping" | "match" | "matched"
        | "materialized" | "maxvalue" | "merge" | "merge_action" | "method" | "minute"
        | "minvalue" | "mode" | "month" | "move" | "name" | "names" | "nested" | "new"
        | "next" | "nfc" | "nfd" | "nfkc" | "nfkd" | "no" | "normalized" | "nothing"
        | "notify" | "nowait" | "nulls" | "object" | "objects" | "of" | "off" | "oids"
        | "old" | "omit" | "operator" | "option" | "options" | "ordinality" | "others" | "over"
        | "overriding" | "owned" | "owner" | "parallel" | "parameter" | "parser" | "partial"
        | "partition" | "partitions" | "passing" | "password" | "path" | "period" | "plan"
        | "plans" | "policy" | "preceding" | "prepare" | "prepared" | "preserve" | "prior"
        | "privileges" | "procedural" | "procedure" | "procedures" | "program" | "publication"
        | "quote" | "quotes" | "range" | "read" | "reassign" | "recursive" | "ref"
        | "referencing" | "refresh" | "reindex" | "relative" | "release" | "rename"
        | "repeatable" | "replace" | "replica" | "reset" | "restart" | "restrict" | "returns"
        | "revoke" | "role" | "rollback" | "rollup" | "routine" | "routines" | "rows" | "rule"
        | "savepoint" | "scalar" | "schema" | "schemas" | "scroll" | "search" | "second"
        | "security" | "sequence" | "sequences" | "serializable" | "server" | "session"
        | "set" | "sets" | "share" | "show" | "simple" | "skip" | "snapshot" | "source"
        | "split" | "sql" | "stable" | "standalone" | "start" | "statement" | "statistics"
        | "stdin" | "stdout" | "storage" | "stored" | "strict" | "string" | "strip"
        | "subscription" | "support" | "sysid" | "system" | "tables" | "tablespace" | "target"
        | "temp" | "template" | "temporary" | "text" | "ties" | "transaction" | "transform"
        | "trigger" | "truncate" | "trusted" | "type" | "types" | "uescape" | "unbounded"
        | "unconditional" | "uncommitted" | "unencrypted" | "unknown" | "unlisten" | "unlogged"
        | "until" | "update" | "vacuum" | "valid" | "validate" | "validator" | "value"
        | "varying" | "version" | "view" | "views" | "virtual" | "volatile" | "whitespace"
        | "within" | "without" | "work" | "wrapper" | "write" | "xml" | "year" | "yes"
        | "zone" => Unreserved,

        "between" | "bigint" | "bit" | "boolean" | "char" | "character" | "coalesce"
        | "dec" | "decimal" | "exists" | "extract" | "float" | "greatest" | "grouping"
        | "inout" | "int" | "integer" | "interval" | "json" | "json_array"
        | "json_arrayagg" | "json_exists" | "json_object" | "json_objectagg"
        | "json_query" | "json_scalar" | "json_serialize" | "json_table" | "json_value"
        | "least" | "national" | "nchar" | "none" | "normalize" | "nullif" | "numeric"
        | "out" | "overlay" | "position" | "precision" | "real" | "row" | "setof"
        | "smallint" | "substring" | "time" | "timestamp" | "treat" | "trim" | "values"
        | "varchar" | "xmlattributes" | "xmlconcat" | "xmlelement" | "xmlexists"
        | "xmlforest" | "xmlnamespaces" | "xmlparse" | "xmlpi" | "xmlroot" | "xmlserialize"
        | "xmltable" => ColName,

        "authorization" | "binary" | "collation" | "concurrently" | "cross" | "current_schema"
        | "freeze" | "full" | "ilike" | "inner" | "is" | "isnull" | "join" | "left" | "like"
        | "natural" | "notnull" | "outer" | "overlaps" | "right" | "similar"
        | "tablesample" | "verbose" => TypeFuncName,

        "all" | "analyse" | "analyze" | "and" | "any" | "array" | "as" | "asc" | "asymmetric"
        | "both" | "case" | "cast" | "check" | "collate" | "column" | "constraint" | "create"
        | "current_catalog" | "current_date" | "current_role" | "current_time"
        | "current_timestamp" | "current_user" | "default" | "deferrable" | "desc"
        | "distinct" | "do" | "else" | "end" | "except" | "false" | "fetch" | "for"
        | "foreign" | "from" | "grant" | "group" | "having" | "in" | "initially" | "intersect"
        | "into" | "lateral" | "leading" | "limit" | "localtime" | "localtimestamp" | "not"
        | "null" | "offset" | "on" | "only" | "or" | "order" | "placing" | "primary"
        | "references" | "returning" | "select" | "session_user" | "some" | "symmetric"
        | "table" | "then" | "to" | "trailing" | "true" | "union" | "unique" | "user"
        | "using" | "variadic" | "when" | "where" | "window" | "with" => Reserved,

        _ => return None,
    };
    Some(cat)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_pg18_keyword_tiers() {
        assert_eq!(classify("SELECT"), Some(KeywordCategory::Reserved));
        assert_eq!(classify("rule"), Some(KeywordCategory::Unreserved));
        assert_eq!(classify("DOMAIN"), Some(KeywordCategory::Unreserved));
        assert_eq!(classify("json_table"), Some(KeywordCategory::ColName));
        assert_eq!(classify("ILIKE"), Some(KeywordCategory::TypeFuncName));
        assert!(is_col_id("domain"));
        assert!(!is_col_id("select"));
        assert!(is_type_func_name("collation"));
        assert!(!is_type_func_name("integer"));
    }
}
