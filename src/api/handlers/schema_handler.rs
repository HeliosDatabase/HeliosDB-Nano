//! Schema inference, SQL DDL validation, and AST-based schema comparison handlers.

use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use sqlparser::ast::{ColumnDef, ColumnOption, DataType as AstDataType, Statement, TableConstraint};
use std::collections::{BTreeMap, HashSet};

use crate::api::caller::Caller;
use crate::api::models::ApiError;
use crate::api::server::AppState;
use crate::sql::pg_dialect::PgDialect;

/// Schema inference request.
#[derive(Debug, Deserialize)]
pub struct InferSchemaRequest {
    pub samples: Vec<serde_json::Value>,
    pub table_name: Option<String>,
    pub options: Option<InferenceOptions>,
}

/// Schema inference options.
#[derive(Debug, Deserialize, Clone)]
pub struct InferenceOptions {
    #[serde(default = "default_true")]
    pub detect_nullable: bool,
    #[serde(default = "default_true")]
    pub detect_unique: bool,
    #[serde(default = "default_true")]
    pub detect_primary_key: bool,
    #[serde(default)]
    pub detect_foreign_keys: bool,
    #[serde(default = "default_true")]
    pub suggest_indexes: bool,
    #[serde(default = "default_true")]
    pub prefer_narrow_types: bool,
    #[serde(default = "default_max_varchar")]
    pub max_varchar_length: usize,
    #[serde(default = "default_true")]
    pub detect_vectors: bool,
    #[serde(default = "default_true")]
    pub detect_json: bool,
}

impl Default for InferenceOptions {
    fn default() -> Self {
        Self {
            detect_nullable: true,
            detect_unique: true,
            detect_primary_key: true,
            detect_foreign_keys: false,
            suggest_indexes: true,
            prefer_narrow_types: true,
            max_varchar_length: 255,
            detect_vectors: true,
            detect_json: true,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_max_varchar() -> usize {
    255
}

/// Inferred schema response.
#[derive(Debug, Serialize)]
pub struct InferredSchema {
    pub table_name: String,
    pub columns: Vec<InferredColumn>,
    pub primary_key: Option<Vec<String>>,
    pub indexes: Vec<SuggestedIndex>,
    pub constraints: Vec<InferredConstraint>,
    pub ddl: String,
    pub confidence: f32,
    pub warnings: Vec<String>,
}

/// Inferred column descriptor.
#[derive(Debug, Serialize)]
pub struct InferredColumn {
    pub name: String,
    pub sql_type: String,
    pub nullable: bool,
    pub unique: bool,
    pub default: Option<String>,
    pub confidence: f32,
    pub alternatives: Vec<String>,
    pub detected_pattern: Option<String>,
    pub statistics: Option<ColumnStatistics>,
}

/// Column sample statistics.
#[derive(Debug, Serialize)]
pub struct ColumnStatistics {
    pub null_count: usize,
    pub distinct_count: usize,
    pub min: Option<serde_json::Value>,
    pub max: Option<serde_json::Value>,
    pub avg_length: Option<f32>,
    pub max_length: Option<usize>,
}

/// Suggested index descriptor.
#[derive(Debug, Serialize)]
pub struct SuggestedIndex {
    pub name: String,
    pub columns: Vec<String>,
    pub index_type: String,
    pub reason: String,
}

/// Inferred constraint descriptor.
#[derive(Debug, Serialize)]
pub struct InferredConstraint {
    pub constraint_type: String,
    pub columns: Vec<String>,
    pub expression: Option<String>,
    pub references: Option<ForeignKeyRef>,
}

/// Foreign key reference.
#[derive(Debug, Serialize)]
pub struct ForeignKeyRef {
    pub table: String,
    pub columns: Vec<String>,
}

/// Batch schema inference request.
#[derive(Debug, Deserialize)]
pub struct BatchInferRequest {
    pub tables: Vec<TableSamples>,
    #[serde(default)]
    pub detect_relationships: bool,
    pub options: Option<InferenceOptions>,
}

/// Sample rows for one table.
#[derive(Debug, Deserialize)]
pub struct TableSamples {
    pub name: String,
    pub samples: Vec<serde_json::Value>,
}

/// Batch inference response.
#[derive(Debug, Serialize)]
pub struct BatchInferResponse {
    pub schemas: Vec<InferredSchema>,
    pub relationships: Vec<DetectedRelationship>,
    pub combined_ddl: String,
}

/// Detected inter-table foreign-key relationship.
#[derive(Debug, Serialize)]
pub struct DetectedRelationship {
    pub from_table: String,
    pub from_column: String,
    pub to_table: String,
    pub to_column: String,
    pub relationship_type: String,
    pub confidence: f32,
}

/// Schema comparison request.
#[derive(Debug, Deserialize)]
pub struct CompareSchemaRequest {
    pub source: String,
    pub target: String,
    #[serde(default = "default_true")]
    pub generate_migration: bool,
}

/// Schema comparison response.
#[derive(Debug, Serialize)]
pub struct SchemaComparisonResponse {
    pub changes: Vec<SchemaDifference>,
    pub differences: Vec<SchemaDifference>,
    pub forward_migration: Option<String>,
    pub backward_migration: Option<String>,
    pub is_compatible: bool,
}

/// Single structural schema difference.
#[derive(Debug, Clone, Serialize)]
pub struct SchemaDifference {
    pub diff_type: String,
    pub object: String,
    pub source_state: Option<String>,
    pub target_state: Option<String>,
    pub breaking: bool,
}

/// Validate schema request.
#[derive(Debug, Deserialize)]
pub struct ValidateSchemaRequest {
    pub ddl: String,
    pub rules: Option<Vec<String>>,
}

/// Schema validation response.
#[derive(Debug, Serialize)]
pub struct SchemaValidationResponse {
    pub valid: bool,
    pub errors: Vec<ValidationError>,
    pub warnings: Vec<ValidationWarning>,
    pub suggestions: Vec<String>,
}

/// Validation error detail.
#[derive(Debug, Serialize)]
pub struct ValidationError {
    pub code: String,
    pub message: String,
    pub location: Option<String>,
}

/// Validation warning detail.
#[derive(Debug, Serialize)]
pub struct ValidationWarning {
    pub code: String,
    pub message: String,
    pub location: Option<String>,
}

fn infer_single_table(table_name: &str, samples: &[serde_json::Value], options: &InferenceOptions) -> InferredSchema {
    let mut column_types: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut null_counts: BTreeMap<String, usize> = BTreeMap::new();
    let mut distinct_vals: BTreeMap<String, HashSet<String>> = BTreeMap::new();
    let total_samples = samples.len();

    for sample in samples {
        if let serde_json::Value::Object(obj) = sample {
            for (key, value) in obj {
                let entry = column_types.entry(key.clone()).or_default();
                match value {
                    serde_json::Value::Null => {
                        *null_counts.entry(key.clone()).or_insert(0) += 1;
                    }
                    serde_json::Value::Bool(v) => {
                        entry.push("BOOLEAN".to_string());
                        distinct_vals.entry(key.clone()).or_default().insert(v.to_string());
                    }
                    serde_json::Value::Number(n) => {
                        let ty = if n.is_i64() {
                            if options.prefer_narrow_types {
                                "INTEGER"
                            } else {
                                "BIGINT"
                            }
                        } else {
                            "DOUBLE PRECISION"
                        };
                        entry.push(ty.to_string());
                        distinct_vals.entry(key.clone()).or_default().insert(n.to_string());
                    }
                    serde_json::Value::String(s) => {
                        let ty = if s.len() > options.max_varchar_length {
                            "TEXT".to_string()
                        } else {
                            let cap = (s.len().max(16) * 2).min(options.max_varchar_length);
                            format!("VARCHAR({cap})")
                        };
                        entry.push(ty);
                        distinct_vals.entry(key.clone()).or_default().insert(s.clone());
                    }
                    serde_json::Value::Array(arr) => {
                        let ty = if options.detect_vectors
                            && !arr.is_empty()
                            && arr.iter().all(serde_json::Value::is_number)
                        {
                            format!("VECTOR({})", arr.len())
                        } else if options.detect_json {
                            "JSONB".to_string()
                        } else {
                            "JSON".to_string()
                        };
                        entry.push(ty);
                    }
                    serde_json::Value::Object(_) => {
                        let ty = if options.detect_json { "JSONB" } else { "JSON" };
                        entry.push(ty.to_string());
                    }
                }
            }
        }
    }

    let mut columns = Vec::with_capacity(column_types.len());
    let mut indexes = Vec::new();
    let mut pk_cols: Option<Vec<String>> = None;

    for (name, types) in column_types {
        let seen = types.len();
        let nulls = null_counts.get(&name).copied().unwrap_or(0)
            + total_samples.saturating_sub(seen + null_counts.get(&name).copied().unwrap_or(0));
        let is_nullable = options.detect_nullable && nulls > 0;
        let distinct_count = distinct_vals.get(&name).map_or(0, HashSet::len);
        let is_unique = options.detect_unique && total_samples > 1 && distinct_count == total_samples && nulls == 0;

        // Widen mixed numeric/string types safely.
        let sql_type = if types.iter().any(|t| t == "TEXT") {
            "TEXT".to_string()
        } else if types.iter().any(|t| t.starts_with("VARCHAR(")) {
            types
                .iter()
                .find(|t| t.starts_with("VARCHAR("))
                .cloned()
                .unwrap_or_else(|| "TEXT".to_string())
        } else if types.iter().any(|t| t == "DOUBLE PRECISION") {
            "DOUBLE PRECISION".to_string()
        } else {
            types.first().cloned().unwrap_or_else(|| "TEXT".to_string())
        };

        if options.detect_primary_key && pk_cols.is_none() && name == "id" && !is_nullable {
            pk_cols = Some(vec![name.clone()]);
        } else if options.suggest_indexes && sql_type.starts_with("VECTOR(") {
            indexes.push(SuggestedIndex {
                name: format!("idx_{table_name}_{name}_hnsw"),
                columns: vec![name.clone()],
                index_type: "hnsw".to_string(),
                reason: "Vector similarity search acceleration".to_string(),
            });
        } else if options.suggest_indexes && name.ends_with("_id") {
            indexes.push(SuggestedIndex {
                name: format!("idx_{table_name}_{name}"),
                columns: vec![name.clone()],
                index_type: "btree".to_string(),
                reason: "Foreign key join/filter column".to_string(),
            });
        }

        columns.push(InferredColumn {
            name,
            sql_type,
            nullable: is_nullable,
            unique: is_unique,
            default: None,
            confidence: if is_nullable { 0.85 } else { 0.95 },
            alternatives: Vec::new(),
            detected_pattern: None,
            statistics: Some(ColumnStatistics {
                null_count: nulls,
                distinct_count,
                min: None,
                max: None,
                avg_length: None,
                max_length: None,
            }),
        });
    }

    let mut ddl_lines: Vec<String> = columns
        .iter()
        .map(|c| {
            let null_sql = if c.nullable { "" } else { " NOT NULL" };
            format!("    {} {}{}", c.name, c.sql_type, null_sql)
        })
        .collect();
    if let Some(ref pk) = pk_cols {
        ddl_lines.push(format!("    PRIMARY KEY ({})", pk.join(", ")));
    }
    let ddl = format!("CREATE TABLE {table_name} (\n{}\n);", ddl_lines.join(",\n"));
    let mut warnings = Vec::new();
    if pk_cols.is_none() {
        warnings.push(format!("No primary key column detected on table '{table_name}'"));
    }

    InferredSchema {
        table_name: table_name.to_string(),
        columns,
        primary_key: pk_cols,
        indexes,
        constraints: Vec::new(),
        ddl,
        confidence: 0.9,
        warnings,
    }
}

/// Infer schema from JSON samples (`POST /v1/schema/infer`).
pub async fn infer_schema(
    State(state): State<AppState>,
    _caller: Caller,
    Json(req): Json<InferSchemaRequest>,
) -> Result<Json<InferredSchema>, ApiError> {
    if req.samples.is_empty() {
        return Err(ApiError::bad_request("At least one sample is required"));
    }
    let options = req.options.unwrap_or_default();
    let table_name = req.table_name.unwrap_or_else(|| "inferred_table".to_string());
    Ok(Json(infer_single_table(&table_name, &req.samples, &options)))
}

/// Batch infer schemas for multiple tables (`POST /v1/schema/infer/batch`).
pub async fn batch_infer_schema(
    State(state): State<AppState>,
    _caller: Caller,
    Json(req): Json<BatchInferRequest>,
) -> Result<Json<BatchInferResponse>, ApiError> {
    if req.tables.is_empty() {
        return Err(ApiError::bad_request("At least one table is required"));
    }
    let options = req.options.unwrap_or_default();
    let mut schemas = Vec::with_capacity(req.tables.len());
    let mut ddls = Vec::with_capacity(req.tables.len());
    let table_names: HashSet<String> = req.tables.iter().map(|t| t.name.clone()).collect();

    for t in &req.tables {
        let inferred = infer_single_table(&t.name, &t.samples, &options);
        ddls.push(inferred.ddl.clone());
        schemas.push(inferred);
    }

    let mut relationships = Vec::new();
    if req.detect_relationships {
        for s in &schemas {
            for col in &s.columns {
                if let Some(stem) = col.name.strip_suffix("_id") {
                    let plural = format!("{stem}s");
                    let target = if table_names.contains(stem) {
                        Some(stem.to_string())
                    } else if table_names.contains(&plural) {
                        Some(plural)
                    } else {
                        None
                    };
                    if let Some(to_table) = target {
                        relationships.push(DetectedRelationship {
                            from_table: s.table_name.clone(),
                            from_column: col.name.clone(),
                            to_table,
                            to_column: "id".to_string(),
                            relationship_type: "many-to-one".to_string(),
                            confidence: 0.85,
                        });
                    }
                }
            }
        }
    }

    Ok(Json(BatchInferResponse {
        schemas,
        relationships,
        combined_ddl: ddls.join("\n\n"),
    }))
}

#[derive(Debug, Clone)]
struct ParsedCol {
    name: String,
    data_type: String,
    not_null: bool,
    primary_key: bool,
}

#[derive(Debug, Clone)]
struct ParsedTable {
    name: String,
    raw_ddl: String,
    columns: BTreeMap<String, ParsedCol>,
    col_order: Vec<String>,
}

fn parse_col_def(col: &ColumnDef) -> ParsedCol {
    let mut not_null = false;
    let mut primary_key = false;
    for opt in &col.options {
        match opt.option {
            ColumnOption::NotNull => not_null = true,
            ColumnOption::Unique { is_primary: true, .. } => {
                primary_key = true;
                not_null = true;
            }
            _ => {}
        }
    }
    ParsedCol {
        name: col.name.value.clone(),
        data_type: col.data_type.to_string().to_uppercase(),
        not_null,
        primary_key,
    }
}

fn parse_ddl_checked(ddl: &str) -> crate::Result<Vec<Statement>> {
    crate::sql::parser::check_sql_lexical_depth(ddl)?;
    let stmts = crate::sql::stmt_depth::parse_sql(&PgDialect, ddl).map_err(|e| {
        if matches!(e, sqlparser::parser::ParserError::RecursionLimitExceeded) {
            crate::Error::sql_state("54001", e.to_string())
        } else {
            crate::Error::sql_parse(format!("Failed to parse SQL: {e}"))
        }
    })?;
    crate::sql::parser::check_statements_expr_depth(&stmts)?;
    Ok(stmts)
}

fn extract_tables_from_ddl(ddl: &str) -> std::result::Result<BTreeMap<String, ParsedTable>, String> {
    let stmts = parse_ddl_checked(ddl).map_err(|e| e.to_string())?;
    let mut tables = BTreeMap::new();
    for stmt in stmts {
        if let Statement::CreateTable(ct) = stmt {
            let tname = ct.name.to_string();
            let raw_ddl = Statement::CreateTable(ct.clone()).to_string();
            let mut pk_set: HashSet<String> = HashSet::new();
            for cons in &ct.constraints {
                if let TableConstraint::PrimaryKey { columns, .. } = cons {
                    for ident in columns {
                        pk_set.insert(ident.value.to_lowercase());
                    }
                }
            }
            let mut cols = BTreeMap::new();
            let mut order = Vec::new();
            for c in &ct.columns {
                let mut pc = parse_col_def(c);
                let key = pc.name.to_lowercase();
                if pk_set.contains(&key) {
                    pc.primary_key = true;
                    pc.not_null = true;
                }
                order.push(key.clone());
                cols.insert(key, pc);
            }
            tables.insert(
                tname.to_lowercase(),
                ParsedTable {
                    name: tname,
                    raw_ddl,
                    columns: cols,
                    col_order: order,
                },
            );
        }
    }
    Ok(tables)
}

/// Validate SQL schema DDL using the SQL AST parser (`POST /v1/schema/validate`).
pub async fn validate_schema(
    State(state): State<AppState>,
    _caller: Caller,
    Json(req): Json<ValidateSchemaRequest>,
) -> Result<Json<SchemaValidationResponse>, ApiError> {
    let trimmed = req.ddl.trim();
    if trimmed.is_empty() {
        return Ok(Json(SchemaValidationResponse {
            valid: false,
            errors: vec![ValidationError {
                code: "42601".to_string(),
                message: "DDL input is empty".to_string(),
                location: None,
            }],
            warnings: Vec::new(),
            suggestions: Vec::new(),
        }));
    }

    let stmts = match parse_ddl_checked(trimmed) {
        Ok(s) => s,
        Err(err) => {
            return Ok(Json(SchemaValidationResponse {
                valid: false,
                errors: vec![ValidationError {
                    code: err.raised_sqlstate().unwrap_or("42601").to_string(),
                    message: err.to_string(),
                    location: None,
                }],
                warnings: Vec::new(),
                suggestions: Vec::new(),
            }));
        }
    };

    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let mut suggestions = Vec::new();

    for stmt in &stmts {
        if let Statement::CreateTable(ct) = stmt {
            let tname = ct.name.to_string();
            if ct.columns.is_empty() {
                errors.push(ValidationError {
                    code: "42601".to_string(),
                    message: format!("Table '{tname}' declares zero columns"),
                    location: Some(tname.clone()),
                });
            }
            let mut seen_cols = HashSet::new();
            let mut has_pk = ct
                .constraints
                .iter()
                .any(|c| matches!(c, TableConstraint::PrimaryKey { .. }));
            for col in &ct.columns {
                let cname_lower = col.name.value.to_lowercase();
                if !seen_cols.insert(cname_lower) {
                    errors.push(ValidationError {
                        code: "42701".to_string(),
                        message: format!(
                            "Column '{}' specified more than once in table '{tname}'",
                            col.name.value
                        ),
                        location: Some(format!("{tname}.{}", col.name.value)),
                    });
                }
                if col
                    .options
                    .iter()
                    .any(|o| matches!(o.option, ColumnOption::Unique { is_primary: true, .. }))
                {
                    has_pk = true;
                }
                if let AstDataType::Custom(obj, modifiers) = &col.data_type {
                    if obj.to_string().eq_ignore_ascii_case("vector") && modifiers.first().is_some_and(|m| m == "0") {
                        errors.push(ValidationError {
                            code: "22023".to_string(),
                            message: format!("Column '{tname}.{}' cannot have VECTOR(0) dimension", col.name.value),
                            location: Some(format!("{tname}.{}", col.name.value)),
                        });
                    }
                }
            }
            if !has_pk {
                warnings.push(ValidationWarning {
                    code: "01000".to_string(),
                    message: format!("Table '{tname}' has no PRIMARY KEY constraint"),
                    location: Some(tname.clone()),
                });
                suggestions.push(format!("Add a PRIMARY KEY to '{tname}' for indexed point lookups"));
            }
        }
    }

    Ok(Json(SchemaValidationResponse {
        valid: errors.is_empty(),
        errors,
        warnings,
        suggestions,
    }))
}

/// Compare two SQL schema DDLs and produce forward/backward migrations (`POST /v1/schema/compare`).
pub async fn compare_schemas(
    State(state): State<AppState>,
    _caller: Caller,
    Json(req): Json<CompareSchemaRequest>,
) -> Result<Json<SchemaComparisonResponse>, ApiError> {
    let src_tables =
        extract_tables_from_ddl(&req.source).map_err(|e| ApiError::bad_request(format!("Invalid source DDL: {e}")))?;
    let tgt_tables =
        extract_tables_from_ddl(&req.target).map_err(|e| ApiError::bad_request(format!("Invalid target DDL: {e}")))?;

    let mut diffs = Vec::new();
    let mut fwd_stmts = Vec::new();
    let mut bwd_stmts = Vec::new();

    // Tables dropped in target
    for (tkey, src_t) in &src_tables {
        if !tgt_tables.contains_key(tkey) {
            diffs.push(SchemaDifference {
                diff_type: "drop_table".to_string(),
                object: src_t.name.clone(),
                source_state: Some(src_t.raw_ddl.clone()),
                target_state: None,
                breaking: true,
            });
            fwd_stmts.push(format!("DROP TABLE {};", src_t.name));
            bwd_stmts.push(format!("{};", src_t.raw_ddl));
        }
    }

    // Tables added or altered in target
    for (tkey, tgt_t) in &tgt_tables {
        let Some(src_t) = src_tables.get(tkey) else {
            diffs.push(SchemaDifference {
                diff_type: "add_table".to_string(),
                object: tgt_t.name.clone(),
                source_state: None,
                target_state: Some(tgt_t.raw_ddl.clone()),
                breaking: false,
            });
            fwd_stmts.push(format!("{};", tgt_t.raw_ddl));
            bwd_stmts.push(format!("DROP TABLE {};", tgt_t.name));
            continue;
        };

        // Columns removed in target
        for ckey in &src_t.col_order {
            if let Some(src_c) = src_t.columns.get(ckey) {
                if !tgt_t.columns.contains_key(ckey) {
                    let col_def = format!(
                        "{} {}{}",
                        src_c.name,
                        src_c.data_type,
                        if src_c.not_null { " NOT NULL" } else { "" }
                    );
                    diffs.push(SchemaDifference {
                        diff_type: "drop_column".to_string(),
                        object: format!("{}.{}", tgt_t.name, src_c.name),
                        source_state: Some(col_def.clone()),
                        target_state: None,
                        breaking: true,
                    });
                    fwd_stmts.push(format!("ALTER TABLE {} DROP COLUMN {};", tgt_t.name, src_c.name));
                    bwd_stmts.push(format!("ALTER TABLE {} ADD COLUMN {col_def};", tgt_t.name));
                }
            }
        }

        // Columns added or modified in target
        for ckey in &tgt_t.col_order {
            let Some(tgt_c) = tgt_t.columns.get(ckey) else {
                continue;
            };
            let tgt_def = format!(
                "{} {}{}",
                tgt_c.name,
                tgt_c.data_type,
                if tgt_c.not_null { " NOT NULL" } else { "" }
            );
            let Some(src_c) = src_t.columns.get(ckey) else {
                diffs.push(SchemaDifference {
                    diff_type: "add_column".to_string(),
                    object: format!("{}.{}", tgt_t.name, tgt_c.name),
                    source_state: None,
                    target_state: Some(tgt_def.clone()),
                    breaking: tgt_c.not_null,
                });
                fwd_stmts.push(format!("ALTER TABLE {} ADD COLUMN {tgt_def};", tgt_t.name));
                bwd_stmts.push(format!("ALTER TABLE {} DROP COLUMN {};", tgt_t.name, tgt_c.name));
                continue;
            };

            if src_c.data_type != tgt_c.data_type {
                diffs.push(SchemaDifference {
                    diff_type: "alter_column_type".to_string(),
                    object: format!("{}.{}", tgt_t.name, tgt_c.name),
                    source_state: Some(src_c.data_type.clone()),
                    target_state: Some(tgt_c.data_type.clone()),
                    breaking: true,
                });
                fwd_stmts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {};",
                    tgt_t.name, tgt_c.name, tgt_c.data_type
                ));
                bwd_stmts.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} TYPE {};",
                    tgt_t.name, tgt_c.name, src_c.data_type
                ));
            }
            if src_c.not_null != tgt_c.not_null {
                diffs.push(SchemaDifference {
                    diff_type: "alter_column_nullability".to_string(),
                    object: format!("{}.{}", tgt_t.name, tgt_c.name),
                    source_state: Some(if src_c.not_null { "NOT NULL" } else { "NULL" }.to_string()),
                    target_state: Some(if tgt_c.not_null { "NOT NULL" } else { "NULL" }.to_string()),
                    breaking: tgt_c.not_null,
                });
                if tgt_c.not_null {
                    fwd_stmts.push(format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL;",
                        tgt_t.name, tgt_c.name
                    ));
                    bwd_stmts.push(format!(
                        "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL;",
                        tgt_t.name, tgt_c.name
                    ));
                } else {
                    fwd_stmts.push(format!(
                        "ALTER TABLE {} ALTER COLUMN {} DROP NOT NULL;",
                        tgt_t.name, tgt_c.name
                    ));
                    bwd_stmts.push(format!(
                        "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL;",
                        tgt_t.name, tgt_c.name
                    ));
                }
            }
        }
    }

    let is_compatible = diffs.iter().all(|d| !d.breaking);
    let forward_migration = req.generate_migration.then(|| fwd_stmts.join("\n"));
    let backward_migration = req.generate_migration.then(|| bwd_stmts.join("\n"));

    Ok(Json(SchemaComparisonResponse {
        changes: diffs.clone(),
        differences: diffs,
        forward_migration,
        backward_migration,
        is_compatible,
    }))
}
