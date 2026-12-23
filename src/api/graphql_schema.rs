//! Live `Catalog` reflection and GraphQL `__schema` / `__type` introspection builder.

#![forbid(unsafe_code)]

use serde_json::{json, Value as JsonValue};
use std::collections::HashMap;

use crate::storage::internal_relations::is_internal_relation;
use crate::storage::Catalog;
use crate::types::{Column, DataType};

#[derive(Debug, Clone)]
pub struct TableMeta {
    pub name: String,
    pub columns: Vec<Column>,
    pub pk_columns: Vec<String>,
    pub outgoing_fks: Vec<OutgoingFk>,
    pub incoming_fks: Vec<IncomingFk>,
}

#[derive(Debug, Clone)]
pub struct OutgoingFk {
    pub field_name: String,
    pub local_col: String,
    pub target_table: String,
    pub target_col: String,
}

#[derive(Debug, Clone)]
pub struct IncomingFk {
    pub field_name: String,
    pub local_col: String,
    pub child_table: String,
    pub child_col: String,
}

#[derive(Debug, Clone)]
pub struct ReflectedSchema {
    pub tables: HashMap<String, TableMeta>,
    pub ordered_names: Vec<String>,
}

fn is_hidden_table(name: &str) -> bool {
    if is_internal_relation(name).is_some() {
        return true;
    }
    let lower = name.to_ascii_lowercase();
    lower.starts_with("_hdb_")
        || lower.starts_with("_auth_")
        || lower.starts_with("hdb_app.")
        || lower.starts_with("pg_")
        || lower.starts_with("information_schema.")
}

fn fk_object_field_name(local_col: &str, target_table: &str) -> String {
    if let Some(stem) = local_col.strip_suffix("_id") {
        if !stem.is_empty() {
            return stem.to_string();
        }
    }
    target_table.to_string()
}

/// Reflect user tables, PKs, and bidirectional FK relations from the active branch's `Catalog`.
pub fn reflect_catalog(catalog: &Catalog<'_>) -> ReflectedSchema {
    let mut names: Vec<String> = catalog
        .list_tables()
        .unwrap_or_default()
        .into_iter()
        .filter(|n| !is_hidden_table(n))
        .collect();
    names.sort();

    let mut tables: HashMap<String, TableMeta> = HashMap::with_capacity(names.len());
    for name in &names {
        let Ok(schema) = catalog.get_table_schema(name) else {
            continue;
        };
        let pk_columns = catalog.primary_key_columns(name).unwrap_or_default();
        tables.insert(
            name.clone(),
            TableMeta {
                name: name.clone(),
                columns: schema.columns,
                pk_columns,
                outgoing_fks: Vec::new(),
                incoming_fks: Vec::new(),
            },
        );
    }

    // Populate single-column bidirectional FK relations (outgoing object + incoming array)
    let mut incoming_edges: Vec<(String, IncomingFk)> = Vec::new();
    for name in &names {
        let Ok(constraints) = catalog.load_table_constraints(name) else {
            continue;
        };
        for fk in constraints.foreign_keys {
            if fk.columns.len() != 1 || fk.references_columns.len() != 1 {
                continue;
            }
            if !tables.contains_key(&fk.references_table) {
                continue;
            }
            let Some(local_col) = fk.columns.first().cloned() else {
                continue;
            };
            let Some(target_col) = fk.references_columns.first().cloned() else {
                continue;
            };
            let obj_name = fk_object_field_name(&local_col, &fk.references_table);
            if let Some(tm) = tables.get_mut(name) {
                if !tm.outgoing_fks.iter().any(|e| e.field_name == obj_name) {
                    tm.outgoing_fks.push(OutgoingFk {
                        field_name: obj_name,
                        local_col: local_col.clone(),
                        target_table: fk.references_table.clone(),
                        target_col: target_col.clone(),
                    });
                }
            }
            incoming_edges.push((
                fk.references_table.clone(),
                IncomingFk {
                    field_name: name.clone(),
                    local_col: target_col,
                    child_table: name.clone(),
                    child_col: local_col,
                },
            ));
        }
    }
    for (parent_table, edge) in incoming_edges {
        if let Some(tm) = tables.get_mut(&parent_table) {
            if !tm.incoming_fks.iter().any(|e| e.field_name == edge.field_name && e.child_col == edge.child_col) {
                tm.incoming_fks.push(edge);
            }
        }
    }

    let ordered_names: Vec<String> = names.into_iter().filter(|n| tables.contains_key(n)).collect();
    ReflectedSchema { tables, ordered_names }
}

pub fn gql_scalar_name(dt: &DataType) -> &'static str {
    match dt {
        DataType::Boolean => "Boolean",
        DataType::Int2 | DataType::Int4 | DataType::Int8 => "Int",
        DataType::Float4 | DataType::Float8 | DataType::Numeric => "Float",
        DataType::Vector(_) => "JSON",
        DataType::Json | DataType::Jsonb => "JSON",
        DataType::Array(_) => "JSON",
        _ => "String",
    }
}

fn named_type_ref(name: &str) -> JsonValue {
    json!({ "kind": "SCALAR", "name": name, "ofType": null })
}

fn obj_type_ref(name: &str) -> JsonValue {
    json!({ "kind": "OBJECT", "name": name, "ofType": null })
}

fn list_type_ref(inner: JsonValue) -> JsonValue {
    json!({ "kind": "LIST", "name": null, "ofType": inner })
}

fn non_null_ref(inner: JsonValue) -> JsonValue {
    json!({ "kind": "NON_NULL", "name": null, "ofType": inner })
}

fn scalar_type_def(name: &str, desc: &str) -> JsonValue {
    json!({
        "kind": "SCALAR",
        "name": name,
        "description": desc,
        "fields": null,
        "inputFields": null,
        "interfaces": null,
        "enumValues": null,
        "possibleTypes": null
    })
}

fn make_field_def(name: &str, ty: JsonValue, args: Vec<JsonValue>) -> JsonValue {
    json!({
        "name": name,
        "description": null,
        "args": args,
        "type": ty,
        "isDeprecated": false,
        "deprecationReason": null
    })
}

fn make_arg_def(name: &str, ty: JsonValue) -> JsonValue {
    json!({
        "name": name,
        "description": null,
        "type": ty,
        "defaultValue": null
    })
}

/// Build full GraphQL `__schema` introspection JSON matching reflected catalog tables.
pub fn build_introspection_schema(schema: &ReflectedSchema) -> JsonValue {
    let mut query_fields = Vec::new();
    let mut mutation_fields = Vec::new();
    let mut types = vec![
        scalar_type_def("String", "UTF-8 string"),
        scalar_type_def("Int", "Signed integer"),
        scalar_type_def("Float", "Floating point number"),
        scalar_type_def("Boolean", "Boolean true/false"),
        scalar_type_def("ID", "Unique identifier"),
        scalar_type_def("JSON", "Arbitrary JSON value"),
    ];

    for tname in &schema.ordered_names {
        let Some(tm) = schema.tables.get(tname) else {
            continue;
        };
        query_fields.push(make_field_def(
            tname,
            non_null_ref(list_type_ref(non_null_ref(obj_type_ref(tname)))),
            vec![
                make_arg_def("where", json!({ "kind": "INPUT_OBJECT", "name": format!("{tname}_bool_exp"), "ofType": null })),
                make_arg_def("order_by", list_type_ref(json!({ "kind": "INPUT_OBJECT", "name": format!("{tname}_order_by"), "ofType": null }))),
                make_arg_def("limit", named_type_ref("Int")),
                make_arg_def("offset", named_type_ref("Int")),
                make_arg_def("after", named_type_ref("String")),
                make_arg_def("near", named_type_ref("JSON")),
                make_arg_def("search", named_type_ref("JSON")),
            ],
        ));
        let pk_args: Vec<JsonValue> = tm
            .pk_columns
            .iter()
            .filter_map(|pk| {
                let col = tm.columns.iter().find(|c| &c.name == pk)?;
                Some(make_arg_def(pk, non_null_ref(named_type_ref(gql_scalar_name(&col.data_type)))))
            })
            .collect();
        if !pk_args.is_empty() {
            query_fields.push(make_field_def(&format!("{tname}_by_pk"), obj_type_ref(tname), pk_args.clone()));
            mutation_fields.push(make_field_def(&format!("delete_{tname}_by_pk"), obj_type_ref(tname), pk_args));
        }
        query_fields.push(make_field_def(
            &format!("{tname}_aggregate"),
            non_null_ref(obj_type_ref(&format!("{tname}_aggregate"))),
            vec![make_arg_def("where", named_type_ref("JSON"))],
        ));

        let mut_res_ty = format!("{tname}_mutation_response");
        mutation_fields.push(make_field_def(
            &format!("insert_{tname}"),
            obj_type_ref(&mut_res_ty),
            vec![make_arg_def("objects", non_null_ref(list_type_ref(non_null_ref(named_type_ref("JSON")))))],
        ));
        mutation_fields.push(make_field_def(
            &format!("insert_{tname}_one"),
            obj_type_ref(tname),
            vec![make_arg_def("object", non_null_ref(named_type_ref("JSON")))],
        ));
        mutation_fields.push(make_field_def(
            &format!("update_{tname}"),
            obj_type_ref(&mut_res_ty),
            vec![
                make_arg_def("where", named_type_ref("JSON")),
                make_arg_def("_set", named_type_ref("JSON")),
            ],
        ));
        mutation_fields.push(make_field_def(
            &format!("update_{tname}_by_pk"),
            obj_type_ref(tname),
            vec![
                make_arg_def("pk_columns", non_null_ref(named_type_ref("JSON"))),
                make_arg_def("_set", non_null_ref(named_type_ref("JSON"))),
            ],
        ));
        mutation_fields.push(make_field_def(
            &format!("delete_{tname}"),
            obj_type_ref(&mut_res_ty),
            vec![make_arg_def("where", named_type_ref("JSON"))],
        ));

        // Row object type fields
        let mut row_fields: Vec<JsonValue> = tm
            .columns
            .iter()
            .map(|c| {
                let base = named_type_ref(gql_scalar_name(&c.data_type));
                let ty = if c.nullable { base } else { non_null_ref(base) };
                make_field_def(&c.name, ty, vec![])
            })
            .collect();
        for fk in &tm.outgoing_fks {
            row_fields.push(make_field_def(&fk.field_name, obj_type_ref(&fk.target_table), vec![]));
        }
        for fk in &tm.incoming_fks {
            row_fields.push(make_field_def(
                &fk.field_name,
                non_null_ref(list_type_ref(non_null_ref(obj_type_ref(&fk.child_table)))),
                vec![
                    make_arg_def("where", named_type_ref("JSON")),
                    make_arg_def("order_by", named_type_ref("JSON")),
                    make_arg_def("limit", named_type_ref("Int")),
                    make_arg_def("offset", named_type_ref("Int")),
                ],
            ));
        }

        types.push(json!({
            "kind": "OBJECT",
            "name": tname,
            "description": null,
            "fields": row_fields,
            "inputFields": null,
            "interfaces": [],
            "enumValues": null,
            "possibleTypes": null
        }));
        types.push(json!({
            "kind": "OBJECT",
            "name": mut_res_ty,
            "description": null,
            "fields": [
                make_field_def("affected_rows", non_null_ref(named_type_ref("Int")), vec![]),
                make_field_def("returning", non_null_ref(list_type_ref(non_null_ref(obj_type_ref(tname)))), vec![])
            ],
            "inputFields": null,
            "interfaces": [],
            "enumValues": null,
            "possibleTypes": null
        }));
        types.push(json!({
            "kind": "OBJECT",
            "name": format!("{tname}_aggregate"),
            "description": null,
            "fields": [make_field_def("aggregate", obj_type_ref(&format!("{tname}_aggregate_fields")), vec![])],
            "inputFields": null,
            "interfaces": [],
            "enumValues": null,
            "possibleTypes": null
        }));
        types.push(json!({
            "kind": "OBJECT",
            "name": format!("{tname}_aggregate_fields"),
            "description": null,
            "fields": [make_field_def("count", non_null_ref(named_type_ref("Int")), vec![])],
            "inputFields": null,
            "interfaces": [],
            "enumValues": null,
            "possibleTypes": null
        }));
    }

    types.push(json!({
        "kind": "OBJECT",
        "name": "Query",
        "description": "Root query type",
        "fields": query_fields,
        "inputFields": null,
        "interfaces": [],
        "enumValues": null,
        "possibleTypes": null
    }));
    types.push(json!({
        "kind": "OBJECT",
        "name": "Mutation",
        "description": "Root mutation type",
        "fields": mutation_fields,
        "inputFields": null,
        "interfaces": [],
        "enumValues": null,
        "possibleTypes": null
    }));

    json!({
        "queryType": { "name": "Query" },
        "mutationType": { "name": "Mutation" },
        "subscriptionType": null,
        "types": types,
        "directives": [
            { "name": "include", "description": null, "locations": ["FIELD", "FRAGMENT_SPREAD", "INLINE_FRAGMENT"], "args": [make_arg_def("if", non_null_ref(named_type_ref("Boolean")))] },
            { "name": "skip", "description": null, "locations": ["FIELD", "FRAGMENT_SPREAD", "INLINE_FRAGMENT"], "args": [make_arg_def("if", non_null_ref(named_type_ref("Boolean")))] }
        ]
    })
}
