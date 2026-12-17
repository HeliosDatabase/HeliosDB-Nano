#![forbid(unsafe_code)]
//! Execution engine for PostgreSQL 18 DDL and utility statements parsed by
//! `pg_frontend::ddl` (`LogicalPlan::PgUtilityDdl`).

use crate::sql::executor::ddl::empty_ddl_result;
use crate::sql::executor::{Executor, PhysicalOperator};
use crate::sql::pg_frontend::stmt::{
    PgAlterDomainOp, PgAlterTableOp, PgAlterTypeOp, PgTypeCreateSpec, PgUtilityDdlPlan,
};
use crate::sql::{Evaluator, Parser, Planner};
use crate::storage::pg_objects::{
    CollationDef, CompositeFieldDef, DomainCheckDef, DomainDef, EnumAddValuePosition,
    PublicationDef, RuleDef, StatisticsDef, UserTypeDef, UserTypeKind,
};
use crate::storage::StorageEngine;
use crate::{DataType, Error, Result, Schema, Tuple, Value};

/// Execute a `PgUtilityDdlPlan` through `Executor`, returning an empty DDL result set.
pub fn execute(executor: &Executor<'_>, plan: &PgUtilityDdlPlan) -> Result<Box<dyn PhysicalOperator>> {
    let storage = executor
        .storage_ref()
        .ok_or_else(|| Error::query_execution("PG utility DDL requires storage context"))?;
    execute_with_storage(storage, plan)?;
    Ok(empty_ddl_result(executor))
}

/// Execute a `PgUtilityDdlPlan` directly against `StorageEngine`.
pub fn execute_with_storage(storage: &StorageEngine, plan: &PgUtilityDdlPlan) -> Result<()> {
    let catalog = storage.catalog();
    match plan {
        PgUtilityDdlPlan::CreateType { name, spec } => {
            if let PgTypeCreateSpec::Enum { labels } = spec {
                catalog.register_enum_type(name, labels)?;
                return Ok(());
            }
            let kind = match spec {
                PgTypeCreateSpec::Shell => UserTypeKind::Shell,
                PgTypeCreateSpec::Base { options } => UserTypeKind::Base {
                    options: options.clone(),
                },
                PgTypeCreateSpec::Composite { fields } => {
                    let mut out = Vec::with_capacity(fields.len());
                    for f in fields {
                        let dt = resolve_sql_type_str(&catalog, &f.type_sql)?;
                        out.push(CompositeFieldDef {
                            name: f.name.clone(),
                            type_sql: f.type_sql.clone(),
                            data_type: dt,
                            collation: f.collation.clone(),
                        });
                    }
                    UserTypeKind::Composite { fields: out }
                }
                PgTypeCreateSpec::Range { subtype, options } => UserTypeKind::Range {
                    subtype: subtype.clone(),
                    options: options.clone(),
                },
                PgTypeCreateSpec::Enum { .. } => unreachable!(),
            };
            catalog.register_user_type(&UserTypeDef {
                name: name.clone(),
                kind,
            })?;
            Ok(())
        }
        PgUtilityDdlPlan::AlterType { name, op } => match op {
            PgAlterTypeOp::AddValue {
                value,
                if_not_exists,
                before,
                after,
            } => {
                let pos = match (before, after) {
                    (Some(b), _) => EnumAddValuePosition::Before(b.clone()),
                    (_, Some(a)) => EnumAddValuePosition::After(a.clone()),
                    _ => EnumAddValuePosition::Append,
                };
                catalog.alter_enum_type_add_value(name, value, *if_not_exists, &pos)
            }
            PgAlterTypeOp::RenameValue {
                old_value,
                new_value,
            } => {
                let touched = catalog.alter_enum_type_rename_value(name, old_value, new_value)?;
                for (table, col_name) in touched {
                    if let Ok(schema) = catalog.get_table_schema(&table) {
                        if let Some(col_idx) = schema.get_column_index(&col_name) {
                            let rows = storage.scan_table_with_schema(&table, &schema)?;
                            let mut updates = Vec::new();
                            for mut row in rows {
                                if let Some(row_id) = row.row_id {
                                    if let Some(cell) = row.values.get_mut(col_idx) {
                                        if matches!(cell, Value::String(s) if s == old_value) {
                                            *cell = Value::String(new_value.clone());
                                            updates.push((row_id, row));
                                        }
                                    }
                                }
                            }
                            if !updates.is_empty() {
                                storage.update_tuples_branch_aware(&table, updates)?;
                            }
                        }
                    }
                }
                Ok(())
            }
            PgAlterTypeOp::RenameTo { new_name } => {
                if let Some(labels) = catalog.get_enum_labels(name)? {
                    catalog.register_enum_type(new_name, &labels)?;
                    catalog.drop_enum_type(name)?;
                    return Ok(());
                }
                if let Some(mut ut) = catalog.get_user_type(name)? {
                    ut.name = new_name.clone();
                    catalog.register_user_type(&ut)?;
                    catalog.drop_pg_type(name, true)?;
                    return Ok(());
                }
                Err(Error::sql_state("42704", format!("type \"{name}\" does not exist")))
            }
            PgAlterTypeOp::OwnerTo { .. } | PgAlterTypeOp::SetSchema { .. } => {
                if !catalog.pg_type_exists_any(name)? {
                    return Err(Error::sql_state("42704", format!("type \"{name}\" does not exist")));
                }
                Ok(())
            }
        },
        PgUtilityDdlPlan::DropTypes { names, if_exists, .. } => {
            for name in names {
                catalog.drop_pg_type(name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::CreateDomain {
            name,
            base_type_sql,
            collation,
            default_sql,
            not_null,
            checks,
        } => {
            if catalog.get_domain(name)?.is_some() {
                return Err(Error::sql_state(
                    "42710",
                    format!("type \"{name}\" already exists"),
                ));
            }
            let base_type = resolve_sql_type_str(&catalog, base_type_sql)?;
            if let Some(def_sql) = default_sql {
                validate_domain_expr(&catalog, def_sql, &base_type)?;
            }
            let mut domain_checks = Vec::with_capacity(checks.len());
            for (cname, expr_sql) in checks {
                validate_domain_expr(&catalog, expr_sql, &base_type)?;
                domain_checks.push(DomainCheckDef {
                    name: cname.clone(),
                    expr_sql: expr_sql.clone(),
                });
            }
            catalog.register_domain(&DomainDef {
                name: name.clone(),
                base_type_sql: base_type_sql.clone(),
                base_type,
                collation: collation.clone(),
                default_sql: default_sql.clone(),
                not_null: *not_null,
                checks: domain_checks,
                owner: None,
            })
        }
        PgUtilityDdlPlan::AlterDomain { name, op } => {
            let mut domain = catalog
                .get_domain(name)?
                .ok_or_else(|| Error::sql_state("42704", format!("type \"{name}\" does not exist")))?;
            match op {
                PgAlterDomainOp::SetDefault(expr) => {
                    validate_domain_expr(&catalog, expr, &domain.base_type)?;
                    domain.default_sql = Some(expr.clone());
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::DropDefault => {
                    domain.default_sql = None;
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::SetNotNull => {
                    domain.not_null = true;
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::DropNotNull => {
                    domain.not_null = false;
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::AddCheck {
                    name: cname,
                    expr_sql,
                    ..
                } => {
                    validate_domain_expr(&catalog, expr_sql, &domain.base_type)?;
                    domain.checks.push(DomainCheckDef {
                        name: cname.clone(),
                        expr_sql: expr_sql.clone(),
                    });
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::DropConstraint {
                    name: cname,
                    if_exists,
                    ..
                } => {
                    let before = domain.checks.len();
                    domain.checks.retain(|c| c.name.as_deref() != Some(cname.as_str()));
                    if domain.checks.len() == before && !*if_exists {
                        return Err(Error::sql_state(
                            "42704",
                            format!("constraint \"{cname}\" of domain \"{name}\" does not exist"),
                        ));
                    }
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::ValidateConstraint(cname) => {
                    if !domain.checks.iter().any(|c| c.name.as_deref() == Some(cname.as_str())) {
                        return Err(Error::sql_state(
                            "42704",
                            format!("constraint \"{cname}\" of domain \"{name}\" does not exist"),
                        ));
                    }
                    Ok(())
                }
                PgAlterDomainOp::OwnerTo(new_owner) => {
                    domain.owner = Some(new_owner.clone());
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::RenameTo(new_name) => {
                    let mut renamed = domain;
                    renamed.name = new_name.clone();
                    catalog.register_domain(&renamed)?;
                    catalog.drop_domain(name, true)
                }
                PgAlterDomainOp::RenameConstraint { old_name, new_name } => {
                    let mut found = false;
                    for check in &mut domain.checks {
                        if check.name.as_deref() == Some(old_name.as_str()) {
                            check.name = Some(new_name.clone());
                            found = true;
                        }
                    }
                    if !found {
                        return Err(Error::sql_state(
                            "42704",
                            format!("constraint \"{old_name}\" of domain \"{name}\" does not exist"),
                        ));
                    }
                    catalog.register_domain(&domain)
                }
                PgAlterDomainOp::SetSchema(_) => Ok(()),
            }
        }
        PgUtilityDdlPlan::DropDomains { names, if_exists, .. } => {
            for name in names {
                catalog.drop_domain(name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::CreateRule {
            or_replace,
            name,
            event,
            table_name,
            where_sql,
            instead,
            actions_sql,
        } => {
            if !catalog.table_exists(table_name)? && !storage.view_catalog().view_exists(table_name)? {
                return Err(Error::sql_state(
                    "42P01",
                    format!("relation \"{table_name}\" does not exist"),
                ));
            }
            let res = catalog.register_rule(
                &RuleDef {
                    name: name.clone(),
                    table_name: table_name.clone(),
                    event: event.clone(),
                    instead: *instead,
                    where_sql: where_sql.clone(),
                    actions_sql: actions_sql.clone(),
                    enabled: 'O',
                },
                *or_replace,
            );
            if res.is_ok() {
                storage.refresh_inherits_and_rules_flags();
            }
            res
        }
        PgUtilityDdlPlan::DropRule {
            name,
            table_name,
            if_exists,
            ..
        } => {
            let res = catalog.drop_rule(table_name, name, *if_exists);
            if res.is_ok() {
                storage.refresh_inherits_and_rules_flags();
            }
            res
        }
        PgUtilityDdlPlan::CreateStatistics {
            name,
            if_not_exists,
            kinds,
            columns_sql,
            table_name,
        } => {
            if !catalog.table_exists(table_name)? {
                return Err(Error::sql_state(
                    "42P01",
                    format!("relation \"{table_name}\" does not exist"),
                ));
            }
            let stat_name = name
                .clone()
                .unwrap_or_else(|| format!("{}_{}_stat", table_name, columns_sql.join("_")));
            catalog.register_statistics(
                &StatisticsDef {
                    name: stat_name,
                    table_name: table_name.clone(),
                    kinds: if kinds.is_empty() {
                        vec!["ndistinct".to_string(), "dependencies".to_string()]
                    } else {
                        kinds.clone()
                    },
                    columns_sql: columns_sql.clone(),
                    target: None,
                },
                *if_not_exists,
            )
        }
        PgUtilityDdlPlan::AlterStatistics {
            name,
            target,
            new_name,
            ..
        } => {
            let mut stat = catalog
                .get_statistics(name)?
                .ok_or_else(|| Error::sql_state("42704", format!("statistics object \"{name}\" does not exist")))?;
            if let Some(t) = target {
                stat.target = Some(*t);
            }
            if let Some(renamed) = new_name {
                stat.name = renamed.clone();
                catalog.save_statistics(&stat)?;
                return catalog.drop_statistics(name, true);
            }
            catalog.save_statistics(&stat)
        }
        PgUtilityDdlPlan::DropStatistics { names, if_exists, .. } => {
            for name in names {
                catalog.drop_statistics(name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::CreatePublication {
            name,
            all_tables,
            tables,
            publish_ops,
        } => catalog.register_publication(&PublicationDef {
            name: name.clone(),
            all_tables: *all_tables,
            tables: tables.clone(),
            publish_ops: publish_ops.clone(),
            owner: None,
        }),
        PgUtilityDdlPlan::AlterPublication {
            name,
            add_tables,
            drop_tables,
            set_tables,
            all_tables,
            publish_ops,
            new_name,
            owner,
        } => {
            let mut pub_def = catalog
                .get_publication(name)?
                .ok_or_else(|| Error::sql_state("42704", format!("publication \"{name}\" does not exist")))?;
            for t in add_tables {
                if !pub_def.tables.contains(t) {
                    pub_def.tables.push(t.clone());
                }
            }
            for t in drop_tables {
                pub_def.tables.retain(|existing| existing != t);
            }
            if let Some(st) = set_tables {
                pub_def.tables = st.clone();
                pub_def.all_tables = false;
            }
            if let Some(all) = all_tables {
                pub_def.all_tables = *all;
            }
            if let Some(ops) = publish_ops {
                pub_def.publish_ops = ops.clone();
            }
            if let Some(own) = owner {
                pub_def.owner = Some(own.clone());
            }
            if let Some(renamed) = new_name {
                pub_def.name = renamed.clone();
                catalog.save_publication(&pub_def)?;
                return catalog.drop_publication(name, true);
            }
            catalog.save_publication(&pub_def)
        }
        PgUtilityDdlPlan::DropPublication { names, if_exists, .. } => {
            for name in names {
                catalog.drop_publication(name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::CreateCollation {
            name,
            if_not_exists,
            provider,
            locale,
            lc_collate,
            lc_ctype,
            deterministic,
            from_collation,
        } => {
            let (mut prov, mut loc, mut lc_col, mut lc_ct, mut det) = (
                provider.clone(),
                locale.clone(),
                lc_collate.clone(),
                lc_ctype.clone(),
                *deterministic,
            );
            if let Some(src) = from_collation {
                if let Some(existing) = catalog.get_collation(src)? {
                    prov = prov.or(existing.provider);
                    loc = loc.or(existing.locale);
                    lc_col = lc_col.or(existing.lc_collate);
                    lc_ct = lc_ct.or(existing.lc_ctype);
                    det = existing.deterministic;
                }
            }
            catalog.register_collation(
                &CollationDef {
                    name: name.clone(),
                    provider: prov,
                    locale: loc,
                    lc_collate: lc_col,
                    lc_ctype: lc_ct,
                    deterministic: det,
                },
                *if_not_exists,
            )
        }
        PgUtilityDdlPlan::DropCollation { names, if_exists, .. } => {
            for name in names {
                catalog.drop_collation(name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::CreateExtension {
            name,
            if_not_exists,
            schema,
            version,
            ..
        } => install_pg_extension(
            Some(storage),
            name,
            *if_not_exists,
            schema.as_deref(),
            version.as_deref(),
        ),
        PgUtilityDdlPlan::DropExtensions { names, if_exists, .. } => {
            for name in names {
                drop_pg_extension(Some(storage), name, *if_exists)?;
            }
            Ok(())
        }
        PgUtilityDdlPlan::LockTable { tables, .. } => {
            for t in tables {
                if !catalog.table_exists(t)? {
                    return Err(Error::sql_state("42P01", format!("relation \"{t}\" does not exist")));
                }
            }
            Ok(())
        }
        PgUtilityDdlPlan::Cluster {
            table_name, index_name, ..
        } => {
            if let Some(tbl) = table_name {
                if !catalog.table_exists(tbl)? {
                    return Err(Error::sql_state(
                        "42P01",
                        format!("relation \"{tbl}\" does not exist"),
                    ));
                }
                let mut opts = catalog.get_table_options(tbl)?;
                if let Some(idx) = index_name {
                    if !catalog.index_definition_exists(idx)?
                        && !storage
                            .art_indexes()
                            .list_table_indexes(tbl)
                            .iter()
                            .any(|(n, _, _)| n.eq_ignore_ascii_case(idx))
                    {
                        return Err(Error::sql_state(
                            "42704",
                            format!("index \"{idx}\" for table \"{tbl}\" does not exist"),
                        ));
                    }
                    opts.clustered_index = Some(idx.clone());
                    catalog.save_table_options(tbl, &opts)?;
                }
            }
            Ok(())
        }
        PgUtilityDdlPlan::AlterTablePg {
            table_name,
            if_exists,
            ops,
            ..
        } => {
            // Check explicit 0A000 unsupported forms first.
            for op in ops {
                if let PgAlterTableOp::UnsupportedForm(label) = op {
                    return Err(crate::sql::alter_column_plan::unsupported_form(label));
                }
            }
            if !catalog.table_exists(table_name)? {
                if *if_exists {
                    return Ok(());
                }
                return Err(Error::sql_state(
                    "42P01",
                    format!("relation \"{table_name}\" does not exist"),
                ));
            }
            let schema = catalog.get_table_schema(table_name)?;
            let mut opts = catalog.get_table_options(table_name)?;
            let mut opts_dirty = false;

            for op in ops {
                match op {
                    PgAlterTableOp::Inherit(parent) => {
                        let parent_schema = catalog.get_table_schema(parent).map_err(|_| {
                            Error::sql_state("42P01", format!("relation \"{parent}\" does not exist"))
                        })?;
                        for pcol in &parent_schema.columns {
                            let child_col = schema.get_column(&pcol.name).ok_or_else(|| {
                                Error::sql_state(
                                    "42703",
                                    format!(
                                        "child table is missing inherited column \"{}\"",
                                        pcol.name
                                    ),
                                )
                            })?;
                            if child_col.data_type != pcol.data_type {
                                return Err(Error::sql_state(
                                    "42804",
                                    format!(
                                        "child table column \"{}\" has conflicting type {:?}",
                                        pcol.name, child_col.data_type
                                    ),
                                ));
                            }
                        }
                        let mut parents = catalog.get_inherits_parents(table_name)?;
                        if !parents.iter().any(|p| p.eq_ignore_ascii_case(parent)) {
                            parents.push(parent.clone());
                            catalog.set_inherits_parents(table_name, &parents)?;
                            storage.refresh_inherits_and_rules_flags();
                        }
                    }
                    PgAlterTableOp::NoInherit(parent) => {
                        let mut parents = catalog.get_inherits_parents(table_name)?;
                        let before = parents.len();
                        parents.retain(|p| !p.eq_ignore_ascii_case(parent));
                        if parents.len() == before {
                            return Err(Error::sql_state(
                                "42P01",
                                format!("relation \"{table_name}\" does not inherit from \"{parent}\""),
                            ));
                        }
                        catalog.set_inherits_parents(table_name, &parents)?;
                        storage.refresh_inherits_and_rules_flags();
                    }
                    PgAlterTableOp::ClusterOn(idx) => {
                        verify_table_index_exists(storage, &catalog, table_name, idx)?;
                        opts.clustered_index = Some(idx.clone());
                        opts_dirty = true;
                    }
                    PgAlterTableOp::SetWithoutCluster => {
                        opts.clustered_index = None;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::SetWithoutOids => {}
                    PgAlterTableOp::SetLogged => {
                        opts.persistence = 'p';
                        opts_dirty = true;
                    }
                    PgAlterTableOp::SetUnlogged => {
                        opts.persistence = 'u';
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ReplicaIdentityDefault => {
                        opts.replica_identity = 'd';
                        opts.replica_identity_index = None;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ReplicaIdentityFull => {
                        opts.replica_identity = 'f';
                        opts.replica_identity_index = None;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ReplicaIdentityNothing => {
                        opts.replica_identity = 'n';
                        opts.replica_identity_index = None;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ReplicaIdentityUsingIndex(idx) => {
                        verify_table_index_exists(storage, &catalog, table_name, idx)?;
                        opts.replica_identity = 'i';
                        opts.replica_identity_index = Some(idx.clone());
                        opts_dirty = true;
                    }
                    PgAlterTableOp::SetRelOptions(kvs) => {
                        for (k, v) in kvs {
                            opts.reloptions.insert(k.to_ascii_lowercase(), v.clone());
                        }
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ResetRelOptions(names) => {
                        for k in names {
                            opts.reloptions.remove(&k.to_ascii_lowercase());
                        }
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ValidateConstraint(cname) => {
                        let constraints = catalog.load_table_constraints(table_name)?;
                        let Some(found) = constraints.find_by_name(cname) else {
                            return Err(Error::sql_state(
                                "42704",
                                format!("constraint \"{cname}\" of relation \"{table_name}\" does not exist"),
                            ));
                        };
                        if let crate::sql::ConstraintRef::Check(check) = found {
                            validate_existing_rows_check(storage, table_name, &schema, check)?;
                        }
                    }
                    PgAlterTableOp::EnableRule { mode, rule_name } => {
                        let Some(mut rule) = catalog.get_rule(table_name, rule_name)? else {
                            return Err(Error::sql_state(
                                "42704",
                                format!("rule \"{rule_name}\" for relation \"{table_name}\" does not exist"),
                            ));
                        };
                        rule.enabled = *mode;
                        catalog.register_rule(&rule, true)?;
                        storage.refresh_inherits_and_rules_flags();
                    }
                    PgAlterTableOp::DisableRule(rule_name) => {
                        let Some(mut rule) = catalog.get_rule(table_name, rule_name)? else {
                            return Err(Error::sql_state(
                                "42704",
                                format!("rule \"{rule_name}\" for relation \"{table_name}\" does not exist"),
                            ));
                        };
                        rule.enabled = 'D';
                        catalog.register_rule(&rule, true)?;
                        storage.refresh_inherits_and_rules_flags();
                    }
                    PgAlterTableOp::EnableTrigger { mode, target } => {
                        update_trigger_mode(&catalog, table_name, target, *mode, &mut opts)?;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::DisableTrigger(target) => {
                        update_trigger_mode(&catalog, table_name, target, 'D', &mut opts)?;
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ColumnSetCompression { column, method } => {
                        if schema.get_column(column).is_none() {
                            return Err(Error::sql_state(
                                "42703",
                                format!("column \"{column}\" of relation \"{table_name}\" does not exist"),
                            ));
                        }
                        let lower = method.to_ascii_lowercase();
                        match lower.as_str() {
                            "default" => {
                                opts.column_compression.remove(column);
                            }
                            "pglz" | "lz4" | "zstd" => {
                                opts.column_compression.insert(column.clone(), lower);
                            }
                            other => {
                                return Err(Error::sql_state(
                                    "22023",
                                    format!("invalid compression method \"{other}\""),
                                ));
                            }
                        }
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ColumnSetOptions { column, options } => {
                        if schema.get_column(column).is_none() {
                            return Err(Error::sql_state(
                                "42703",
                                format!("column \"{column}\" of relation \"{table_name}\" does not exist"),
                            ));
                        }
                        let entry = opts.column_attoptions.entry(column.clone()).or_default();
                        for (k, v) in options {
                            entry.insert(k.to_ascii_lowercase(), v.clone());
                        }
                        opts_dirty = true;
                    }
                    PgAlterTableOp::ColumnResetOptions { column, names } => {
                        if schema.get_column(column).is_none() {
                            return Err(Error::sql_state(
                                "42703",
                                format!("column \"{column}\" of relation \"{table_name}\" does not exist"),
                            ));
                        }
                        if let Some(entry) = opts.column_attoptions.get_mut(column) {
                            for n in names {
                                entry.remove(&n.to_ascii_lowercase());
                            }
                        }
                        opts_dirty = true;
                    }
                    PgAlterTableOp::UnsupportedForm(_) => {}
                }
            }
            if opts_dirty {
                catalog.save_table_options(table_name, &opts)?;
            }
            Ok(())
        }
    }
}

fn verify_table_index_exists(
    storage: &StorageEngine,
    catalog: &crate::storage::Catalog<'_>,
    table_name: &str,
    index_name: &str,
) -> Result<()> {
    if catalog
        .get_index_definition(index_name)?
        .is_some_and(|def| def.table_name.eq_ignore_ascii_case(table_name))
        || storage
            .art_indexes()
            .list_table_indexes(table_name)
            .iter()
            .any(|(n, _, _)| n.eq_ignore_ascii_case(index_name))
    {
        return Ok(());
    }
    Err(Error::sql_state(
        "42704",
        format!("index \"{index_name}\" for table \"{table_name}\" does not exist"),
    ))
}

fn update_trigger_mode(
    catalog: &crate::storage::Catalog<'_>,
    table_name: &str,
    target: &str,
    mode: char,
    opts: &mut crate::storage::pg_objects::TableOptionsMeta,
) -> Result<()> {
    let lower = target.to_ascii_lowercase();
    if lower == "all" || lower == "user" {
        opts.trigger_modes.insert(lower, mode);
        return Ok(());
    }
    if catalog.load_trigger(table_name, &lower)?.is_none() {
        return Err(Error::sql_state(
            "42704",
            format!("trigger \"{lower}\" for table \"{table_name}\" does not exist"),
        ));
    }
    opts.trigger_modes.insert(lower, mode);
    Ok(())
}

fn validate_existing_rows_check(
    storage: &StorageEngine,
    table_name: &str,
    schema: &Schema,
    check: &crate::sql::CheckConstraint,
) -> Result<()> {
    let expr: crate::sql::LogicalExpr = serde_json::from_str(&check.expression)
        .map_err(|e| Error::storage(format!("Invalid check constraint expression: {e}")))?;
    let schema_arc = std::sync::Arc::new(schema.clone());
    let eval = Evaluator::new(schema_arc);
    let rows = storage.scan_table_with_schema(table_name, schema)?;
    for row in rows {
        let result = eval.evaluate(&expr, &row)?;
        if matches!(result, Value::Boolean(false)) {
            return Err(Error::sql_state(
                "23514",
                format!(
                    "check constraint \"{}\" of relation \"{}\" is violated by some row",
                    check.name, table_name
                ),
            ));
        }
    }
    Ok(())
}

fn resolve_sql_type_str(catalog: &crate::storage::Catalog<'_>, type_sql: &str) -> Result<DataType> {
    let probe = format!("CREATE TABLE __hdb_type_probe (__c {type_sql})");
    let stmts = Parser::new().parse(&probe)?;
    let Some(sqlparser::ast::Statement::CreateTable(ct)) = stmts.into_iter().next() else {
        return Err(Error::sql_parse(format!("invalid data type syntax: {type_sql}")));
    };
    let Some(col) = ct.columns.into_iter().next() else {
        return Err(Error::sql_parse(format!("invalid data type syntax: {type_sql}")));
    };
    Planner::with_catalog(catalog).sql_data_type_to_data_type(&col.data_type)
}

/// Install/register an extension cleanly across `LogicalPlan::CreateExtension`
/// and `PgUtilityDdlPlan::CreateExtension`.
pub(crate) fn install_pg_extension(
    storage: Option<&StorageEngine>,
    name: &str,
    if_not_exists: bool,
    schema: Option<&str>,
    version: Option<&str>,
) -> Result<()> {
    let canon = name.trim().trim_matches('"').to_ascii_lowercase();
    if canon == "hdb_code" {
        let _ = storage;
        #[cfg(feature = "code-graph")]
        {
            crate::code_graph::storage::mark_extension_installed();
            return Ok(());
        }
        #[cfg(not(feature = "code-graph"))]
        {
            let _ = if_not_exists;
            return Err(Error::query_execution(
                "CREATE EXTENSION hdb_code requires the `code-graph` feature flag at build time",
            ));
        }
    }

    let available = crate::sql::phase3::system_views::AVAILABLE_PG_EXTENSIONS
        .iter()
        .find(|(ext, _, _)| ext.eq_ignore_ascii_case(&canon));

    if let Some((ext_name, default_ver, _)) = available {
        if let Some(st) = storage {
            let catalog = st.catalog();
            if catalog.get_extension(ext_name)?.is_some() {
                if !if_not_exists {
                    return Err(Error::sql_state(
                        "42710",
                        format!("extension \"{ext_name}\" already exists"),
                    ));
                }
                return Ok(());
            }
            let target_ver = version.unwrap_or(default_ver);
            let default_schema = if *ext_name == "plpgsql" {
                "pg_catalog"
            } else {
                "public"
            };
            let target_schema = schema.unwrap_or(default_schema);
            catalog.register_extension(ext_name, target_ver, target_schema)?;
        }
        return Ok(());
    }

    if if_not_exists {
        Ok(())
    } else {
        Err(Error::query_execution(format!(
            "unknown extension: '{canon}' (known: hdb_code)"
        )))
    }
}

/// Drop an installed extension cleanly across `LogicalPlan::DropExtension`
/// and `PgUtilityDdlPlan::DropExtensions`.
pub(crate) fn drop_pg_extension(storage: Option<&StorageEngine>, name: &str, if_exists: bool) -> Result<()> {
    let canon = name.trim().trim_matches('"').to_ascii_lowercase();
    if let Some(st) = storage {
        let existed = st.catalog().drop_extension(&canon)?;
        if !existed && !if_exists {
            return Err(Error::sql_state(
                "42704",
                format!("extension \"{canon}\" does not exist"),
            ));
        }
    }
    Ok(())
}

fn validate_domain_expr(
    catalog: &crate::storage::Catalog<'_>,
    expr_sql: &str,
    base_type: &DataType,
) -> Result<crate::sql::LogicalExpr> {
    let probe = format!("SELECT {expr_sql}");
    let stmt = Parser::new().parse_one(&probe)?;
    let sqlparser::ast::Statement::Query(query) = stmt else {
        return Err(Error::sql_parse("invalid domain expression"));
    };
    let sqlparser::ast::SetExpr::Select(select) = *query.body else {
        return Err(Error::sql_parse("invalid domain expression"));
    };
    let Some(sqlparser::ast::SelectItem::UnnamedExpr(expr)) = select.projection.into_iter().next() else {
        return Err(Error::sql_parse("invalid domain expression"));
    };
    let _ = base_type;
    Planner::with_catalog(catalog).expr_to_logical(&expr)
}

/// Evaluate domain `NOT NULL` and `CHECK (VALUE ...)` rules against a casted runtime value.
pub fn eval_pg_domain_enforce(args: &[Value]) -> Result<Value> {
    let (Some(val), Some(Value::String(domain_name)), Some(Value::Boolean(not_null))) =
        (args.first(), args.get(1), args.get(2))
    else {
        return Err(Error::query_execution("__pg_domain_enforce malformed arguments"));
    };

    if matches!(val, Value::Null) {
        if *not_null {
            return Err(Error::sql_state(
                "23502",
                format!("domain {domain_name} does not allow null values"),
            ));
        }
        return Ok(Value::Null);
    }

    let schema = std::sync::Arc::new(Schema::new(vec![crate::Column::new("value", val.data_type())]));
    let tuple = Tuple::new(vec![val.clone()]);
    let eval = Evaluator::new(schema);

    let mut idx = 3usize;
    while let Some(Value::String(expr_json)) = args.get(idx) {
        let check_name = match args.get(idx + 1) {
            Some(Value::String(n)) => n.as_str(),
            _ => "check",
        };
        let check_expr: crate::sql::LogicalExpr = serde_json::from_str(expr_json)
            .map_err(|e| Error::internal(format!("domain check deserialize error: {e}")))?;
        let res = eval.evaluate(&check_expr, &tuple)?;
        if matches!(res, Value::Boolean(false)) {
            return Err(Error::sql_state(
                "23514",
                format!(
                    "value for domain {domain_name} violates check constraint \"{check_name}\""
                ),
            ));
        }
        idx += 2;
    }

    Ok(val.clone())
}
