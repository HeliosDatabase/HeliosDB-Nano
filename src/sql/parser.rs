//! SQL parser using sqlparser-rs

use super::pg_dialect::PgDialect;
use super::sql_scan;
use crate::{ColumnStorageMode, Error, Result};
use sqlparser::ast::Statement;
use sqlparser::parser::Parser as SqlParser;

pub(crate) const MAX_EXPR_DEPTH: usize = 256;
// Kept strictly below `sqlparser`'s `DEFAULT_REMAINING_DEPTH` (50) so deep
// parenthesis nesting always rejects cleanly with SQLSTATE 54001 before
// hitting `sqlparser`'s `RecursionLimitExceeded` (42601).
const MAX_LEXICAL_PAREN_DEPTH: usize = 40;
const MAX_LEXICAL_EXPR_OPS: usize = 1024;
const MAX_LEXICAL_SET_OPS: usize = 64;
const MAX_LEXICAL_JOIN_OPS: usize = 64;
const MAX_LEXICAL_CLAUSE_RESETS: usize = 2048;

pub(crate) fn check_sql_lexical_depth(sql: &str) -> Result<()> {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut ops_stack: Vec<usize> = vec![0];
    let mut set_ops: usize = 0;
    let mut join_ops: usize = 0;
    let mut clause_resets: usize = 0;
    let mut after_dot = false;
    let mut after_double_colon = false;
    let mut expecting_rhs = false;
    let mut prev_word_was_distinct = false;

    let bump_ops = |stack: &mut Vec<usize>| -> Result<()> {
        if let Some(top) = stack.last_mut() {
            *top += 1;
            if *top > MAX_LEXICAL_EXPR_OPS {
                return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
            }
        }
        Ok(())
    };

    let is_ident_byte = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80;

    while i < len {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment `-- ...`
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < len && bytes.get(i) != Some(&b'\n') {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */` (supports PG nesting)
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut comment_depth = 1usize;
            while i < len && comment_depth > 0 {
                if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
                    comment_depth += 1;
                    i += 2;
                } else if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
                    comment_depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Single-quoted string (including standalone E'...' escapes)
        if b == b'\'' {
            let escaped_mode = i > 0
                && matches!(bytes.get(i - 1), Some(b'e' | b'E'))
                && (i < 2 || !bytes.get(i - 2).is_some_and(|&c| is_ident_byte(c)));
            i += 1;
            while i < len {
                let c = bytes.get(i).copied().unwrap_or(0);
                if escaped_mode && c == b'\\' {
                    i += 2;
                } else if c == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            continue;
        }
        // Double-quoted identifier `"..."`
        if b == b'"' {
            i += 1;
            while i < len {
                let c = bytes.get(i).copied().unwrap_or(0);
                i += 1;
                if c == b'"' {
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            continue;
        }
        // Backtick-quoted identifier `` `...` `` (MySQL)
        if b == b'`' {
            i += 1;
            while i < len {
                let c = bytes.get(i).copied().unwrap_or(0);
                i += 1;
                if c == b'`' {
                    if bytes.get(i) == Some(&b'`') {
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            continue;
        }
        // Dollar-quoted string `$tag$...$tag$` (only when not preceded by an identifier byte)
        if b == b'$' && (i == 0 || !bytes.get(i - 1).is_some_and(|&c| is_ident_byte(c))) {
            let mut j = i + 1;
            let first_after = bytes.get(j).copied().unwrap_or(0);
            if first_after == b'$' || first_after.is_ascii_alphabetic() || first_after == b'_' {
                while j < len {
                    let c = bytes.get(j).copied().unwrap_or(0);
                    if c == b'$' {
                        break;
                    }
                    if !(c.is_ascii_alphanumeric() || c == b'_') {
                        j = usize::MAX;
                        break;
                    }
                    j += 1;
                }
                if j < len && bytes.get(j) == Some(&b'$') {
                    let tag = bytes.get(i..=j).unwrap_or_default();
                    i = j + 1;
                    while i + tag.len() <= len {
                        if bytes.get(i..i + tag.len()) == Some(tag) {
                            i += tag.len();
                            break;
                        }
                        i += 1;
                    }
                    after_dot = false;
                    after_double_colon = false;
                    expecting_rhs = false;
                    prev_word_was_distinct = false;
                    continue;
                }
            }
        }
        if b == b'.' {
            after_dot = true;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b == b'(' {
            // `ops_stack` always keeps at least 1 entry (depth 0), so `len()` equals the new paren depth.
            if ops_stack.len() > MAX_LEXICAL_PAREN_DEPTH {
                return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
            }
            ops_stack.push(0);
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b == b')' {
            if ops_stack.len() > 1 {
                ops_stack.pop();
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b == b'[' {
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            bump_ops(&mut ops_stack)?;
            if ops_stack.len() > MAX_LEXICAL_PAREN_DEPTH {
                return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
            }
            ops_stack.push(0);
            i += 1;
            continue;
        }
        if b == b']' {
            if ops_stack.len() > 1 {
                ops_stack.pop();
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b == b';' {
            ops_stack.clear();
            ops_stack.push(0);
            set_ops = 0;
            join_ops = 0;
            clause_resets = 0;
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b == b',' {
            if let Some(top) = ops_stack.last_mut() {
                *top = 0;
            }
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len {
                let c = bytes.get(i).copied().unwrap_or(0);
                if c.is_ascii_alphanumeric() || c == b'_' {
                    i += 1;
                } else {
                    break;
                }
            }
            let was_after_dot = after_dot;
            let was_after_double_colon = after_double_colon;
            let was_expecting_rhs = expecting_rhs;
            let was_distinct = prev_word_was_distinct;
            after_dot = false;
            after_double_colon = false;
            expecting_rhs = false;
            prev_word_was_distinct = false;

            if !was_after_double_colon {
                if let Some(word) = bytes.get(start..i).and_then(|s| std::str::from_utf8(s).ok()) {
                    if word.eq_ignore_ascii_case("UNION")
                        || word.eq_ignore_ascii_case("INTERSECT")
                        || word.eq_ignore_ascii_case("EXCEPT")
                    {
                        set_ops += 1;
                        if set_ops > MAX_LEXICAL_SET_OPS {
                            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                        }
                        bump_ops(&mut ops_stack)?;
                    } else if !was_after_dot && word.eq_ignore_ascii_case("JOIN") {
                        join_ops += 1;
                        if join_ops > MAX_LEXICAL_JOIN_OPS {
                            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                        }
                    } else if word.eq_ignore_ascii_case("AND")
                        || word.eq_ignore_ascii_case("OR")
                        || word.eq_ignore_ascii_case("NOT")
                        || word.eq_ignore_ascii_case("IS")
                        || word.eq_ignore_ascii_case("IN")
                        || word.eq_ignore_ascii_case("LIKE")
                        || word.eq_ignore_ascii_case("ILIKE")
                        || word.eq_ignore_ascii_case("SIMILAR")
                        || word.eq_ignore_ascii_case("REGEXP")
                        || word.eq_ignore_ascii_case("RLIKE")
                        || word.eq_ignore_ascii_case("AT")
                        || word.eq_ignore_ascii_case("XOR")
                        || word.eq_ignore_ascii_case("BETWEEN")
                        || word.eq_ignore_ascii_case("COLLATE")
                        || word.eq_ignore_ascii_case("DIV")
                        || word.eq_ignore_ascii_case("OPERATOR")
                        || word.eq_ignore_ascii_case("INTERVAL")
                        || word.eq_ignore_ascii_case("PIVOT")
                        || word.eq_ignore_ascii_case("UNPIVOT")
                    {
                        bump_ops(&mut ops_stack)?;
                        expecting_rhs = true;
                    } else if !was_after_dot
                        && !was_expecting_rhs
                        && ((!was_distinct && word.eq_ignore_ascii_case("FROM"))
                            || word.eq_ignore_ascii_case("WHERE")
                            || word.eq_ignore_ascii_case("GROUP")
                            || word.eq_ignore_ascii_case("HAVING")
                            || word.eq_ignore_ascii_case("ORDER")
                            || word.eq_ignore_ascii_case("VALUES")
                            || word.eq_ignore_ascii_case("SET")
                            || word.eq_ignore_ascii_case("ON")
                            || word.eq_ignore_ascii_case("USING")
                            || word.eq_ignore_ascii_case("BEGIN")
                            || word.eq_ignore_ascii_case("RETURNING")
                            || word.eq_ignore_ascii_case("LIMIT")
                            || word.eq_ignore_ascii_case("OFFSET"))
                    {
                        clause_resets += 1;
                        if clause_resets > MAX_LEXICAL_CLAUSE_RESETS {
                            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                        }
                        if let Some(top) = ops_stack.last_mut() {
                            *top = 0;
                        }
                    } else if word.eq_ignore_ascii_case("DISTINCT") {
                        prev_word_was_distinct = true;
                    }
                }
            }
            continue;
        }
        if b == b':' && bytes.get(i + 1) == Some(&b':') {
            i += 2;
            bump_ops(&mut ops_stack)?;
            after_dot = false;
            after_double_colon = true;
            expecting_rhs = true;
            prev_word_was_distinct = false;
            continue;
        }
        if matches!(
            b,
            b'+' | b'-'
                | b'*'
                | b'/'
                | b'%'
                | b'='
                | b'<'
                | b'>'
                | b'!'
                | b'~'
                | b'&'
                | b'|'
                | b'^'
                | b'@'
                | b'#'
                | b'?'
        ) {
            i += 1;
            while i < len
                && matches!(
                    bytes.get(i).copied().unwrap_or(0),
                    b'+' | b'-'
                        | b'*'
                        | b'/'
                        | b'%'
                        | b'='
                        | b'<'
                        | b'>'
                        | b'!'
                        | b'~'
                        | b'&'
                        | b'|'
                        | b'^'
                        | b'@'
                        | b'#'
                        | b'?'
                )
            {
                i += 1;
            }
            after_dot = false;
            after_double_colon = false;
            prev_word_was_distinct = false;
            bump_ops(&mut ops_stack)?;
            expecting_rhs = true;
            continue;
        }
        after_dot = false;
        after_double_colon = false;
        expecting_rhs = false;
        prev_word_was_distinct = false;
        i += 1;
    }
    Ok(())
}

mod ast_guard {
    use super::{Error, MAX_EXPR_DEPTH, Result, check_sql_lexical_depth};
    use sqlparser::ast::{
        AlterColumnOperation, AlterPolicyOperation, AlterRoleOperation, AlterTableOperation, ArrayElemTypeDef,
        Assignment, ColumnDef, ColumnOption, CopySource, CreateFunctionBody, CreateTableOptions, DataType,
        DeclareAssignment, Deduplicate, Distinct, EnumMember, Expr, FromTable, Function, FunctionArg,
        FunctionArgExpr, FunctionArgumentClause, FunctionArguments, GroupByExpr, HiveDistributionStyle, HiveIOFormat,
        IdentityPropertyFormatKind, IdentityPropertyKind, JoinConstraint, JoinOperator, JsonPath, JsonPathElem,
        JsonTableColumn, MacroDefinition, MapAccessKey, MatchRecognizePattern, MergeAction, MergeInsertKind,
        NamedWindowExpr, OnConflictAction, OnInsert, OrderByExpr, Partition, Password, PivotValueSource, Query,
        RoleOption, Select, SelectItem, SequenceOptions, SetConfigValue, SetExpr, ShowStatementFilter,
        ShowStatementFilterPosition, ShowStatementOptions, SqlOption, Statement, Subscript, TableConstraint,
        TableFactor, TableVersion, TableWithJoins, TopQuantity, WindowFrameBound, WindowSpec, WindowType,
    };
    use sqlparser::parser::Parser as SqlParser;

    enum DropWork {
        Stmt(Statement),
        Query(Query),
        SetExpr(SetExpr),
        Select(Select),
        TableWithJoins(TableWithJoins),
        TableFactor(TableFactor),
        Expr(Expr),
        DataType(DataType),
        MatchPattern(MatchRecognizePattern),
        JsonTableCol(JsonTableColumn),
    }

    pub struct SafeStatements(pub Vec<Statement>);

    impl SafeStatements {
        pub fn into_inner(mut self) -> Vec<Statement> {
            std::mem::take(&mut self.0)
        }
    }

    impl Drop for SafeStatements {
        fn drop(&mut self) {
            if !self.0.is_empty() {
                iterative_drop_statements(std::mem::take(&mut self.0));
            }
        }
    }

    pub fn iterative_drop_statements(statements: Vec<Statement>) {
        let mut work: Vec<DropWork> = statements.into_iter().map(DropWork::Stmt).collect();
        drain_drop_work(&mut work);
    }

    pub fn iterative_drop_expr(expr: Expr) {
        let mut work = vec![DropWork::Expr(expr)];
        drain_drop_work(&mut work);
    }

    pub fn iterative_drop_exprs(exprs: Vec<Expr>) {
        let mut work: Vec<DropWork> = exprs.into_iter().map(DropWork::Expr).collect();
        drain_drop_work(&mut work);
    }

    pub fn check_and_guard_statements(statements: Vec<Statement>) -> Result<Vec<Statement>> {
        let safe = SafeStatements(statements);
        check_statements_expr_depth(&safe.0)?;
        Ok(safe.into_inner())
    }

    fn drop_push_select_item(item: SelectItem, work: &mut Vec<DropWork>) {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                work.push(DropWork::Expr(e));
            }
            SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                if let Some(replace) = opts.opt_replace {
                    for elem in replace.items {
                        work.push(DropWork::Expr(elem.expr));
                    }
                }
            }
        }
    }

    fn drop_push_order_by_expr(ob: OrderByExpr, work: &mut Vec<DropWork>) {
        work.push(DropWork::Expr(ob.expr));
        if let Some(wf) = ob.with_fill {
            if let Some(e) = wf.from {
                work.push(DropWork::Expr(e));
            }
            if let Some(e) = wf.to {
                work.push(DropWork::Expr(e));
            }
            if let Some(e) = wf.step {
                work.push(DropWork::Expr(e));
            }
        }
    }

    fn drop_push_window_spec(spec: WindowSpec, work: &mut Vec<DropWork>) {
        for e in spec.partition_by {
            work.push(DropWork::Expr(e));
        }
        for ob in spec.order_by {
            drop_push_order_by_expr(ob, work);
        }
        if let Some(wf) = spec.window_frame {
            match wf.start_bound {
                WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
                    work.push(DropWork::Expr(*e));
                }
                WindowFrameBound::CurrentRow | WindowFrameBound::Preceding(None) | WindowFrameBound::Following(None) => {
                }
            }
            if let Some(WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e))) = wf.end_bound {
                work.push(DropWork::Expr(*e));
            }
        }
    }

    fn drop_push_fn_arg(arg: FunctionArg, work: &mut Vec<DropWork>) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(e),
                ..
            } => work.push(DropWork::Expr(e)),
            FunctionArg::ExprNamed {
                name,
                arg: FunctionArgExpr::Expr(e),
                ..
            } => {
                work.push(DropWork::Expr(name));
                work.push(DropWork::Expr(e));
            }
            FunctionArg::ExprNamed { name, .. } => {
                work.push(DropWork::Expr(name));
            }
            FunctionArg::Unnamed(_) | FunctionArg::Named { .. } => {}
        }
    }

    fn drop_push_fn_args(args: FunctionArguments, work: &mut Vec<DropWork>) {
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => work.push(DropWork::Query(*q)),
            FunctionArguments::List(list) => {
                for arg in list.args {
                    drop_push_fn_arg(arg, work);
                }
                for clause in list.clauses {
                    match clause {
                        FunctionArgumentClause::OrderBy(obs) => {
                            for ob in obs {
                                drop_push_order_by_expr(ob, work);
                            }
                        }
                        FunctionArgumentClause::Limit(e) => work.push(DropWork::Expr(e)),
                        FunctionArgumentClause::OnOverflow(
                            sqlparser::ast::ListAggOnOverflow::Truncate { filler: Some(e), .. },
                        ) => {
                            work.push(DropWork::Expr(*e));
                        }
                        FunctionArgumentClause::Having(hb) => work.push(DropWork::Expr(hb.1)),
                        FunctionArgumentClause::IgnoreOrRespectNulls(_)
                        | FunctionArgumentClause::OnOverflow(_)
                        | FunctionArgumentClause::Separator(_)
                        | FunctionArgumentClause::JsonNullClause(_) => {}
                    }
                }
            }
        }
    }

    fn drop_push_function(func: Function, work: &mut Vec<DropWork>) {
        drop_push_fn_args(func.parameters, work);
        drop_push_fn_args(func.args, work);
        if let Some(filter) = func.filter {
            work.push(DropWork::Expr(*filter));
        }
        if let Some(WindowType::WindowSpec(spec)) = func.over {
            drop_push_window_spec(spec, work);
        }
        for ob in func.within_group {
            drop_push_order_by_expr(ob, work);
        }
    }

    fn drop_push_sql_option(opt: SqlOption, work: &mut Vec<DropWork>) {
        match opt {
            SqlOption::KeyValue { value, .. } => work.push(DropWork::Expr(value)),
            SqlOption::Partition { for_values, .. } => {
                for e in for_values {
                    work.push(DropWork::Expr(e));
                }
            }
            SqlOption::Clustered(_) | SqlOption::Ident(_) => {}
        }
    }

    fn drop_push_sequence_options(opts: Vec<SequenceOptions>, work: &mut Vec<DropWork>) {
        for opt in opts {
            match opt {
                SequenceOptions::IncrementBy(e, _)
                | SequenceOptions::StartWith(e, _)
                | SequenceOptions::Cache(e) => work.push(DropWork::Expr(e)),
                SequenceOptions::MinValue(Some(e)) | SequenceOptions::MaxValue(Some(e)) => {
                    work.push(DropWork::Expr(e));
                }
                SequenceOptions::MinValue(None) | SequenceOptions::MaxValue(None) | SequenceOptions::Cycle(_) => {}
            }
        }
    }

    fn drop_push_column_option(opt: ColumnOption, work: &mut Vec<DropWork>) {
        match opt {
            ColumnOption::Default(e)
            | ColumnOption::Materialized(e)
            | ColumnOption::Alias(e)
            | ColumnOption::Check(e)
            | ColumnOption::OnUpdate(e) => work.push(DropWork::Expr(e)),
            ColumnOption::Ephemeral(Some(e)) => work.push(DropWork::Expr(e)),
            ColumnOption::Generated {
                sequence_options,
                generation_expr,
                ..
            } => {
                if let Some(opts) = sequence_options {
                    drop_push_sequence_options(opts, work);
                }
                if let Some(e) = generation_expr {
                    work.push(DropWork::Expr(e));
                }
            }
            ColumnOption::Options(opts) => {
                for o in opts {
                    drop_push_sql_option(o, work);
                }
            }
            ColumnOption::Identity(kind) => {
                let prop = match kind {
                    IdentityPropertyKind::Autoincrement(p) | IdentityPropertyKind::Identity(p) => p,
                };
                if let Some(
                    IdentityPropertyFormatKind::FunctionCall(params)
                    | IdentityPropertyFormatKind::StartAndIncrement(params),
                ) = prop.parameters
                {
                    work.push(DropWork::Expr(params.seed));
                    work.push(DropWork::Expr(params.increment));
                }
            }
            ColumnOption::Null
            | ColumnOption::NotNull
            | ColumnOption::Ephemeral(None)
            | ColumnOption::Unique { .. }
            | ColumnOption::ForeignKey { .. }
            | ColumnOption::DialectSpecific(_)
            | ColumnOption::CharacterSet(_)
            | ColumnOption::Comment(_)
            | ColumnOption::OnConflict(_)
            | ColumnOption::Policy(_)
            | ColumnOption::Tags(_) => {}
        }
    }

    fn drop_push_column_def(col: ColumnDef, work: &mut Vec<DropWork>) {
        work.push(DropWork::DataType(col.data_type));
        for opt in col.options {
            drop_push_column_option(opt.option, work);
        }
    }

    fn drop_push_table_constraint(c: TableConstraint, work: &mut Vec<DropWork>) {
        if let TableConstraint::Check { expr, .. } = c {
            work.push(DropWork::Expr(*expr));
        }
    }

    fn drop_push_partition(part: Partition, work: &mut Vec<DropWork>) {
        match part {
            Partition::Expr(e) | Partition::Part(e) => work.push(DropWork::Expr(e)),
            Partition::Partitions(es) => {
                for e in es {
                    work.push(DropWork::Expr(e));
                }
            }
            Partition::Identifier(_) => {}
        }
    }

    fn drop_push_show_filter(filter: ShowStatementFilter, work: &mut Vec<DropWork>) {
        if let ShowStatementFilter::Where(e) = filter {
            work.push(DropWork::Expr(e));
        }
    }

    fn drop_push_show_options(opts: ShowStatementOptions, work: &mut Vec<DropWork>) {
        if let Some(lim) = opts.limit {
            work.push(DropWork::Expr(lim));
        }
        if let Some(pos) = opts.filter_position {
            match pos {
                ShowStatementFilterPosition::Infix(f) | ShowStatementFilterPosition::Suffix(f) => {
                    drop_push_show_filter(f, work);
                }
            }
        }
    }

    fn drop_push_json_path(jp: JsonPath, work: &mut Vec<DropWork>) {
        for elem in jp.path {
            if let JsonPathElem::Bracket { key } = elem {
                work.push(DropWork::Expr(key));
            }
        }
    }

    fn drop_push_assignments(assignments: Vec<Assignment>, work: &mut Vec<DropWork>) {
        for a in assignments {
            work.push(DropWork::Expr(a.value));
        }
    }

    fn drop_push_on_insert(on: OnInsert, work: &mut Vec<DropWork>) {
        match on {
            OnInsert::DuplicateKeyUpdate(assignments) => drop_push_assignments(assignments, work),
            OnInsert::OnConflict(oc) => {
                if let OnConflictAction::DoUpdate(du) = oc.action {
                    drop_push_assignments(du.assignments, work);
                    if let Some(sel) = du.selection {
                        work.push(DropWork::Expr(sel));
                    }
                }
            }
            _ => {}
        }
    }

    fn drop_push_create_table(ct: sqlparser::ast::CreateTable, work: &mut Vec<DropWork>) {
        for col in ct.columns {
            drop_push_column_def(col, work);
        }
        for c in ct.constraints {
            drop_push_table_constraint(c, work);
        }
        match ct.hive_distribution {
            HiveDistributionStyle::PARTITIONED { columns } => {
                for col in columns {
                    drop_push_column_def(col, work);
                }
            }
            HiveDistributionStyle::SKEWED { columns, on, .. } => {
                for col in columns {
                    drop_push_column_def(col, work);
                }
                for col in on {
                    drop_push_column_def(col, work);
                }
            }
            HiveDistributionStyle::NONE => {}
        }
        if let Some(hf) = ct.hive_formats {
            if let Some(HiveIOFormat::IOF {
                input_format,
                output_format,
            }) = hf.storage
            {
                work.push(DropWork::Expr(input_format));
                work.push(DropWork::Expr(output_format));
            }
        }
        for opt in ct.table_properties {
            drop_push_sql_option(opt, work);
        }
        for opt in ct.with_options {
            drop_push_sql_option(opt, work);
        }
        if let Some(opts) = ct.options {
            for opt in opts {
                drop_push_sql_option(opt, work);
            }
        }
        if let Some(q) = ct.query {
            work.push(DropWork::Query(*q));
        }
        if let Some(pk) = ct.primary_key {
            work.push(DropWork::Expr(*pk));
        }
        if let Some(ob) = ct.order_by {
            for e in ob {
                work.push(DropWork::Expr(e));
            }
        }
        if let Some(pb) = ct.partition_by {
            work.push(DropWork::Expr(*pb));
        }
        if let Some(cb) = ct.clustered_by {
            if let Some(sorts) = cb.sorted_by {
                for ob in sorts {
                    drop_push_order_by_expr(ob, work);
                }
            }
        }
    }

    fn drop_push_alter_table_op(op: AlterTableOperation, work: &mut Vec<DropWork>) {
        match op {
            AlterTableOperation::AddConstraint(c) => drop_push_table_constraint(c, work),
            AlterTableOperation::AddColumn { column_def, .. } => drop_push_column_def(column_def, work),
            AlterTableOperation::AddProjection { select, .. } => {
                for item in select.projection {
                    drop_push_select_item(item, work);
                }
                if let Some(ob) = select.order_by {
                    for e in ob.exprs {
                        drop_push_order_by_expr(e, work);
                    }
                    if let Some(interp) = ob.interpolate {
                        if let Some(ies) = interp.exprs {
                            for ie in ies {
                                if let Some(e) = ie.expr {
                                    work.push(DropWork::Expr(e));
                                }
                            }
                        }
                    }
                }
                if let Some(GroupByExpr::Expressions(es, _)) = select.group_by {
                    for e in es {
                        work.push(DropWork::Expr(e));
                    }
                }
            }
            AlterTableOperation::AttachPartition { partition }
            | AlterTableOperation::DetachPartition { partition }
            | AlterTableOperation::FreezePartition { partition, .. }
            | AlterTableOperation::UnfreezePartition { partition, .. } => drop_push_partition(partition, work),
            AlterTableOperation::RenamePartitions {
                old_partitions,
                new_partitions,
            } => {
                for e in old_partitions {
                    work.push(DropWork::Expr(e));
                }
                for e in new_partitions {
                    work.push(DropWork::Expr(e));
                }
            }
            AlterTableOperation::AddPartitions { new_partitions, .. } => {
                for p in new_partitions {
                    drop_push_partition(p, work);
                }
            }
            AlterTableOperation::DropPartitions { partitions, .. } => {
                for e in partitions {
                    work.push(DropWork::Expr(e));
                }
            }
            AlterTableOperation::ChangeColumn { data_type, options, .. }
            | AlterTableOperation::ModifyColumn { data_type, options, .. } => {
                work.push(DropWork::DataType(data_type));
                for opt in options {
                    drop_push_column_option(opt, work);
                }
            }
            AlterTableOperation::AlterColumn { op: col_op, .. } => match col_op {
                AlterColumnOperation::SetDefault { value } => work.push(DropWork::Expr(value)),
                AlterColumnOperation::SetDataType { data_type, using } => {
                    work.push(DropWork::DataType(data_type));
                    if let Some(u) = using {
                        work.push(DropWork::Expr(u));
                    }
                }
                AlterColumnOperation::AddGenerated {
                    sequence_options: Some(opts),
                    ..
                } => drop_push_sequence_options(opts, work),
                AlterColumnOperation::SetNotNull
                | AlterColumnOperation::DropNotNull
                | AlterColumnOperation::DropDefault
                | AlterColumnOperation::AddGenerated {
                    sequence_options: None, ..
                } => {}
            },
            AlterTableOperation::SetTblProperties { table_properties } => {
                for opt in table_properties {
                    drop_push_sql_option(opt, work);
                }
            }
            AlterTableOperation::ClusterBy { exprs } => {
                for e in exprs {
                    work.push(DropWork::Expr(e));
                }
            }
            AlterTableOperation::DropProjection { .. }
            | AlterTableOperation::MaterializeProjection { .. }
            | AlterTableOperation::ClearProjection { .. }
            | AlterTableOperation::DisableRowLevelSecurity
            | AlterTableOperation::DisableRule { .. }
            | AlterTableOperation::DisableTrigger { .. }
            | AlterTableOperation::DropConstraint { .. }
            | AlterTableOperation::DropColumn { .. }
            | AlterTableOperation::DropPrimaryKey
            | AlterTableOperation::EnableAlwaysRule { .. }
            | AlterTableOperation::EnableAlwaysTrigger { .. }
            | AlterTableOperation::EnableReplicaRule { .. }
            | AlterTableOperation::EnableReplicaTrigger { .. }
            | AlterTableOperation::EnableRowLevelSecurity
            | AlterTableOperation::EnableRule { .. }
            | AlterTableOperation::EnableTrigger { .. }
            | AlterTableOperation::RenameColumn { .. }
            | AlterTableOperation::RenameTable { .. }
            | AlterTableOperation::RenameConstraint { .. }
            | AlterTableOperation::SwapWith { .. }
            | AlterTableOperation::OwnerTo { .. }
            | AlterTableOperation::DropClusteringKey
            | AlterTableOperation::SuspendRecluster
            | AlterTableOperation::ResumeRecluster => {}
        }
    }

    fn drop_push_stmt(stmt: Statement, work: &mut Vec<DropWork>) {
        match stmt {
            Statement::Analyze { partitions: Some(ps), .. }
            | Statement::Truncate { partitions: Some(ps), .. }
            | Statement::LoadData {
                partitioned: Some(ps), ..
            } => {
                for e in ps {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::LoadData {
                partitioned: None,
                table_format: Some(fmt),
                ..
            } => {
                work.push(DropWork::Expr(fmt.serde));
                work.push(DropWork::Expr(fmt.input_format));
            }
            Statement::Analyze { partitions: None, .. }
            | Statement::Truncate { partitions: None, .. }
            | Statement::LoadData {
                partitioned: None,
                table_format: None,
                ..
            } => {}
            Statement::Query(q) => work.push(DropWork::Query(*q)),
            Statement::Directory { source, .. } => work.push(DropWork::Query(*source)),
            Statement::Call(f) => drop_push_function(f, work),
            Statement::Copy {
                source: CopySource::Query(q),
                ..
            } => work.push(DropWork::Query(*q)),
            Statement::Copy {
                source: CopySource::Table { .. },
                ..
            } => {}
            Statement::Insert(ins) => {
                if let Some(src) = ins.source {
                    work.push(DropWork::Query(*src));
                }
                if let Some(parts) = ins.partitioned {
                    for e in parts {
                        work.push(DropWork::Expr(e));
                    }
                }
                if let Some(on) = ins.on {
                    drop_push_on_insert(on, work);
                }
                if let Some(ret) = ins.returning {
                    for item in ret {
                        drop_push_select_item(item, work);
                    }
                }
            }
            Statement::Update {
                table,
                assignments,
                from,
                selection,
                returning,
                ..
            } => {
                work.push(DropWork::TableWithJoins(table));
                if let Some(from_tbl) = from {
                    work.push(DropWork::TableWithJoins(from_tbl));
                }
                drop_push_assignments(assignments, work);
                if let Some(sel) = selection {
                    work.push(DropWork::Expr(sel));
                }
                if let Some(ret) = returning {
                    for item in ret {
                        drop_push_select_item(item, work);
                    }
                }
            }
            Statement::Delete(del) => {
                let from_tables = match del.from {
                    FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list) => list,
                };
                for tbl in from_tables {
                    work.push(DropWork::TableWithJoins(tbl));
                }
                if let Some(using) = del.using {
                    for tbl in using {
                        work.push(DropWork::TableWithJoins(tbl));
                    }
                }
                if let Some(sel) = del.selection {
                    work.push(DropWork::Expr(sel));
                }
                if let Some(ret) = del.returning {
                    for item in ret {
                        drop_push_select_item(item, work);
                    }
                }
                for ob in del.order_by {
                    drop_push_order_by_expr(ob, work);
                }
                if let Some(lim) = del.limit {
                    work.push(DropWork::Expr(lim));
                }
            }
            Statement::CreateView {
                columns,
                query,
                options,
                ..
            } => {
                for vc in columns {
                    if let Some(dt) = vc.data_type {
                        work.push(DropWork::DataType(dt));
                    }
                    if let Some(opts) = vc.options {
                        for opt in opts {
                            drop_push_column_option(opt, work);
                        }
                    }
                }
                work.push(DropWork::Query(*query));
                match options {
                    CreateTableOptions::With(opts) | CreateTableOptions::Options(opts) => {
                        for opt in opts {
                            drop_push_sql_option(opt, work);
                        }
                    }
                    CreateTableOptions::None => {}
                }
            }
            Statement::CreateTable(ct) => drop_push_create_table(ct, work),
            Statement::CreateIndex(ci) => {
                for ob in ci.columns {
                    drop_push_order_by_expr(ob, work);
                }
                for e in ci.with {
                    work.push(DropWork::Expr(e));
                }
                if let Some(pred) = ci.predicate {
                    work.push(DropWork::Expr(pred));
                }
            }
            Statement::CreateRole {
                password,
                connection_limit,
                valid_until,
                ..
            } => {
                if let Some(Password::Password(e)) = password {
                    work.push(DropWork::Expr(e));
                }
                if let Some(e) = connection_limit {
                    work.push(DropWork::Expr(e));
                }
                if let Some(e) = valid_until {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::CreatePolicy { using, with_check, .. } => {
                if let Some(e) = using {
                    work.push(DropWork::Expr(e));
                }
                if let Some(e) = with_check {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::AlterTable { operations, .. } => {
                for op in operations {
                    drop_push_alter_table_op(op, work);
                }
            }
            Statement::AlterView {
                query, with_options, ..
            } => {
                work.push(DropWork::Query(*query));
                for opt in with_options {
                    drop_push_sql_option(opt, work);
                }
            }
            Statement::AlterRole { operation, .. } => match operation {
                AlterRoleOperation::WithOptions { options } => {
                    for opt in options {
                        match opt {
                            RoleOption::ConnectionLimit(e)
                            | RoleOption::ValidUntil(e)
                            | RoleOption::Password(Password::Password(e)) => {
                                work.push(DropWork::Expr(e));
                            }
                            RoleOption::BypassRLS(_)
                            | RoleOption::CreateDB(_)
                            | RoleOption::CreateRole(_)
                            | RoleOption::Inherit(_)
                            | RoleOption::Login(_)
                            | RoleOption::Password(Password::NullPassword)
                            | RoleOption::Replication(_)
                            | RoleOption::SuperUser(_) => {}
                        }
                    }
                }
                AlterRoleOperation::Set {
                    config_value: SetConfigValue::Value(e),
                    ..
                } => work.push(DropWork::Expr(e)),
                AlterRoleOperation::RenameRole { .. }
                | AlterRoleOperation::AddMember { .. }
                | AlterRoleOperation::DropMember { .. }
                | AlterRoleOperation::Set { .. }
                | AlterRoleOperation::Reset { .. } => {}
            },
            Statement::AlterPolicy {
                operation: AlterPolicyOperation::Apply { using, with_check, .. },
                ..
            } => {
                if let Some(e) = using {
                    work.push(DropWork::Expr(e));
                }
                if let Some(e) = with_check {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::AlterPolicy {
                operation: AlterPolicyOperation::Rename { .. },
                ..
            } => {}
            Statement::AttachDatabase { database_file_name, .. } => {
                work.push(DropWork::Expr(database_file_name));
            }
            Statement::DropFunction { func_desc, .. } => {
                for fd in func_desc {
                    if let Some(args) = fd.args {
                        for arg in args {
                            work.push(DropWork::DataType(arg.data_type));
                            if let Some(e) = arg.default_expr {
                                work.push(DropWork::Expr(e));
                            }
                        }
                    }
                }
            }
            Statement::DropProcedure { proc_desc, .. } => {
                for pd in proc_desc {
                    if let Some(args) = pd.args {
                        for arg in args {
                            work.push(DropWork::DataType(arg.data_type));
                            if let Some(e) = arg.default_expr {
                                work.push(DropWork::Expr(e));
                            }
                        }
                    }
                }
            }
            Statement::Declare { stmts } => {
                for d in stmts {
                    if let Some(dt) = d.data_type {
                        work.push(DropWork::DataType(dt));
                    }
                    if let Some(assign) = d.assignment {
                        match assign {
                            DeclareAssignment::Expr(e)
                            | DeclareAssignment::Default(e)
                            | DeclareAssignment::DuckAssignment(e)
                            | DeclareAssignment::For(e)
                            | DeclareAssignment::MsSqlAssignment(e) => work.push(DropWork::Expr(*e)),
                        }
                    }
                    if let Some(q) = d.for_query {
                        work.push(DropWork::Query(*q));
                    }
                }
            }
            Statement::SetVariable { value, .. } => {
                for e in value {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::SetTimeZone { value, .. } => work.push(DropWork::Expr(value)),
            Statement::ShowFunctions { filter }
            | Statement::ShowStatus { filter, .. }
            | Statement::ShowVariables { filter, .. }
            | Statement::ShowCollation { filter } => {
                if let Some(f) = filter {
                    drop_push_show_filter(f, work);
                }
            }
            Statement::ShowColumns { show_options, .. }
            | Statement::ShowDatabases { show_options, .. }
            | Statement::ShowSchemas { show_options, .. }
            | Statement::ShowTables { show_options, .. }
            | Statement::ShowViews { show_options, .. } => {
                drop_push_show_options(show_options, work);
            }
            Statement::CreateFunction(cf) => {
                if let Some(args) = cf.args {
                    for arg in args {
                        work.push(DropWork::DataType(arg.data_type));
                        if let Some(e) = arg.default_expr {
                            work.push(DropWork::Expr(e));
                        }
                    }
                }
                if let Some(rt) = cf.return_type {
                    work.push(DropWork::DataType(rt));
                }
                if let Some(body) = cf.function_body {
                    match body {
                        CreateFunctionBody::AsBeforeOptions(e)
                        | CreateFunctionBody::AsAfterOptions(e)
                        | CreateFunctionBody::Return(e) => work.push(DropWork::Expr(e)),
                    }
                }
                if let Some(opts) = cf.options {
                    for opt in opts {
                        drop_push_sql_option(opt, work);
                    }
                }
            }
            Statement::CreateTrigger {
                condition, exec_body, ..
            } => {
                if let Some(e) = condition {
                    work.push(DropWork::Expr(e));
                }
                if let Some(args) = exec_body.func_desc.args {
                    for arg in args {
                        work.push(DropWork::DataType(arg.data_type));
                        if let Some(e) = arg.default_expr {
                            work.push(DropWork::Expr(e));
                        }
                    }
                }
            }
            Statement::CreateProcedure { params, body, .. } => {
                if let Some(ps) = params {
                    for p in ps {
                        work.push(DropWork::DataType(p.data_type));
                    }
                }
                for s in body {
                    work.push(DropWork::Stmt(s));
                }
            }
            Statement::CreateMacro { args, definition, .. } => {
                if let Some(as_) = args {
                    for a in as_ {
                        if let Some(e) = a.default_expr {
                            work.push(DropWork::Expr(e));
                        }
                    }
                }
                match definition {
                    MacroDefinition::Expr(e) => work.push(DropWork::Expr(e)),
                    MacroDefinition::Table(q) => work.push(DropWork::Query(*q)),
                }
            }
            Statement::Assert { condition, message } => {
                work.push(DropWork::Expr(condition));
                if let Some(m) = message {
                    work.push(DropWork::Expr(m));
                }
            }
            Statement::Execute { parameters, using, .. } => {
                for e in parameters {
                    work.push(DropWork::Expr(e));
                }
                for e in using {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::Prepare {
                data_types, statement, ..
            } => {
                for dt in data_types {
                    work.push(DropWork::DataType(dt));
                }
                work.push(DropWork::Stmt(*statement));
            }
            Statement::Explain { statement, options, .. } => {
                work.push(DropWork::Stmt(*statement));
                if let Some(opts) = options {
                    for opt in opts {
                        if let Some(arg) = opt.arg {
                            work.push(DropWork::Expr(arg));
                        }
                    }
                }
            }
            Statement::Merge {
                table,
                source,
                on,
                clauses,
                ..
            } => {
                work.push(DropWork::TableFactor(table));
                work.push(DropWork::TableFactor(source));
                work.push(DropWork::Expr(*on));
                for clause in clauses {
                    if let Some(pred) = clause.predicate {
                        work.push(DropWork::Expr(pred));
                    }
                    match clause.action {
                        MergeAction::Update { assignments } => drop_push_assignments(assignments, work),
                        MergeAction::Insert(ins) => {
                            if let MergeInsertKind::Values(vals) = ins.kind {
                                for row in vals.rows {
                                    for e in row {
                                        work.push(DropWork::Expr(e));
                                    }
                                }
                            }
                        }
                        MergeAction::Delete => {}
                    }
                }
            }
            Statement::Cache { options, query, .. } => {
                for opt in options {
                    drop_push_sql_option(opt, work);
                }
                if let Some(q) = query {
                    work.push(DropWork::Query(*q));
                }
            }
            Statement::CreateSequence {
                data_type,
                sequence_options,
                ..
            } => {
                if let Some(dt) = data_type {
                    work.push(DropWork::DataType(dt));
                }
                drop_push_sequence_options(sequence_options, work);
            }
            Statement::CreateType { representation, .. } => {
                if let sqlparser::ast::UserDefinedTypeRepresentation::Composite { attributes } = representation {
                    for attr in attributes {
                        work.push(DropWork::DataType(attr.data_type));
                    }
                }
            }
            Statement::Unload { query, with, .. } => {
                work.push(DropWork::Query(*query));
                for opt in with {
                    drop_push_sql_option(opt, work);
                }
            }
            Statement::OptimizeTable {
                partition, deduplicate, ..
            } => {
                if let Some(p) = partition {
                    drop_push_partition(p, work);
                }
                if let Some(Deduplicate::ByExpression(e)) = deduplicate {
                    work.push(DropWork::Expr(e));
                }
            }
            Statement::Msck { .. }
            | Statement::Install { .. }
            | Statement::Load { .. }
            | Statement::CopyIntoSnowflake { .. }
            | Statement::Close { .. }
            | Statement::CreateVirtualTable { .. }
            | Statement::CreateSecret { .. }
            | Statement::AlterIndex { .. }
            | Statement::AttachDuckDBDatabase { .. }
            | Statement::DetachDuckDBDatabase { .. }
            | Statement::Drop { .. }
            | Statement::DropSecret { .. }
            | Statement::DropPolicy { .. }
            | Statement::CreateExtension { .. }
            | Statement::Fetch { .. }
            | Statement::Flush { .. }
            | Statement::Discard { .. }
            | Statement::SetRole { .. }
            | Statement::SetNames { .. }
            | Statement::SetNamesDefault {}
            | Statement::ShowVariable { .. }
            | Statement::ShowCreate { .. }
            | Statement::Use(_)
            | Statement::StartTransaction { .. }
            | Statement::SetTransaction { .. }
            | Statement::Comment { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::CreateSchema { .. }
            | Statement::CreateDatabase { .. }
            | Statement::DropTrigger { .. }
            | Statement::CreateStage { .. }
            | Statement::Grant { .. }
            | Statement::Revoke { .. }
            | Statement::Deallocate { .. }
            | Statement::Kill { .. }
            | Statement::ExplainTable { .. }
            | Statement::Savepoint { .. }
            | Statement::ReleaseSavepoint { .. }
            | Statement::UNCache { .. }
            | Statement::Pragma { .. }
            | Statement::LockTables { .. }
            | Statement::UnlockTables
            | Statement::LISTEN { .. }
            | Statement::UNLISTEN { .. }
            | Statement::NOTIFY { .. } => {}
        }
    }

    fn drop_push_table_factor(tf: TableFactor, work: &mut Vec<DropWork>) {
        match tf {
            TableFactor::Table {
                args,
                with_hints,
                version,
                json_path,
                ..
            } => {
                if let Some(tfa) = args {
                    for arg in tfa.args {
                        drop_push_fn_arg(arg, work);
                    }
                }
                for e in with_hints {
                    work.push(DropWork::Expr(e));
                }
                if let Some(TableVersion::ForSystemTimeAsOf(e)) = version {
                    work.push(DropWork::Expr(e));
                }
                if let Some(jp) = json_path {
                    drop_push_json_path(jp, work);
                }
            }
            TableFactor::Derived { subquery, .. } => work.push(DropWork::Query(*subquery)),
            TableFactor::TableFunction { expr, .. } => work.push(DropWork::Expr(expr)),
            TableFactor::Function { args, .. } => {
                for arg in args {
                    drop_push_fn_arg(arg, work);
                }
            }
            TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    work.push(DropWork::Expr(e));
                }
            }
            TableFactor::JsonTable { json_expr, columns, .. } => {
                work.push(DropWork::Expr(json_expr));
                for c in columns {
                    work.push(DropWork::JsonTableCol(c));
                }
            }
            TableFactor::OpenJsonTable { json_expr, columns, .. } => {
                work.push(DropWork::Expr(json_expr));
                for c in columns {
                    work.push(DropWork::DataType(c.r#type));
                }
            }
            TableFactor::NestedJoin { table_with_joins, .. } => {
                work.push(DropWork::TableWithJoins(*table_with_joins));
            }
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_source,
                default_on_null,
                ..
            } => {
                work.push(DropWork::TableFactor(*table));
                for af in aggregate_functions {
                    work.push(DropWork::Expr(af.expr));
                }
                match value_source {
                    PivotValueSource::List(items) => {
                        for item in items {
                            work.push(DropWork::Expr(item.expr));
                        }
                    }
                    PivotValueSource::Any(obs) => {
                        for ob in obs {
                            drop_push_order_by_expr(ob, work);
                        }
                    }
                    PivotValueSource::Subquery(q) => work.push(DropWork::Query(*q)),
                }
                if let Some(d) = default_on_null {
                    work.push(DropWork::Expr(d));
                }
            }
            TableFactor::Unpivot { table, .. } => work.push(DropWork::TableFactor(*table)),
            TableFactor::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                pattern,
                symbols,
                ..
            } => {
                work.push(DropWork::TableFactor(*table));
                for e in partition_by {
                    work.push(DropWork::Expr(e));
                }
                for ob in order_by {
                    drop_push_order_by_expr(ob, work);
                }
                for m in measures {
                    work.push(DropWork::Expr(m.expr));
                }
                work.push(DropWork::MatchPattern(pattern));
                for sym in symbols {
                    work.push(DropWork::Expr(sym.definition));
                }
            }
        }
    }

    fn drop_push_expr(expr: Expr, work: &mut Vec<DropWork>) {
        match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::IntroducedString { .. }
            | Expr::MatchAgainst { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(_, _) => {}
            Expr::TypedString { data_type, .. } => work.push(DropWork::DataType(data_type)),
            Expr::JsonAccess { value, path } => {
                work.push(DropWork::Expr(*value));
                drop_push_json_path(path, work);
            }
            Expr::CompositeAccess { expr: inner, .. }
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner)
            | Expr::UnaryOp { expr: inner, .. }
            | Expr::Extract { expr: inner, .. }
            | Expr::Ceil { expr: inner, .. }
            | Expr::Floor { expr: inner, .. }
            | Expr::Collate { expr: inner, .. }
            | Expr::Nested(inner)
            | Expr::Named { expr: inner, .. }
            | Expr::OuterJoin(inner)
            | Expr::Prior(inner) => work.push(DropWork::Expr(*inner)),
            Expr::Cast {
                expr: inner, data_type, ..
            } => {
                work.push(DropWork::Expr(*inner));
                work.push(DropWork::DataType(data_type));
            }
            Expr::Convert {
                expr: inner,
                data_type,
                styles,
                ..
            } => {
                work.push(DropWork::Expr(*inner));
                if let Some(dt) = data_type {
                    work.push(DropWork::DataType(dt));
                }
                for s in styles {
                    work.push(DropWork::Expr(s));
                }
            }
            Expr::IsDistinctFrom(l, r)
            | Expr::IsNotDistinctFrom(l, r)
            | Expr::BinaryOp { left: l, right: r, .. }
            | Expr::AnyOp { left: l, right: r, .. }
            | Expr::AllOp { left: l, right: r, .. }
            | Expr::AtTimeZone {
                timestamp: l,
                time_zone: r,
            }
            | Expr::Position { expr: l, r#in: r }
            | Expr::InUnnest {
                expr: l,
                array_expr: r,
                ..
            }
            | Expr::Like {
                expr: l, pattern: r, ..
            }
            | Expr::ILike {
                expr: l, pattern: r, ..
            }
            | Expr::SimilarTo {
                expr: l, pattern: r, ..
            }
            | Expr::RLike {
                expr: l, pattern: r, ..
            } => {
                work.push(DropWork::Expr(*r));
                work.push(DropWork::Expr(*l));
            }
            Expr::InList { expr: e, list, .. } => {
                work.push(DropWork::Expr(*e));
                for item in list {
                    work.push(DropWork::Expr(item));
                }
            }
            Expr::InSubquery { expr: e, subquery, .. } => {
                work.push(DropWork::Expr(*e));
                work.push(DropWork::Query(*subquery));
            }
            Expr::Between {
                expr: e, low, high, ..
            } => {
                work.push(DropWork::Expr(*e));
                work.push(DropWork::Expr(*low));
                work.push(DropWork::Expr(*high));
            }
            Expr::Substring {
                expr: e,
                substring_from,
                substring_for,
                ..
            } => {
                work.push(DropWork::Expr(*e));
                if let Some(f) = substring_from {
                    work.push(DropWork::Expr(*f));
                }
                if let Some(f) = substring_for {
                    work.push(DropWork::Expr(*f));
                }
            }
            Expr::Trim {
                expr: e,
                trim_what,
                trim_characters,
                ..
            } => {
                work.push(DropWork::Expr(*e));
                if let Some(w) = trim_what {
                    work.push(DropWork::Expr(*w));
                }
                if let Some(chars) = trim_characters {
                    for c in chars {
                        work.push(DropWork::Expr(c));
                    }
                }
            }
            Expr::Overlay {
                expr: e,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                work.push(DropWork::Expr(*e));
                work.push(DropWork::Expr(*overlay_what));
                work.push(DropWork::Expr(*overlay_from));
                if let Some(f) = overlay_for {
                    work.push(DropWork::Expr(*f));
                }
            }
            Expr::MapAccess { column, keys } => {
                work.push(DropWork::Expr(*column));
                for MapAccessKey { key, .. } in keys {
                    work.push(DropWork::Expr(key));
                }
            }
            Expr::Function(func) => drop_push_function(func, work),
            Expr::Method(m) => {
                work.push(DropWork::Expr(*m.expr));
                for func in m.method_chain {
                    drop_push_function(func, work);
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(op) = operand {
                    work.push(DropWork::Expr(*op));
                }
                for c in conditions {
                    work.push(DropWork::Expr(c));
                }
                for r in results {
                    work.push(DropWork::Expr(r));
                }
                if let Some(el) = else_result {
                    work.push(DropWork::Expr(*el));
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => work.push(DropWork::Query(*subquery)),
            Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
                for g in groups {
                    for item in g {
                        work.push(DropWork::Expr(item));
                    }
                }
            }
            Expr::Tuple(items) => {
                for item in items {
                    work.push(DropWork::Expr(item));
                }
            }
            Expr::Struct { values, fields } => {
                for item in values {
                    work.push(DropWork::Expr(item));
                }
                for f in fields {
                    work.push(DropWork::DataType(f.field_type));
                }
            }
            Expr::Dictionary(fields) => {
                for f in fields {
                    work.push(DropWork::Expr(*f.value));
                }
            }
            Expr::Map(map) => {
                for e in map.entries {
                    work.push(DropWork::Expr(*e.key));
                    work.push(DropWork::Expr(*e.value));
                }
            }
            Expr::Subscript { expr: inner, subscript } => {
                work.push(DropWork::Expr(*inner));
                match *subscript {
                    Subscript::Index { index } => work.push(DropWork::Expr(index)),
                    Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => {
                        if let Some(b) = lower_bound {
                            work.push(DropWork::Expr(b));
                        }
                        if let Some(b) = upper_bound {
                            work.push(DropWork::Expr(b));
                        }
                        if let Some(b) = stride {
                            work.push(DropWork::Expr(b));
                        }
                    }
                }
            }
            Expr::Array(arr) => {
                for item in arr.elem {
                    work.push(DropWork::Expr(item));
                }
            }
            Expr::Interval(iv) => work.push(DropWork::Expr(*iv.value)),
            Expr::Lambda(lam) => work.push(DropWork::Expr(*lam.body)),
        }
    }

    fn drop_push_data_type(dt: DataType, work: &mut Vec<DropWork>) {
        match dt {
            DataType::Array(arr) => match arr {
                ArrayElemTypeDef::None => {}
                ArrayElemTypeDef::AngleBracket(inner)
                | ArrayElemTypeDef::SquareBracket(inner, _)
                | ArrayElemTypeDef::Parenthesis(inner) => work.push(DropWork::DataType(*inner)),
            },
            DataType::Map(k, v) => {
                work.push(DropWork::DataType(*k));
                work.push(DropWork::DataType(*v));
            }
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => work.push(DropWork::DataType(*inner)),
            DataType::Tuple(fields) | DataType::Struct(fields, _) => {
                for f in fields {
                    work.push(DropWork::DataType(f.field_type));
                }
            }
            DataType::Union(fields) => {
                for f in fields {
                    work.push(DropWork::DataType(f.field_type));
                }
            }
            DataType::Nested(cols) => {
                for col in cols {
                    drop_push_column_def(col, work);
                }
            }
            DataType::Enum(members, _) => {
                for m in members {
                    if let EnumMember::NamedValue(_, e) = m {
                        work.push(DropWork::Expr(e));
                    }
                }
            }
            DataType::Character(_)
            | DataType::Char(_)
            | DataType::CharacterVarying(_)
            | DataType::CharVarying(_)
            | DataType::Varchar(_)
            | DataType::Nvarchar(_)
            | DataType::Uuid
            | DataType::CharacterLargeObject(_)
            | DataType::CharLargeObject(_)
            | DataType::Clob(_)
            | DataType::Binary(_)
            | DataType::Varbinary(_)
            | DataType::Blob(_)
            | DataType::TinyBlob
            | DataType::MediumBlob
            | DataType::LongBlob
            | DataType::Bytes(_)
            | DataType::Numeric(_)
            | DataType::Decimal(_)
            | DataType::BigNumeric(_)
            | DataType::BigDecimal(_)
            | DataType::Dec(_)
            | DataType::Float(_)
            | DataType::TinyInt(_)
            | DataType::UnsignedTinyInt(_)
            | DataType::Int2(_)
            | DataType::UnsignedInt2(_)
            | DataType::SmallInt(_)
            | DataType::UnsignedSmallInt(_)
            | DataType::MediumInt(_)
            | DataType::UnsignedMediumInt(_)
            | DataType::Int(_)
            | DataType::Int4(_)
            | DataType::Int8(_)
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
            | DataType::Integer(_)
            | DataType::UnsignedInt(_)
            | DataType::UnsignedInt4(_)
            | DataType::UnsignedInteger(_)
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::BigInt(_)
            | DataType::UnsignedBigInt(_)
            | DataType::UnsignedInt8(_)
            | DataType::Float4
            | DataType::Float32
            | DataType::Float64
            | DataType::Real
            | DataType::Float8
            | DataType::Double
            | DataType::DoublePrecision
            | DataType::Bool
            | DataType::Boolean
            | DataType::Date
            | DataType::Date32
            | DataType::Time(_, _)
            | DataType::Datetime(_)
            | DataType::Datetime64(_, _)
            | DataType::Timestamp(_, _)
            | DataType::Interval
            | DataType::JSON
            | DataType::JSONB
            | DataType::Regclass
            | DataType::Text
            | DataType::TinyText
            | DataType::MediumText
            | DataType::LongText
            | DataType::String(_)
            | DataType::FixedString(_)
            | DataType::Bytea
            | DataType::Bit(_)
            | DataType::BitVarying(_)
            | DataType::Custom(_, _)
            | DataType::Set(_)
            | DataType::Unspecified
            | DataType::Trigger => {}
        }
    }

    fn drain_drop_work(work: &mut Vec<DropWork>) {
        while let Some(item) = work.pop() {
            match item {
                DropWork::Stmt(stmt) => drop_push_stmt(stmt, work),
                DropWork::Query(q) => {
                    if let Some(with) = q.with {
                        for cte in with.cte_tables {
                            work.push(DropWork::Query(*cte.query));
                        }
                    }
                    work.push(DropWork::SetExpr(*q.body));
                    if let Some(ob) = q.order_by {
                        for e in ob.exprs {
                            drop_push_order_by_expr(e, work);
                        }
                        if let Some(interp) = ob.interpolate {
                            if let Some(ies) = interp.exprs {
                                for ie in ies {
                                    if let Some(e) = ie.expr {
                                        work.push(DropWork::Expr(e));
                                    }
                                }
                            }
                        }
                    }
                    if let Some(lim) = q.limit {
                        work.push(DropWork::Expr(lim));
                    }
                    for e in q.limit_by {
                        work.push(DropWork::Expr(e));
                    }
                    if let Some(off) = q.offset {
                        work.push(DropWork::Expr(off.value));
                    }
                    if let Some(fetch) = q.fetch {
                        if let Some(qty) = fetch.quantity {
                            work.push(DropWork::Expr(qty));
                        }
                    }
                }
                DropWork::SetExpr(set_expr) => match set_expr {
                    SetExpr::Select(sel) => work.push(DropWork::Select(*sel)),
                    SetExpr::Query(q) => work.push(DropWork::Query(*q)),
                    SetExpr::SetOperation { left, right, .. } => {
                        work.push(DropWork::SetExpr(*left));
                        work.push(DropWork::SetExpr(*right));
                    }
                    SetExpr::Values(vals) => {
                        for row in vals.rows {
                            for e in row {
                                work.push(DropWork::Expr(e));
                            }
                        }
                    }
                    SetExpr::Insert(s) | SetExpr::Update(s) => work.push(DropWork::Stmt(s)),
                    SetExpr::Table(_) => {}
                },
                DropWork::Select(sel) => {
                    if let Some(Distinct::On(es)) = sel.distinct {
                        for e in es {
                            work.push(DropWork::Expr(e));
                        }
                    }
                    if let Some(top) = sel.top {
                        if let Some(TopQuantity::Expr(e)) = top.quantity {
                            work.push(DropWork::Expr(e));
                        }
                    }
                    for item in sel.projection {
                        drop_push_select_item(item, work);
                    }
                    for tbl in sel.from {
                        work.push(DropWork::TableWithJoins(tbl));
                    }
                    for lv in sel.lateral_views {
                        work.push(DropWork::Expr(lv.lateral_view));
                    }
                    if let Some(e) = sel.prewhere {
                        work.push(DropWork::Expr(e));
                    }
                    if let Some(e) = sel.selection {
                        work.push(DropWork::Expr(e));
                    }
                    if let GroupByExpr::Expressions(exprs, _) = sel.group_by {
                        for e in exprs {
                            work.push(DropWork::Expr(e));
                        }
                    }
                    for e in sel.cluster_by {
                        work.push(DropWork::Expr(e));
                    }
                    for e in sel.distribute_by {
                        work.push(DropWork::Expr(e));
                    }
                    for e in sel.sort_by {
                        work.push(DropWork::Expr(e));
                    }
                    if let Some(e) = sel.having {
                        work.push(DropWork::Expr(e));
                    }
                    for nw in sel.named_window {
                        if let NamedWindowExpr::WindowSpec(spec) = nw.1 {
                            drop_push_window_spec(spec, work);
                        }
                    }
                    if let Some(e) = sel.qualify {
                        work.push(DropWork::Expr(e));
                    }
                    if let Some(cb) = sel.connect_by {
                        work.push(DropWork::Expr(cb.condition));
                        for e in cb.relationships {
                            work.push(DropWork::Expr(e));
                        }
                    }
                }
                DropWork::TableWithJoins(twj) => {
                    work.push(DropWork::TableFactor(twj.relation));
                    for join in twj.joins {
                        work.push(DropWork::TableFactor(join.relation));
                        match join.join_operator {
                            JoinOperator::Inner(c)
                            | JoinOperator::LeftOuter(c)
                            | JoinOperator::RightOuter(c)
                            | JoinOperator::FullOuter(c)
                            | JoinOperator::Semi(c)
                            | JoinOperator::LeftSemi(c)
                            | JoinOperator::RightSemi(c)
                            | JoinOperator::Anti(c)
                            | JoinOperator::LeftAnti(c)
                            | JoinOperator::RightAnti(c) => {
                                if let JoinConstraint::On(e) = c {
                                    work.push(DropWork::Expr(e));
                                }
                            }
                            JoinOperator::AsOf {
                                match_condition,
                                constraint,
                            } => {
                                work.push(DropWork::Expr(match_condition));
                                if let JoinConstraint::On(e) = constraint {
                                    work.push(DropWork::Expr(e));
                                }
                            }
                            JoinOperator::CrossJoin | JoinOperator::CrossApply | JoinOperator::OuterApply => {}
                        }
                    }
                }
                DropWork::TableFactor(tf) => drop_push_table_factor(tf, work),
                DropWork::Expr(expr) => drop_push_expr(expr, work),
                DropWork::DataType(dt) => drop_push_data_type(dt, work),
                DropWork::MatchPattern(pat) => match pat {
                    MatchRecognizePattern::Group(inner) | MatchRecognizePattern::Repetition(inner, _) => {
                        work.push(DropWork::MatchPattern(*inner));
                    }
                    MatchRecognizePattern::Concat(items) | MatchRecognizePattern::Alternation(items) => {
                        for p in items {
                            work.push(DropWork::MatchPattern(p));
                        }
                    }
                    MatchRecognizePattern::Symbol(_)
                    | MatchRecognizePattern::Exclude(_)
                    | MatchRecognizePattern::Permute(_) => {}
                },
                DropWork::JsonTableCol(col) => match col {
                    JsonTableColumn::Named(named) => work.push(DropWork::DataType(named.r#type)),
                    JsonTableColumn::Nested(nested) => {
                        for c in nested.columns {
                            work.push(DropWork::JsonTableCol(c));
                        }
                    }
                    JsonTableColumn::ForOrdinality(_) => {}
                },
            }
        }
    }

    enum Walk<'a> {
        Stmt(&'a Statement, usize),
        Query(&'a Query, usize),
        Set(&'a SetExpr, usize),
        Select(&'a Select, usize),
        TableWithJoins(&'a TableWithJoins, usize),
        TableFactor(&'a TableFactor, usize),
        Expr(&'a Expr, usize),
        DataType(&'a DataType, usize),
        MatchPattern(&'a MatchRecognizePattern, usize),
        JsonTableCol(&'a JsonTableColumn, usize),
    }

    fn walk_push_select_item<'a>(item: &'a SelectItem, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                stack.push(Walk::Expr(e, depth));
            }
            SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                if let Some(replace) = &opts.opt_replace {
                    for elem in &replace.items {
                        stack.push(Walk::Expr(&elem.expr, depth));
                    }
                }
            }
        }
    }

    fn walk_push_order_by_expr<'a>(ob: &'a OrderByExpr, depth: usize, stack: &mut Vec<Walk<'a>>) {
        stack.push(Walk::Expr(&ob.expr, depth));
        if let Some(wf) = &ob.with_fill {
            if let Some(e) = &wf.from {
                stack.push(Walk::Expr(e, depth));
            }
            if let Some(e) = &wf.to {
                stack.push(Walk::Expr(e, depth));
            }
            if let Some(e) = &wf.step {
                stack.push(Walk::Expr(e, depth));
            }
        }
    }

    fn walk_push_window_spec<'a>(spec: &'a WindowSpec, depth: usize, stack: &mut Vec<Walk<'a>>) {
        for e in &spec.partition_by {
            stack.push(Walk::Expr(e, depth));
        }
        for ob in &spec.order_by {
            walk_push_order_by_expr(ob, depth, stack);
        }
        if let Some(wf) = &spec.window_frame {
            match &wf.start_bound {
                WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e)) => {
                    stack.push(Walk::Expr(e, depth));
                }
                WindowFrameBound::CurrentRow | WindowFrameBound::Preceding(None) | WindowFrameBound::Following(None) => {
                }
            }
            if let Some(WindowFrameBound::Preceding(Some(e)) | WindowFrameBound::Following(Some(e))) = &wf.end_bound {
                stack.push(Walk::Expr(e, depth));
            }
        }
    }

    fn walk_push_fn_arg<'a>(arg: &'a FunctionArg, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match arg {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
            | FunctionArg::Named {
                arg: FunctionArgExpr::Expr(e),
                ..
            } => stack.push(Walk::Expr(e, depth)),
            FunctionArg::ExprNamed {
                name,
                arg: FunctionArgExpr::Expr(e),
                ..
            } => {
                stack.push(Walk::Expr(name, depth));
                stack.push(Walk::Expr(e, depth));
            }
            FunctionArg::ExprNamed { name, .. } => {
                stack.push(Walk::Expr(name, depth));
            }
            FunctionArg::Unnamed(_) | FunctionArg::Named { .. } => {}
        }
    }

    fn walk_push_fn_args<'a>(args: &'a FunctionArguments, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match args {
            FunctionArguments::None => {}
            FunctionArguments::Subquery(q) => stack.push(Walk::Query(q, depth)),
            FunctionArguments::List(list) => {
                for arg in &list.args {
                    walk_push_fn_arg(arg, depth, stack);
                }
                for clause in &list.clauses {
                    match clause {
                        FunctionArgumentClause::OrderBy(obs) => {
                            for ob in obs {
                                walk_push_order_by_expr(ob, depth, stack);
                            }
                        }
                        FunctionArgumentClause::Limit(e) => stack.push(Walk::Expr(e, depth)),
                        FunctionArgumentClause::OnOverflow(
                            sqlparser::ast::ListAggOnOverflow::Truncate { filler: Some(e), .. },
                        ) => {
                            stack.push(Walk::Expr(e, depth));
                        }
                        FunctionArgumentClause::Having(hb) => stack.push(Walk::Expr(&hb.1, depth)),
                        FunctionArgumentClause::IgnoreOrRespectNulls(_)
                        | FunctionArgumentClause::OnOverflow(_)
                        | FunctionArgumentClause::Separator(_)
                        | FunctionArgumentClause::JsonNullClause(_) => {}
                    }
                }
            }
        }
    }

    fn walk_push_function<'a>(func: &'a Function, depth: usize, stack: &mut Vec<Walk<'a>>) {
        walk_push_fn_args(&func.parameters, depth, stack);
        walk_push_fn_args(&func.args, depth, stack);
        if let Some(filter) = &func.filter {
            stack.push(Walk::Expr(filter, depth));
        }
        if let Some(WindowType::WindowSpec(spec)) = &func.over {
            walk_push_window_spec(spec, depth, stack);
        }
        for ob in &func.within_group {
            walk_push_order_by_expr(ob, depth, stack);
        }
    }

    fn walk_push_sql_option<'a>(opt: &'a SqlOption, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match opt {
            SqlOption::KeyValue { value, .. } => stack.push(Walk::Expr(value, depth)),
            SqlOption::Partition { for_values, .. } => {
                for e in for_values {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            SqlOption::Clustered(_) | SqlOption::Ident(_) => {}
        }
    }

    fn walk_push_sequence_options<'a>(opts: &'a [SequenceOptions], depth: usize, stack: &mut Vec<Walk<'a>>) {
        for opt in opts {
            match opt {
                SequenceOptions::IncrementBy(e, _)
                | SequenceOptions::StartWith(e, _)
                | SequenceOptions::Cache(e) => stack.push(Walk::Expr(e, depth)),
                SequenceOptions::MinValue(Some(e)) | SequenceOptions::MaxValue(Some(e)) => {
                    stack.push(Walk::Expr(e, depth));
                }
                SequenceOptions::MinValue(None) | SequenceOptions::MaxValue(None) | SequenceOptions::Cycle(_) => {}
            }
        }
    }

    fn walk_push_column_option<'a>(opt: &'a ColumnOption, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match opt {
            ColumnOption::Default(e)
            | ColumnOption::Materialized(e)
            | ColumnOption::Alias(e)
            | ColumnOption::Check(e)
            | ColumnOption::OnUpdate(e) => stack.push(Walk::Expr(e, depth)),
            ColumnOption::Ephemeral(Some(e)) => stack.push(Walk::Expr(e, depth)),
            ColumnOption::Generated {
                sequence_options,
                generation_expr,
                ..
            } => {
                if let Some(opts) = sequence_options {
                    walk_push_sequence_options(opts, depth, stack);
                }
                if let Some(e) = generation_expr {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            ColumnOption::Options(opts) => {
                for o in opts {
                    walk_push_sql_option(o, depth, stack);
                }
            }
            ColumnOption::Identity(kind) => {
                let prop = match kind {
                    IdentityPropertyKind::Autoincrement(p) | IdentityPropertyKind::Identity(p) => p,
                };
                if let Some(
                    IdentityPropertyFormatKind::FunctionCall(params)
                    | IdentityPropertyFormatKind::StartAndIncrement(params),
                ) = &prop.parameters
                {
                    stack.push(Walk::Expr(&params.seed, depth));
                    stack.push(Walk::Expr(&params.increment, depth));
                }
            }
            ColumnOption::Null
            | ColumnOption::NotNull
            | ColumnOption::Ephemeral(None)
            | ColumnOption::Unique { .. }
            | ColumnOption::ForeignKey { .. }
            | ColumnOption::DialectSpecific(_)
            | ColumnOption::CharacterSet(_)
            | ColumnOption::Comment(_)
            | ColumnOption::OnConflict(_)
            | ColumnOption::Policy(_)
            | ColumnOption::Tags(_) => {}
        }
    }

    fn walk_push_column_def<'a>(col: &'a ColumnDef, depth: usize, stack: &mut Vec<Walk<'a>>) {
        stack.push(Walk::DataType(&col.data_type, depth));
        for opt in &col.options {
            walk_push_column_option(&opt.option, depth, stack);
        }
    }

    fn walk_push_table_constraint<'a>(c: &'a TableConstraint, depth: usize, stack: &mut Vec<Walk<'a>>) {
        if let TableConstraint::Check { expr, .. } = c {
            stack.push(Walk::Expr(expr, depth));
        }
    }

    fn walk_push_partition<'a>(part: &'a Partition, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match part {
            Partition::Expr(e) | Partition::Part(e) => stack.push(Walk::Expr(e, depth)),
            Partition::Partitions(es) => {
                for e in es {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            Partition::Identifier(_) => {}
        }
    }

    fn walk_push_show_filter<'a>(filter: &'a ShowStatementFilter, depth: usize, stack: &mut Vec<Walk<'a>>) {
        if let ShowStatementFilter::Where(e) = filter {
            stack.push(Walk::Expr(e, depth));
        }
    }

    fn walk_push_show_options<'a>(opts: &'a ShowStatementOptions, depth: usize, stack: &mut Vec<Walk<'a>>) {
        if let Some(lim) = &opts.limit {
            stack.push(Walk::Expr(lim, depth));
        }
        if let Some(pos) = &opts.filter_position {
            match pos {
                ShowStatementFilterPosition::Infix(f) | ShowStatementFilterPosition::Suffix(f) => {
                    walk_push_show_filter(f, depth, stack);
                }
            }
        }
    }

    fn walk_push_json_path<'a>(jp: &'a JsonPath, depth: usize, stack: &mut Vec<Walk<'a>>) {
        for elem in &jp.path {
            if let JsonPathElem::Bracket { key } = elem {
                stack.push(Walk::Expr(key, depth));
            }
        }
    }

    fn walk_push_assignments<'a>(assignments: &'a [Assignment], depth: usize, stack: &mut Vec<Walk<'a>>) {
        for a in assignments {
            stack.push(Walk::Expr(&a.value, depth));
        }
    }

    fn walk_push_on_insert<'a>(on: &'a OnInsert, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match on {
            OnInsert::DuplicateKeyUpdate(assignments) => walk_push_assignments(assignments, depth, stack),
            OnInsert::OnConflict(oc) => {
                if let OnConflictAction::DoUpdate(du) = &oc.action {
                    walk_push_assignments(&du.assignments, depth, stack);
                    if let Some(sel) = &du.selection {
                        stack.push(Walk::Expr(sel, depth));
                    }
                }
            }
            _ => {}
        }
    }

    fn walk_push_create_table<'a>(ct: &'a sqlparser::ast::CreateTable, depth: usize, stack: &mut Vec<Walk<'a>>) {
        for col in &ct.columns {
            walk_push_column_def(col, depth, stack);
        }
        for c in &ct.constraints {
            walk_push_table_constraint(c, depth, stack);
        }
        match &ct.hive_distribution {
            HiveDistributionStyle::PARTITIONED { columns } => {
                for col in columns {
                    walk_push_column_def(col, depth, stack);
                }
            }
            HiveDistributionStyle::SKEWED { columns, on, .. } => {
                for col in columns {
                    walk_push_column_def(col, depth, stack);
                }
                for col in on {
                    walk_push_column_def(col, depth, stack);
                }
            }
            HiveDistributionStyle::NONE => {}
        }
        if let Some(hf) = &ct.hive_formats {
            if let Some(HiveIOFormat::IOF {
                input_format,
                output_format,
            }) = &hf.storage
            {
                stack.push(Walk::Expr(input_format, depth));
                stack.push(Walk::Expr(output_format, depth));
            }
        }
        for opt in &ct.table_properties {
            walk_push_sql_option(opt, depth, stack);
        }
        for opt in &ct.with_options {
            walk_push_sql_option(opt, depth, stack);
        }
        if let Some(opts) = &ct.options {
            for opt in opts {
                walk_push_sql_option(opt, depth, stack);
            }
        }
        if let Some(q) = &ct.query {
            stack.push(Walk::Query(q, depth));
        }
        if let Some(pk) = &ct.primary_key {
            stack.push(Walk::Expr(pk, depth));
        }
        if let Some(ob) = &ct.order_by {
            for e in ob.iter() {
                stack.push(Walk::Expr(e, depth));
            }
        }
        if let Some(pb) = &ct.partition_by {
            stack.push(Walk::Expr(pb, depth));
        }
        if let Some(cb) = &ct.clustered_by {
            if let Some(sorts) = &cb.sorted_by {
                for ob in sorts {
                    walk_push_order_by_expr(ob, depth, stack);
                }
            }
        }
    }

    fn walk_push_alter_table_op<'a>(op: &'a AlterTableOperation, depth: usize, stack: &mut Vec<Walk<'a>>) {
        match op {
            AlterTableOperation::AddConstraint(c) => walk_push_table_constraint(c, depth, stack),
            AlterTableOperation::AddColumn { column_def, .. } => walk_push_column_def(column_def, depth, stack),
            AlterTableOperation::AddProjection { select, .. } => {
                for item in &select.projection {
                    walk_push_select_item(item, depth, stack);
                }
                if let Some(ob) = &select.order_by {
                    for e in &ob.exprs {
                        walk_push_order_by_expr(e, depth, stack);
                    }
                    if let Some(interp) = &ob.interpolate {
                        if let Some(ies) = &interp.exprs {
                            for ie in ies {
                                if let Some(e) = &ie.expr {
                                    stack.push(Walk::Expr(e, depth));
                                }
                            }
                        }
                    }
                }
                if let Some(GroupByExpr::Expressions(es, _)) = &select.group_by {
                    for e in es {
                        stack.push(Walk::Expr(e, depth));
                    }
                }
            }
            AlterTableOperation::AttachPartition { partition }
            | AlterTableOperation::DetachPartition { partition }
            | AlterTableOperation::FreezePartition { partition, .. }
            | AlterTableOperation::UnfreezePartition { partition, .. } => walk_push_partition(partition, depth, stack),
            AlterTableOperation::RenamePartitions {
                old_partitions,
                new_partitions,
            } => {
                for e in old_partitions {
                    stack.push(Walk::Expr(e, depth));
                }
                for e in new_partitions {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            AlterTableOperation::AddPartitions { new_partitions, .. } => {
                for p in new_partitions {
                    walk_push_partition(p, depth, stack);
                }
            }
            AlterTableOperation::DropPartitions { partitions, .. } => {
                for e in partitions {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            AlterTableOperation::ChangeColumn { data_type, options, .. }
            | AlterTableOperation::ModifyColumn { data_type, options, .. } => {
                stack.push(Walk::DataType(data_type, depth));
                for opt in options {
                    walk_push_column_option(opt, depth, stack);
                }
            }
            AlterTableOperation::AlterColumn { op: col_op, .. } => match col_op {
                AlterColumnOperation::SetDefault { value } => stack.push(Walk::Expr(value, depth)),
                AlterColumnOperation::SetDataType { data_type, using } => {
                    stack.push(Walk::DataType(data_type, depth));
                    if let Some(u) = using {
                        stack.push(Walk::Expr(u, depth));
                    }
                }
                AlterColumnOperation::AddGenerated {
                    sequence_options: Some(opts),
                    ..
                } => walk_push_sequence_options(opts, depth, stack),
                AlterColumnOperation::SetNotNull
                | AlterColumnOperation::DropNotNull
                | AlterColumnOperation::DropDefault
                | AlterColumnOperation::AddGenerated {
                    sequence_options: None, ..
                } => {}
            },
            AlterTableOperation::SetTblProperties { table_properties } => {
                for opt in table_properties {
                    walk_push_sql_option(opt, depth, stack);
                }
            }
            AlterTableOperation::ClusterBy { exprs } => {
                for e in exprs {
                    stack.push(Walk::Expr(e, depth));
                }
            }
            AlterTableOperation::DropProjection { .. }
            | AlterTableOperation::MaterializeProjection { .. }
            | AlterTableOperation::ClearProjection { .. }
            | AlterTableOperation::DisableRowLevelSecurity
            | AlterTableOperation::DisableRule { .. }
            | AlterTableOperation::DisableTrigger { .. }
            | AlterTableOperation::DropConstraint { .. }
            | AlterTableOperation::DropColumn { .. }
            | AlterTableOperation::DropPrimaryKey
            | AlterTableOperation::EnableAlwaysRule { .. }
            | AlterTableOperation::EnableAlwaysTrigger { .. }
            | AlterTableOperation::EnableReplicaRule { .. }
            | AlterTableOperation::EnableReplicaTrigger { .. }
            | AlterTableOperation::EnableRowLevelSecurity
            | AlterTableOperation::EnableRule { .. }
            | AlterTableOperation::EnableTrigger { .. }
            | AlterTableOperation::RenameColumn { .. }
            | AlterTableOperation::RenameTable { .. }
            | AlterTableOperation::RenameConstraint { .. }
            | AlterTableOperation::SwapWith { .. }
            | AlterTableOperation::OwnerTo { .. }
            | AlterTableOperation::DropClusteringKey
            | AlterTableOperation::SuspendRecluster
            | AlterTableOperation::ResumeRecluster => {}
        }
    }

    fn walk_push_stmt<'a>(stmt: &'a Statement, depth: usize, stack: &mut Vec<Walk<'a>>) {
        let next = depth + 1;
        match stmt {
            Statement::Analyze {
                partitions: Some(ps), ..
            }
            | Statement::Truncate {
                partitions: Some(ps), ..
            }
            | Statement::LoadData {
                partitioned: Some(ps), ..
            } => {
                for e in ps {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::LoadData {
                partitioned: None,
                table_format: Some(fmt),
                ..
            } => {
                stack.push(Walk::Expr(&fmt.serde, next));
                stack.push(Walk::Expr(&fmt.input_format, next));
            }
            Statement::Analyze { partitions: None, .. }
            | Statement::Truncate { partitions: None, .. }
            | Statement::LoadData {
                partitioned: None,
                table_format: None,
                ..
            } => {}
            Statement::Query(q) => stack.push(Walk::Query(q, depth)),
            Statement::Directory { source, .. } => stack.push(Walk::Query(source, next)),
            Statement::Call(f) => walk_push_function(f, next, stack),
            Statement::Copy {
                source: CopySource::Query(q),
                ..
            } => stack.push(Walk::Query(q, next)),
            Statement::Copy {
                source: CopySource::Table { .. },
                ..
            } => {}
            Statement::Insert(ins) => {
                if let Some(src) = &ins.source {
                    stack.push(Walk::Query(src, depth));
                }
                if let Some(parts) = &ins.partitioned {
                    for e in parts {
                        stack.push(Walk::Expr(e, next));
                    }
                }
                if let Some(on) = &ins.on {
                    walk_push_on_insert(on, next, stack);
                }
                if let Some(ret) = &ins.returning {
                    for item in ret {
                        walk_push_select_item(item, next, stack);
                    }
                }
            }
            Statement::Update {
                table,
                assignments,
                from,
                selection,
                returning,
                ..
            } => {
                stack.push(Walk::TableWithJoins(table, next));
                if let Some(from_tbl) = from {
                    stack.push(Walk::TableWithJoins(from_tbl, next));
                }
                walk_push_assignments(assignments, next, stack);
                if let Some(sel) = selection {
                    stack.push(Walk::Expr(sel, next));
                }
                if let Some(ret) = returning {
                    for item in ret {
                        walk_push_select_item(item, next, stack);
                    }
                }
            }
            Statement::Delete(del) => {
                let from_tables = match &del.from {
                    FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list) => list,
                };
                for (idx, tbl) in from_tables.iter().enumerate() {
                    stack.push(Walk::TableWithJoins(tbl, next.saturating_add(idx)));
                }
                if let Some(using) = &del.using {
                    for (idx, tbl) in using.iter().enumerate() {
                        stack.push(Walk::TableWithJoins(tbl, next.saturating_add(idx)));
                    }
                }
                if let Some(sel) = &del.selection {
                    stack.push(Walk::Expr(sel, next));
                }
                if let Some(ret) = &del.returning {
                    for item in ret {
                        walk_push_select_item(item, next, stack);
                    }
                }
                for ob in &del.order_by {
                    walk_push_order_by_expr(ob, next, stack);
                }
                if let Some(lim) = &del.limit {
                    stack.push(Walk::Expr(lim, next));
                }
            }
            Statement::CreateView {
                columns,
                query,
                options,
                ..
            } => {
                for vc in columns {
                    if let Some(dt) = &vc.data_type {
                        stack.push(Walk::DataType(dt, next));
                    }
                    if let Some(opts) = &vc.options {
                        for opt in opts {
                            walk_push_column_option(opt, next, stack);
                        }
                    }
                }
                stack.push(Walk::Query(query, depth));
                match options {
                    CreateTableOptions::With(opts) | CreateTableOptions::Options(opts) => {
                        for opt in opts {
                            walk_push_sql_option(opt, next, stack);
                        }
                    }
                    CreateTableOptions::None => {}
                }
            }
            Statement::CreateTable(ct) => walk_push_create_table(ct, next, stack),
            Statement::CreateIndex(ci) => {
                for ob in &ci.columns {
                    walk_push_order_by_expr(ob, next, stack);
                }
                for e in &ci.with {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(pred) = &ci.predicate {
                    stack.push(Walk::Expr(pred, next));
                }
            }
            Statement::CreateRole {
                password,
                connection_limit,
                valid_until,
                ..
            } => {
                if let Some(Password::Password(e)) = password {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(e) = connection_limit {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(e) = valid_until {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::CreatePolicy { using, with_check, .. } => {
                if let Some(e) = using {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(e) = with_check {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::AlterTable { operations, .. } => {
                for op in operations {
                    walk_push_alter_table_op(op, next, stack);
                }
            }
            Statement::AlterView {
                query, with_options, ..
            } => {
                stack.push(Walk::Query(query, next));
                for opt in with_options {
                    walk_push_sql_option(opt, next, stack);
                }
            }
            Statement::AlterRole { operation, .. } => match operation {
                AlterRoleOperation::WithOptions { options } => {
                    for opt in options {
                        match opt {
                            RoleOption::ConnectionLimit(e)
                            | RoleOption::ValidUntil(e)
                            | RoleOption::Password(Password::Password(e)) => {
                                stack.push(Walk::Expr(e, next));
                            }
                            RoleOption::BypassRLS(_)
                            | RoleOption::CreateDB(_)
                            | RoleOption::CreateRole(_)
                            | RoleOption::Inherit(_)
                            | RoleOption::Login(_)
                            | RoleOption::Password(Password::NullPassword)
                            | RoleOption::Replication(_)
                            | RoleOption::SuperUser(_) => {}
                        }
                    }
                }
                AlterRoleOperation::Set {
                    config_value: SetConfigValue::Value(e),
                    ..
                } => stack.push(Walk::Expr(e, next)),
                AlterRoleOperation::RenameRole { .. }
                | AlterRoleOperation::AddMember { .. }
                | AlterRoleOperation::DropMember { .. }
                | AlterRoleOperation::Set { .. }
                | AlterRoleOperation::Reset { .. } => {}
            },
            Statement::AlterPolicy {
                operation: AlterPolicyOperation::Apply { using, with_check, .. },
                ..
            } => {
                if let Some(e) = using {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(e) = with_check {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::AlterPolicy {
                operation: AlterPolicyOperation::Rename { .. },
                ..
            } => {}
            Statement::AttachDatabase { database_file_name, .. } => {
                stack.push(Walk::Expr(database_file_name, next));
            }
            Statement::DropFunction { func_desc, .. } => {
                for fd in func_desc {
                    if let Some(args) = &fd.args {
                        for arg in args {
                            stack.push(Walk::DataType(&arg.data_type, next));
                            if let Some(e) = &arg.default_expr {
                                stack.push(Walk::Expr(e, next));
                            }
                        }
                    }
                }
            }
            Statement::DropProcedure { proc_desc, .. } => {
                for pd in proc_desc {
                    if let Some(args) = &pd.args {
                        for arg in args {
                            stack.push(Walk::DataType(&arg.data_type, next));
                            if let Some(e) = &arg.default_expr {
                                stack.push(Walk::Expr(e, next));
                            }
                        }
                    }
                }
            }
            Statement::Declare { stmts } => {
                for d in stmts {
                    if let Some(dt) = &d.data_type {
                        stack.push(Walk::DataType(dt, next));
                    }
                    if let Some(assign) = &d.assignment {
                        match assign {
                            DeclareAssignment::Expr(e)
                            | DeclareAssignment::Default(e)
                            | DeclareAssignment::DuckAssignment(e)
                            | DeclareAssignment::For(e)
                            | DeclareAssignment::MsSqlAssignment(e) => stack.push(Walk::Expr(e, next)),
                        }
                    }
                    if let Some(q) = &d.for_query {
                        stack.push(Walk::Query(q, next));
                    }
                }
            }
            Statement::SetVariable { value, .. } => {
                for e in value {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::SetTimeZone { value, .. } => stack.push(Walk::Expr(value, next)),
            Statement::ShowFunctions { filter }
            | Statement::ShowStatus { filter, .. }
            | Statement::ShowVariables { filter, .. }
            | Statement::ShowCollation { filter } => {
                if let Some(f) = filter {
                    walk_push_show_filter(f, next, stack);
                }
            }
            Statement::ShowColumns { show_options, .. }
            | Statement::ShowDatabases { show_options, .. }
            | Statement::ShowSchemas { show_options, .. }
            | Statement::ShowTables { show_options, .. }
            | Statement::ShowViews { show_options, .. } => {
                walk_push_show_options(show_options, next, stack);
            }
            Statement::CreateFunction(cf) => {
                if let Some(args) = &cf.args {
                    for arg in args {
                        stack.push(Walk::DataType(&arg.data_type, next));
                        if let Some(e) = &arg.default_expr {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                }
                if let Some(rt) = &cf.return_type {
                    stack.push(Walk::DataType(rt, next));
                }
                if let Some(body) = &cf.function_body {
                    match body {
                        CreateFunctionBody::AsBeforeOptions(e)
                        | CreateFunctionBody::AsAfterOptions(e)
                        | CreateFunctionBody::Return(e) => stack.push(Walk::Expr(e, next)),
                    }
                }
                if let Some(opts) = &cf.options {
                    for opt in opts {
                        walk_push_sql_option(opt, next, stack);
                    }
                }
            }
            Statement::CreateTrigger {
                condition, exec_body, ..
            } => {
                if let Some(e) = condition {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(args) = &exec_body.func_desc.args {
                    for arg in args {
                        stack.push(Walk::DataType(&arg.data_type, next));
                        if let Some(e) = &arg.default_expr {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                }
            }
            Statement::CreateProcedure { params, body, .. } => {
                if let Some(ps) = params {
                    for p in ps {
                        stack.push(Walk::DataType(&p.data_type, next));
                    }
                }
                for s in body {
                    stack.push(Walk::Stmt(s, next));
                }
            }
            Statement::CreateMacro { args, definition, .. } => {
                if let Some(as_) = args {
                    for a in as_ {
                        if let Some(e) = &a.default_expr {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                }
                match definition {
                    MacroDefinition::Expr(e) => stack.push(Walk::Expr(e, next)),
                    MacroDefinition::Table(q) => stack.push(Walk::Query(q, next)),
                }
            }
            Statement::Assert { condition, message } => {
                stack.push(Walk::Expr(condition, next));
                if let Some(m) = message {
                    stack.push(Walk::Expr(m, next));
                }
            }
            Statement::Execute { parameters, using, .. } => {
                for e in parameters {
                    stack.push(Walk::Expr(e, next));
                }
                for e in using {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::Prepare {
                data_types, statement, ..
            } => {
                for dt in data_types {
                    stack.push(Walk::DataType(dt, next));
                }
                stack.push(Walk::Stmt(statement, next));
            }
            Statement::Explain { statement, options, .. } => {
                stack.push(Walk::Stmt(statement, next));
                if let Some(opts) = options {
                    for opt in opts {
                        if let Some(arg) = &opt.arg {
                            stack.push(Walk::Expr(arg, next));
                        }
                    }
                }
            }
            Statement::Merge {
                table,
                source,
                on,
                clauses,
                ..
            } => {
                stack.push(Walk::TableFactor(table, next));
                stack.push(Walk::TableFactor(source, next));
                stack.push(Walk::Expr(on, next));
                for clause in clauses {
                    if let Some(pred) = &clause.predicate {
                        stack.push(Walk::Expr(pred, next));
                    }
                    match &clause.action {
                        MergeAction::Update { assignments } => walk_push_assignments(assignments, next, stack),
                        MergeAction::Insert(ins) => {
                            if let MergeInsertKind::Values(vals) = &ins.kind {
                                for row in &vals.rows {
                                    for e in row {
                                        stack.push(Walk::Expr(e, next));
                                    }
                                }
                            }
                        }
                        MergeAction::Delete => {}
                    }
                }
            }
            Statement::Cache { options, query, .. } => {
                for opt in options {
                    walk_push_sql_option(opt, next, stack);
                }
                if let Some(q) = query {
                    stack.push(Walk::Query(q, next));
                }
            }
            Statement::CreateSequence {
                data_type,
                sequence_options,
                ..
            } => {
                if let Some(dt) = data_type {
                    stack.push(Walk::DataType(dt, next));
                }
                walk_push_sequence_options(sequence_options, next, stack);
            }
            Statement::CreateType { representation, .. } => {
                if let sqlparser::ast::UserDefinedTypeRepresentation::Composite { attributes } = representation {
                    for attr in attributes {
                        stack.push(Walk::DataType(&attr.data_type, next));
                    }
                }
            }
            Statement::Unload { query, with, .. } => {
                stack.push(Walk::Query(query, next));
                for opt in with {
                    walk_push_sql_option(opt, next, stack);
                }
            }
            Statement::OptimizeTable {
                partition, deduplicate, ..
            } => {
                if let Some(p) = partition {
                    walk_push_partition(p, next, stack);
                }
                if let Some(Deduplicate::ByExpression(e)) = deduplicate {
                    stack.push(Walk::Expr(e, next));
                }
            }
            Statement::Msck { .. }
            | Statement::Install { .. }
            | Statement::Load { .. }
            | Statement::CopyIntoSnowflake { .. }
            | Statement::Close { .. }
            | Statement::CreateVirtualTable { .. }
            | Statement::CreateSecret { .. }
            | Statement::AlterIndex { .. }
            | Statement::AttachDuckDBDatabase { .. }
            | Statement::DetachDuckDBDatabase { .. }
            | Statement::Drop { .. }
            | Statement::DropSecret { .. }
            | Statement::DropPolicy { .. }
            | Statement::CreateExtension { .. }
            | Statement::Fetch { .. }
            | Statement::Flush { .. }
            | Statement::Discard { .. }
            | Statement::SetRole { .. }
            | Statement::SetNames { .. }
            | Statement::SetNamesDefault {}
            | Statement::ShowVariable { .. }
            | Statement::ShowCreate { .. }
            | Statement::Use(_)
            | Statement::StartTransaction { .. }
            | Statement::SetTransaction { .. }
            | Statement::Comment { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::CreateSchema { .. }
            | Statement::CreateDatabase { .. }
            | Statement::DropTrigger { .. }
            | Statement::CreateStage { .. }
            | Statement::Grant { .. }
            | Statement::Revoke { .. }
            | Statement::Deallocate { .. }
            | Statement::Kill { .. }
            | Statement::ExplainTable { .. }
            | Statement::Savepoint { .. }
            | Statement::ReleaseSavepoint { .. }
            | Statement::UNCache { .. }
            | Statement::Pragma { .. }
            | Statement::LockTables { .. }
            | Statement::UnlockTables
            | Statement::LISTEN { .. }
            | Statement::UNLISTEN { .. }
            | Statement::NOTIFY { .. } => {}
        }
    }

    fn walk_push_table_factor<'a>(tf: &'a TableFactor, depth: usize, stack: &mut Vec<Walk<'a>>) {
        let next = depth + 1;
        match tf {
            TableFactor::Table {
                args,
                with_hints,
                version,
                json_path,
                ..
            } => {
                if let Some(tfa) = args {
                    for arg in &tfa.args {
                        walk_push_fn_arg(arg, next, stack);
                    }
                }
                for e in with_hints {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(TableVersion::ForSystemTimeAsOf(e)) = version {
                    stack.push(Walk::Expr(e, next));
                }
                if let Some(jp) = json_path {
                    walk_push_json_path(jp, next, stack);
                }
            }
            TableFactor::Derived { subquery, .. } => stack.push(Walk::Query(subquery, next)),
            TableFactor::TableFunction { expr, .. } => stack.push(Walk::Expr(expr, next)),
            TableFactor::Function { args, .. } => {
                for arg in args {
                    walk_push_fn_arg(arg, next, stack);
                }
            }
            TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    stack.push(Walk::Expr(e, next));
                }
            }
            TableFactor::JsonTable { json_expr, columns, .. } => {
                stack.push(Walk::Expr(json_expr, next));
                for c in columns {
                    stack.push(Walk::JsonTableCol(c, next));
                }
            }
            TableFactor::OpenJsonTable { json_expr, columns, .. } => {
                stack.push(Walk::Expr(json_expr, next));
                for c in columns {
                    stack.push(Walk::DataType(&c.r#type, next));
                }
            }
            TableFactor::NestedJoin { table_with_joins, .. } => {
                stack.push(Walk::TableWithJoins(table_with_joins, next));
            }
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_source,
                default_on_null,
                ..
            } => {
                stack.push(Walk::TableFactor(table, next));
                for af in aggregate_functions {
                    stack.push(Walk::Expr(&af.expr, next));
                }
                match value_source {
                    PivotValueSource::List(items) => {
                        for item in items {
                            stack.push(Walk::Expr(&item.expr, next));
                        }
                    }
                    PivotValueSource::Any(obs) => {
                        for ob in obs {
                            walk_push_order_by_expr(ob, next, stack);
                        }
                    }
                    PivotValueSource::Subquery(q) => stack.push(Walk::Query(q, next)),
                }
                if let Some(d) = default_on_null {
                    stack.push(Walk::Expr(d, next));
                }
            }
            TableFactor::Unpivot { table, .. } => stack.push(Walk::TableFactor(table, next)),
            TableFactor::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                pattern,
                symbols,
                ..
            } => {
                stack.push(Walk::TableFactor(table, next));
                for e in partition_by {
                    stack.push(Walk::Expr(e, next));
                }
                for ob in order_by {
                    walk_push_order_by_expr(ob, next, stack);
                }
                for m in measures {
                    stack.push(Walk::Expr(&m.expr, next));
                }
                stack.push(Walk::MatchPattern(pattern, next));
                for sym in symbols {
                    stack.push(Walk::Expr(&sym.definition, next));
                }
            }
        }
    }

    fn walk_push_expr<'a>(expr: &'a Expr, depth: usize, stack: &mut Vec<Walk<'a>>) {
        let next = depth + 1;
        match expr {
            Expr::Identifier(_)
            | Expr::CompoundIdentifier(_)
            | Expr::Value(_)
            | Expr::IntroducedString { .. }
            | Expr::MatchAgainst { .. }
            | Expr::Wildcard(_)
            | Expr::QualifiedWildcard(_, _) => {}
            Expr::TypedString { data_type, .. } => stack.push(Walk::DataType(data_type, next)),
            Expr::JsonAccess { value, path } => {
                stack.push(Walk::Expr(value, next));
                walk_push_json_path(path, next, stack);
            }
            Expr::CompositeAccess { expr: inner, .. }
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner)
            | Expr::UnaryOp { expr: inner, .. }
            | Expr::Extract { expr: inner, .. }
            | Expr::Ceil { expr: inner, .. }
            | Expr::Floor { expr: inner, .. }
            | Expr::Collate { expr: inner, .. }
            | Expr::Nested(inner)
            | Expr::Named { expr: inner, .. }
            | Expr::OuterJoin(inner)
            | Expr::Prior(inner) => stack.push(Walk::Expr(inner, next)),
            Expr::Cast {
                expr: inner, data_type, ..
            } => {
                stack.push(Walk::Expr(inner, next));
                stack.push(Walk::DataType(data_type, next));
            }
            Expr::Convert {
                expr: inner,
                data_type,
                styles,
                ..
            } => {
                stack.push(Walk::Expr(inner, next));
                if let Some(dt) = data_type {
                    stack.push(Walk::DataType(dt, next));
                }
                for s in styles {
                    stack.push(Walk::Expr(s, next));
                }
            }
            Expr::IsDistinctFrom(l, r)
            | Expr::IsNotDistinctFrom(l, r)
            | Expr::BinaryOp { left: l, right: r, .. }
            | Expr::AnyOp { left: l, right: r, .. }
            | Expr::AllOp { left: l, right: r, .. }
            | Expr::AtTimeZone {
                timestamp: l,
                time_zone: r,
            }
            | Expr::Position { expr: l, r#in: r }
            | Expr::InUnnest {
                expr: l,
                array_expr: r,
                ..
            }
            | Expr::Like {
                expr: l, pattern: r, ..
            }
            | Expr::ILike {
                expr: l, pattern: r, ..
            }
            | Expr::SimilarTo {
                expr: l, pattern: r, ..
            }
            | Expr::RLike {
                expr: l, pattern: r, ..
            } => {
                stack.push(Walk::Expr(r, next));
                stack.push(Walk::Expr(l, next));
            }
            Expr::InList { expr: e, list, .. } => {
                stack.push(Walk::Expr(e, next));
                for item in list {
                    stack.push(Walk::Expr(item, next));
                }
            }
            Expr::InSubquery { expr: e, subquery, .. } => {
                stack.push(Walk::Expr(e, next));
                stack.push(Walk::Query(subquery, next));
            }
            Expr::Between {
                expr: e, low, high, ..
            } => {
                stack.push(Walk::Expr(e, next));
                stack.push(Walk::Expr(low, next));
                stack.push(Walk::Expr(high, next));
            }
            Expr::Substring {
                expr: e,
                substring_from,
                substring_for,
                ..
            } => {
                stack.push(Walk::Expr(e, next));
                if let Some(f) = substring_from {
                    stack.push(Walk::Expr(f, next));
                }
                if let Some(f) = substring_for {
                    stack.push(Walk::Expr(f, next));
                }
            }
            Expr::Trim {
                expr: e,
                trim_what,
                trim_characters,
                ..
            } => {
                stack.push(Walk::Expr(e, next));
                if let Some(w) = trim_what {
                    stack.push(Walk::Expr(w, next));
                }
                if let Some(chars) = trim_characters {
                    for c in chars {
                        stack.push(Walk::Expr(c, next));
                    }
                }
            }
            Expr::Overlay {
                expr: e,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                stack.push(Walk::Expr(e, next));
                stack.push(Walk::Expr(overlay_what, next));
                stack.push(Walk::Expr(overlay_from, next));
                if let Some(f) = overlay_for {
                    stack.push(Walk::Expr(f, next));
                }
            }
            Expr::MapAccess { column, keys } => {
                stack.push(Walk::Expr(column, next));
                for MapAccessKey { key, .. } in keys {
                    stack.push(Walk::Expr(key, next));
                }
            }
            Expr::Function(func) => walk_push_function(func, next, stack),
            Expr::Method(m) => {
                stack.push(Walk::Expr(&m.expr, next));
                for func in &m.method_chain {
                    walk_push_function(func, next, stack);
                }
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                if let Some(op) = operand {
                    stack.push(Walk::Expr(op, next));
                }
                for c in conditions {
                    stack.push(Walk::Expr(c, next));
                }
                for r in results {
                    stack.push(Walk::Expr(r, next));
                }
                if let Some(el) = else_result {
                    stack.push(Walk::Expr(el, next));
                }
            }
            Expr::Exists { subquery, .. } | Expr::Subquery(subquery) => stack.push(Walk::Query(subquery, next)),
            Expr::GroupingSets(groups) | Expr::Cube(groups) | Expr::Rollup(groups) => {
                for g in groups {
                    for item in g {
                        stack.push(Walk::Expr(item, next));
                    }
                }
            }
            Expr::Tuple(items) => {
                for item in items {
                    stack.push(Walk::Expr(item, next));
                }
            }
            Expr::Struct { values, fields } => {
                for item in values {
                    stack.push(Walk::Expr(item, next));
                }
                for f in fields {
                    stack.push(Walk::DataType(&f.field_type, next));
                }
            }
            Expr::Dictionary(fields) => {
                for f in fields {
                    stack.push(Walk::Expr(&f.value, next));
                }
            }
            Expr::Map(map) => {
                for e in &map.entries {
                    stack.push(Walk::Expr(&e.key, next));
                    stack.push(Walk::Expr(&e.value, next));
                }
            }
            Expr::Subscript { expr: inner, subscript } => {
                stack.push(Walk::Expr(inner, next));
                match subscript.as_ref() {
                    Subscript::Index { index } => stack.push(Walk::Expr(index, next)),
                    Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => {
                        if let Some(b) = lower_bound {
                            stack.push(Walk::Expr(b, next));
                        }
                        if let Some(b) = upper_bound {
                            stack.push(Walk::Expr(b, next));
                        }
                        if let Some(b) = stride {
                            stack.push(Walk::Expr(b, next));
                        }
                    }
                }
            }
            Expr::Array(arr) => {
                for item in &arr.elem {
                    stack.push(Walk::Expr(item, next));
                }
            }
            Expr::Interval(iv) => stack.push(Walk::Expr(&iv.value, next)),
            Expr::Lambda(lam) => stack.push(Walk::Expr(&lam.body, next)),
        }
    }

    fn walk_push_data_type<'a>(dt: &'a DataType, depth: usize, stack: &mut Vec<Walk<'a>>) {
        let next = depth + 1;
        match dt {
            DataType::Array(arr) => match arr {
                ArrayElemTypeDef::None => {}
                ArrayElemTypeDef::AngleBracket(inner)
                | ArrayElemTypeDef::SquareBracket(inner, _)
                | ArrayElemTypeDef::Parenthesis(inner) => stack.push(Walk::DataType(inner, next)),
            },
            DataType::Map(k, v) => {
                stack.push(Walk::DataType(k, next));
                stack.push(Walk::DataType(v, next));
            }
            DataType::Nullable(inner) | DataType::LowCardinality(inner) => stack.push(Walk::DataType(inner, next)),
            DataType::Tuple(fields) | DataType::Struct(fields, _) => {
                for f in fields {
                    stack.push(Walk::DataType(&f.field_type, next));
                }
            }
            DataType::Union(fields) => {
                for f in fields {
                    stack.push(Walk::DataType(&f.field_type, next));
                }
            }
            DataType::Nested(cols) => {
                for col in cols {
                    walk_push_column_def(col, next, stack);
                }
            }
            DataType::Enum(members, _) => {
                for m in members {
                    if let EnumMember::NamedValue(_, e) = m {
                        stack.push(Walk::Expr(e, next));
                    }
                }
            }
            DataType::Character(_)
            | DataType::Char(_)
            | DataType::CharacterVarying(_)
            | DataType::CharVarying(_)
            | DataType::Varchar(_)
            | DataType::Nvarchar(_)
            | DataType::Uuid
            | DataType::CharacterLargeObject(_)
            | DataType::CharLargeObject(_)
            | DataType::Clob(_)
            | DataType::Binary(_)
            | DataType::Varbinary(_)
            | DataType::Blob(_)
            | DataType::TinyBlob
            | DataType::MediumBlob
            | DataType::LongBlob
            | DataType::Bytes(_)
            | DataType::Numeric(_)
            | DataType::Decimal(_)
            | DataType::BigNumeric(_)
            | DataType::BigDecimal(_)
            | DataType::Dec(_)
            | DataType::Float(_)
            | DataType::TinyInt(_)
            | DataType::UnsignedTinyInt(_)
            | DataType::Int2(_)
            | DataType::UnsignedInt2(_)
            | DataType::SmallInt(_)
            | DataType::UnsignedSmallInt(_)
            | DataType::MediumInt(_)
            | DataType::UnsignedMediumInt(_)
            | DataType::Int(_)
            | DataType::Int4(_)
            | DataType::Int8(_)
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Int128
            | DataType::Int256
            | DataType::Integer(_)
            | DataType::UnsignedInt(_)
            | DataType::UnsignedInt4(_)
            | DataType::UnsignedInteger(_)
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::UInt128
            | DataType::UInt256
            | DataType::BigInt(_)
            | DataType::UnsignedBigInt(_)
            | DataType::UnsignedInt8(_)
            | DataType::Float4
            | DataType::Float32
            | DataType::Float64
            | DataType::Real
            | DataType::Float8
            | DataType::Double
            | DataType::DoublePrecision
            | DataType::Bool
            | DataType::Boolean
            | DataType::Date
            | DataType::Date32
            | DataType::Time(_, _)
            | DataType::Datetime(_)
            | DataType::Datetime64(_, _)
            | DataType::Timestamp(_, _)
            | DataType::Interval
            | DataType::JSON
            | DataType::JSONB
            | DataType::Regclass
            | DataType::Text
            | DataType::TinyText
            | DataType::MediumText
            | DataType::LongText
            | DataType::String(_)
            | DataType::FixedString(_)
            | DataType::Bytea
            | DataType::Bit(_)
            | DataType::BitVarying(_)
            | DataType::Custom(_, _)
            | DataType::Set(_)
            | DataType::Unspecified
            | DataType::Trigger => {}
        }
    }

    const MAX_AST_JOIN_OPS: usize = 64;
    const MAX_AST_SET_OPS: usize = 64;
    const MAX_AST_PLAN_OPS: usize = 96;

    fn record_plan_ops(
        total_joins: &mut usize,
        total_set_ops: &mut usize,
        add_joins: usize,
        add_set_ops: usize,
    ) -> Result<()> {
        *total_joins = total_joins.saturating_add(add_joins);
        *total_set_ops = total_set_ops.saturating_add(add_set_ops);
        if *total_joins > MAX_AST_JOIN_OPS
            || *total_set_ops > MAX_AST_SET_OPS
            || total_joins.saturating_add(*total_set_ops) > MAX_AST_PLAN_OPS
        {
            return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
        }
        Ok(())
    }

    fn walk_depth(mut stack: Vec<Walk<'_>>) -> Result<()> {
        let mut total_joins = 0usize;
        let mut total_set_ops = 0usize;
        while let Some(item) = stack.pop() {
            match item {
                Walk::Stmt(stmt, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    if let Statement::Delete(del) = stmt {
                        let from_len = match &del.from {
                            FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list) => list.len(),
                        };
                        let using_len = del.using.as_ref().map_or(0, Vec::len);
                        let extra_joins = from_len.saturating_sub(1).saturating_add(using_len);
                        record_plan_ops(&mut total_joins, &mut total_set_ops, extra_joins, 0)?;
                    }
                    walk_push_stmt(stmt, depth, &mut stack);
                }
                Walk::TableWithJoins(twj, depth) => {
                    record_plan_ops(&mut total_joins, &mut total_set_ops, twj.joins.len(), 0)?;
                    if depth.saturating_add(twj.joins.len()) > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    let next = depth + 1;
                    stack.push(Walk::TableFactor(&twj.relation, next));
                    for (idx, join) in twj.joins.iter().enumerate() {
                        let join_depth = next.saturating_add(idx);
                        stack.push(Walk::TableFactor(&join.relation, join_depth));
                        match &join.join_operator {
                            JoinOperator::Inner(c)
                            | JoinOperator::LeftOuter(c)
                            | JoinOperator::RightOuter(c)
                            | JoinOperator::FullOuter(c)
                            | JoinOperator::Semi(c)
                            | JoinOperator::LeftSemi(c)
                            | JoinOperator::RightSemi(c)
                            | JoinOperator::Anti(c)
                            | JoinOperator::LeftAnti(c)
                            | JoinOperator::RightAnti(c) => {
                                if let JoinConstraint::On(e) = c {
                                    stack.push(Walk::Expr(e, join_depth));
                                }
                            }
                            JoinOperator::AsOf {
                                match_condition,
                                constraint,
                            } => {
                                stack.push(Walk::Expr(match_condition, join_depth));
                                if let JoinConstraint::On(e) = constraint {
                                    stack.push(Walk::Expr(e, join_depth));
                                }
                            }
                            JoinOperator::CrossJoin | JoinOperator::CrossApply | JoinOperator::OuterApply => {}
                        }
                    }
                }
                Walk::TableFactor(tf, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    walk_push_table_factor(tf, depth, &mut stack);
                }
                Walk::Query(q, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    let next = depth + 1;
                    if let Some(with) = &q.with {
                        for cte in &with.cte_tables {
                            stack.push(Walk::Query(&cte.query, next));
                        }
                    }
                    stack.push(Walk::Set(&q.body, depth));
                    if let Some(ob) = &q.order_by {
                        for expr in &ob.exprs {
                            walk_push_order_by_expr(expr, next, &mut stack);
                        }
                        if let Some(interp) = &ob.interpolate {
                            if let Some(ies) = &interp.exprs {
                                for ie in ies {
                                    if let Some(e) = &ie.expr {
                                        stack.push(Walk::Expr(e, next));
                                    }
                                }
                            }
                        }
                    }
                    if let Some(lim) = &q.limit {
                        stack.push(Walk::Expr(lim, next));
                    }
                    for e in &q.limit_by {
                        stack.push(Walk::Expr(e, next));
                    }
                    if let Some(off) = &q.offset {
                        stack.push(Walk::Expr(&off.value, next));
                    }
                    if let Some(fetch) = &q.fetch {
                        if let Some(qty) = &fetch.quantity {
                            stack.push(Walk::Expr(qty, next));
                        }
                    }
                }
                Walk::Set(set_expr, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    match set_expr {
                        SetExpr::Select(sel) => stack.push(Walk::Select(sel, depth)),
                        SetExpr::Query(q) => stack.push(Walk::Query(q, depth + 1)),
                        SetExpr::SetOperation { left, right, .. } => {
                            record_plan_ops(&mut total_joins, &mut total_set_ops, 0, 1)?;
                            stack.push(Walk::Set(left, depth + 1));
                            stack.push(Walk::Set(right, depth + 1));
                        }
                        SetExpr::Values(vals) => {
                            for row in &vals.rows {
                                for e in row {
                                    stack.push(Walk::Expr(e, depth + 1));
                                }
                            }
                        }
                        SetExpr::Insert(s) | SetExpr::Update(s) => stack.push(Walk::Stmt(s, depth + 1)),
                        SetExpr::Table(_) => {}
                    }
                }
                Walk::Select(sel, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    record_plan_ops(
                        &mut total_joins,
                        &mut total_set_ops,
                        sel.from.len().saturating_sub(1),
                        0,
                    )?;
                    let from_and_joins = sel
                        .from
                        .len()
                        .saturating_add(sel.from.iter().map(|t| t.joins.len()).sum());
                    if depth.saturating_add(from_and_joins) > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    let next = depth + 1;
                    if let Some(Distinct::On(es)) = &sel.distinct {
                        for e in es {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                    if let Some(top) = &sel.top {
                        if let Some(TopQuantity::Expr(e)) = &top.quantity {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                    for item in &sel.projection {
                        walk_push_select_item(item, next, &mut stack);
                    }
                    for (idx, tbl) in sel.from.iter().enumerate() {
                        stack.push(Walk::TableWithJoins(tbl, depth.saturating_add(idx)));
                    }
                    for lv in &sel.lateral_views {
                        stack.push(Walk::Expr(&lv.lateral_view, next));
                    }
                    if let Some(e) = &sel.prewhere {
                        stack.push(Walk::Expr(e, next));
                    }
                    if let Some(e) = &sel.selection {
                        stack.push(Walk::Expr(e, next));
                    }
                    if let GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                        for e in exprs {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                    for e in &sel.cluster_by {
                        stack.push(Walk::Expr(e, next));
                    }
                    for e in &sel.distribute_by {
                        stack.push(Walk::Expr(e, next));
                    }
                    for e in &sel.sort_by {
                        stack.push(Walk::Expr(e, next));
                    }
                    if let Some(e) = &sel.having {
                        stack.push(Walk::Expr(e, next));
                    }
                    for nw in &sel.named_window {
                        if let NamedWindowExpr::WindowSpec(spec) = &nw.1 {
                            walk_push_window_spec(spec, next, &mut stack);
                        }
                    }
                    if let Some(e) = &sel.qualify {
                        stack.push(Walk::Expr(e, next));
                    }
                    if let Some(cb) = &sel.connect_by {
                        stack.push(Walk::Expr(&cb.condition, next));
                        for e in &cb.relationships {
                            stack.push(Walk::Expr(e, next));
                        }
                    }
                }
                Walk::Expr(expr, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    walk_push_expr(expr, depth, &mut stack);
                }
                Walk::DataType(dt, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    walk_push_data_type(dt, depth, &mut stack);
                }
                Walk::MatchPattern(pat, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    let next = depth + 1;
                    match pat {
                        MatchRecognizePattern::Group(inner) | MatchRecognizePattern::Repetition(inner, _) => {
                            stack.push(Walk::MatchPattern(inner, next));
                        }
                        MatchRecognizePattern::Concat(items) | MatchRecognizePattern::Alternation(items) => {
                            for p in items {
                                stack.push(Walk::MatchPattern(p, next));
                            }
                        }
                        MatchRecognizePattern::Symbol(_)
                        | MatchRecognizePattern::Exclude(_)
                        | MatchRecognizePattern::Permute(_) => {}
                    }
                }
                Walk::JsonTableCol(col, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(Error::sql_state("54001", "expression exceeds maximum nesting depth"));
                    }
                    let next = depth + 1;
                    match col {
                        JsonTableColumn::Named(named) => stack.push(Walk::DataType(&named.r#type, next)),
                        JsonTableColumn::Nested(nested) => {
                            for c in &nested.columns {
                                stack.push(Walk::JsonTableCol(c, next));
                            }
                        }
                        JsonTableColumn::ForOrdinality(_) => {}
                    }
                }
            }
        }
        Ok(())
    }

    pub fn check_statements_expr_depth(statements: &[Statement]) -> Result<()> {
        for stmt in statements {
            walk_depth(vec![Walk::Stmt(stmt, 0)])?;
        }
        Ok(())
    }

    pub fn check_expr_depth(expr: &Expr) -> Result<()> {
        walk_depth(vec![Walk::Expr(expr, 0)])
    }

    pub fn parse_sql_checked(
        dialect: &dyn sqlparser::dialect::Dialect,
        sql: &str,
    ) -> std::result::Result<Vec<Statement>, Error> {
        check_sql_lexical_depth(sql)?;
        let statements = SafeStatements(
            SqlParser::parse_sql(dialect, sql).map_err(|e| Error::sql_parse(format!("Failed to parse SQL: {e}")))?,
        );
        check_statements_expr_depth(&statements.0)?;
        Ok(statements.into_inner())
    }
}

pub(crate) use ast_guard::{
    SafeStatements, check_and_guard_statements, check_expr_depth, check_statements_expr_depth, iterative_drop_expr,
    iterative_drop_exprs, parse_sql_checked,
};
#[cfg(test)]
pub(crate) use ast_guard::iterative_drop_statements;

/// SQL parser
pub struct Parser {
    dialect: PgDialect,
}

/// Placeholder injected in place of an OMITTED referenced-column list on a
/// table-level `FOREIGN KEY (…) REFERENCES <table>` (GH#27). sqlparser 0.53's
/// table-constraint production makes the list `Mandatory` while PostgreSQL —
/// and sqlparser's own column-level production — allow it to be omitted, in
/// which case it binds to the referenced table's PRIMARY KEY.
///
/// The placeholder is erased by [`Parser::strip_fk_default_pk_sentinel`]
/// before the AST leaves [`Parser::parse`], so it can never reach the planner,
/// the catalog or an error message. Unquoted on purpose: the scrub also
/// requires `quote_style.is_none()`, and the rewrite DECLINES any input that
/// already contains this text, so a user identifier can never be mistaken for
/// it. Private: nothing outside this module may depend on it.
const FK_DEFAULT_PK_SENTINEL: &str = "__hdb_fk_ref_default_pk";

/// v07.3: the parts of an `ALTER TABLE|INDEX … ATTACH|DETACH PARTITION …`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionAttachDetach {
    /// `ALTER INDEX` rather than `ALTER TABLE`.
    pub is_index: bool,
    /// `IF EXISTS` was given.
    pub if_exists: bool,
    /// The parent name as written.
    pub parent: String,
    /// `DETACH` rather than `ATTACH`.
    pub detach: bool,
    /// The partition name as written.
    pub child: String,
}

/// Stage-0 partitioning: the pre-parse-captured shape of a
/// `CREATE TABLE child PARTITION OF parent { FOR VALUES … | DEFAULT } …`
/// child-table declaration. sqlparser 0.53 has no `PARTITION OF` grammar, so
/// the statement is rewritten to a plain `CREATE TABLE child ()`
/// ([`Parser::preprocess_partition_of`]) and this spec threads the parent
/// reference to the planner (the first layer with catalog access), which
/// clones the parent's columns onto the child.
///
/// `child` / `parent` are the raw name substrings exactly as written (possibly
/// schema-qualified / quoted); `bound` is the verbatim bound text
/// (`FOR VALUES …` or `DEFAULT`) — recorded, never interpreted, at Stage 0.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PartitionOfSpec {
    /// `IF NOT EXISTS` was present on the child `CREATE TABLE`.
    pub if_not_exists: bool,
    /// Raw child table name (possibly schema-qualified / quoted).
    pub child: String,
    /// Raw parent table name (possibly schema-qualified / quoted).
    pub parent: String,
    /// Verbatim bound text (`FOR VALUES …` or `DEFAULT`), stored not interpreted.
    pub bound: String,
}

/// The pre-parse-captured shape of a PostgreSQL `CREATE SCHEMA <name>
/// [element …]` statement that carries one or more embedded schema elements
/// (`CREATE SCHEMA foo CREATE TABLE … CREATE TABLE …`). sqlparser 0.53 has NO
/// grammar for embedded schema elements — `Statement::CreateSchema` holds only
/// `schema_name` + `if_not_exists`, and `parse_create_schema` returns
/// unconditionally after the name/AUTHORIZATION — so the multi-element form is
/// split, here, into the bare `CREATE SCHEMA` plus N standalone element
/// statements, which the executor then runs atomically inside the new schema's
/// implicit `search_path` (see
/// `EmbeddedDatabase::execute_create_schema_with_elements`).
///
/// Only recognized when the trailing content after the schema name begins with a
/// top-level `CREATE` keyword; the BARE form (`CREATE SCHEMA foo` /
/// `CREATE SCHEMA foo AUTHORIZATION bob`, no elements) yields `None` from
/// [`Parser::try_split_create_schema_elements`] and is left entirely to the
/// existing sqlparser path.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CreateSchemaElementsSpec {
    /// The schema name (surrounding double-quotes stripped), used both as the
    /// forced single-entry `search_path` while the elements run and to
    /// reconstruct the bare `CREATE SCHEMA` / compensating `DROP SCHEMA`.
    pub schema_name: String,
    /// `IF NOT EXISTS` was present on the `CREATE SCHEMA`.
    pub if_not_exists: bool,
    /// Each embedded element as a standalone, valid SQL statement string, e.g.
    /// `"CREATE TABLE tbl1(f1 int PRIMARY KEY) PARTITION BY RANGE(f1)"`.
    pub elements: Vec<String>,
}

impl Parser {
    /// Create a new parser
    pub fn new() -> Self {
        Self { dialect: PgDialect }
    }

    /// Normalize `FOR NO KEY UPDATE` -> `FOR UPDATE`, `FOR KEY SHARE` -> `FOR SHARE`,
    /// and `LOCK IN SHARE MODE` -> `FOR SHARE` outside string/quoted/dollar-quoted literals.
    fn preprocess_row_lock_clauses(sql: &str) -> String {
        let bytes = sql.as_bytes();
        let has_candidate = bytes
            .windows(3)
            .any(|w| w.eq_ignore_ascii_case(b"FOR") || w.eq_ignore_ascii_case(b"LOC"));
        if !has_candidate {
            return sql.to_string();
        }

        let len = bytes.len();
        let mut out = String::with_capacity(len);
        let mut i = 0usize;

        while let Some(&b) = bytes.get(i) {
            if b == b'\'' || b == b'"' {
                let quote = b;
                let start = i;
                i += 1;
                while let Some(&cb) = bytes.get(i) {
                    if cb == quote {
                        i += 1;
                        if bytes.get(i) == Some(&quote) {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                if let Some(seg) = sql.get(start..i) {
                    out.push_str(seg);
                }
                continue;
            }
            if b == b'$' {
                let mut tag_end = i + 1;
                while bytes
                    .get(tag_end)
                    .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_')
                {
                    tag_end += 1;
                }
                if bytes.get(tag_end) == Some(&b'$') {
                    if let Some(tag) = bytes.get(i..=tag_end) {
                        let start = i;
                        i = tag_end + 1;
                        while let Some(window) = bytes.get(i..i.saturating_add(tag.len())) {
                            if window == tag {
                                i += tag.len();
                                break;
                            }
                            i += 1;
                        }
                        if let Some(seg) = sql.get(start..i.min(len)) {
                            out.push_str(seg);
                        }
                        continue;
                    }
                }
            }

            let prev_is_ident = i > 0
                && bytes
                    .get(i - 1)
                    .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_');
            if !prev_is_ident {
                if let Some((consumed, replacement)) = bytes.get(i..).and_then(Self::match_row_lock_phrase) {
                    out.push_str(replacement);
                    i += consumed;
                    continue;
                }
            }

            if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
                out.push(ch);
                i += ch.len_utf8();
            } else {
                break;
            }
        }
        out
    }

    fn match_row_lock_phrase(rem: &[u8]) -> Option<(usize, &'static str)> {
        fn next_word(buf: &[u8], mut pos: usize) -> Option<(&[u8], usize)> {
            while buf.get(pos).is_some_and(u8::is_ascii_whitespace) {
                pos += 1;
            }
            let start = pos;
            while buf.get(pos).is_some_and(|&b| b.is_ascii_alphanumeric() || b == b'_') {
                pos += 1;
            }
            if pos > start {
                buf.get(start..pos).map(|s| (s, pos))
            } else {
                None
            }
        }

        let (w1, p1) = next_word(rem, 0)?;
        if rem.first().is_none_or(u8::is_ascii_whitespace) {
            return None;
        }
        if w1.eq_ignore_ascii_case(b"FOR") {
            let (w2, p2) = next_word(rem, p1)?;
            if w2.eq_ignore_ascii_case(b"NO") {
                let (w3, p3) = next_word(rem, p2)?;
                let (w4, p4) = next_word(rem, p3)?;
                if w3.eq_ignore_ascii_case(b"KEY") && w4.eq_ignore_ascii_case(b"UPDATE") {
                    return Some((p4, "FOR UPDATE"));
                }
            } else if w2.eq_ignore_ascii_case(b"KEY") {
                let (w3, p3) = next_word(rem, p2)?;
                if w3.eq_ignore_ascii_case(b"SHARE") {
                    return Some((p3, "FOR SHARE"));
                }
            }
        } else if w1.eq_ignore_ascii_case(b"LOCK") {
            let (w2, p2) = next_word(rem, p1)?;
            let (w3, p3) = next_word(rem, p2)?;
            let (w4, p4) = next_word(rem, p3)?;
            if w2.eq_ignore_ascii_case(b"IN") && w3.eq_ignore_ascii_case(b"SHARE") && w4.eq_ignore_ascii_case(b"MODE") {
                return Some((p4, "FOR SHARE"));
            }
        }
        None
    }

    /// Preprocess SQL to handle Phase 3 time-travel syntax
    ///
    /// sqlparser doesn't support AS OF or VERSIONS BETWEEN syntax, so the
    /// clauses are removed (by token, never by substring) to allow parsing;
    /// the planner re-reads them from the original text.
    fn preprocess_time_travel_sql(&self, sql: &str) -> String {
        let clauses = crate::sql::TimeTravelParser::scan(sql);
        if clauses.is_empty() {
            return sql.to_string();
        }
        crate::sql::TimeTravelParser::strip_clauses(sql, &clauses)
    }

    /// Desugar Pipe SQL (`|>`, FROM-first) statements when top-level `|>` is present.
    ///
    /// Returns `Cow::Borrowed` untouched when no top-level `|>` exists (zero allocation
    /// for standard OLTP queries). Supports single and `;`-separated multi-statement SQL.
    fn preprocess_pipe_sql_if_needed(sql: &str) -> Result<std::borrow::Cow<'_, str>> {
        use std::borrow::Cow;
        if !sql.contains("|>") {
            return Ok(Cow::Borrowed(sql));
        }
        let col_lookup = |table_name: &str| -> Option<Vec<String>> {
            let engine = crate::sql::sequences::current_engine()?;
            let schema = engine.catalog().get_table_schema(table_name).ok()?;
            Some(schema.columns.iter().map(|c| c.name.clone()).collect())
        };

        let bytes = sql.as_bytes();
        let at = |idx: usize| bytes.get(idx).copied();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
        let mut ranges: Vec<(usize, usize)> = Vec::new();
        let mut stmt_start = 0usize;
        let mut paren_depth = 0usize;
        let mut i = 0usize;
        while let Some(b) = at(i) {
            match b {
                b'\'' => {
                    let escapes =
                        i >= 1 && matches!(at(i - 1), Some(b'e' | b'E')) && (i < 2 || !at(i - 2).is_some_and(is_ident));
                    let mut j = i + 1;
                    loop {
                        match at(j) {
                            None => break,
                            Some(b'\\') if escapes => j += 2,
                            Some(b'\'') if at(j + 1) == Some(b'\'') => j += 2,
                            Some(b'\'') => {
                                j += 1;
                                break;
                            }
                            Some(_) => j += 1,
                        }
                    }
                    i = j.min(bytes.len());
                }
                b'"' => {
                    i = bytes
                        .get(i + 1..)
                        .and_then(|rest| rest.iter().position(|&c| c == b'"'))
                        .map_or(bytes.len(), |p| i + 1 + p + 1);
                }
                b'$' if !(i >= 1 && at(i - 1).is_some_and(is_ident)) => {
                    let mut j = i + 1;
                    if at(j).is_some_and(|c| c.is_ascii_alphabetic() || c == b'_') {
                        while at(j).is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_') {
                            j += 1;
                        }
                    }
                    if at(j) == Some(b'$') {
                        let delim = bytes.get(i..=j).unwrap_or_default();
                        let body_start = j + 1;
                        i = bytes
                            .get(body_start..)
                            .and_then(|rest| rest.windows(delim.len()).position(|w| w == delim))
                            .map_or(bytes.len(), |p| body_start + p + delim.len());
                    } else {
                        i += 1;
                    }
                }
                b'(' => {
                    paren_depth += 1;
                    i += 1;
                }
                b')' => {
                    paren_depth = paren_depth.saturating_sub(1);
                    i += 1;
                }
                b';' if paren_depth == 0 => {
                    ranges.push((stmt_start, i));
                    stmt_start = i + 1;
                    i += 1;
                }
                _ => i += 1,
            }
        }
        if stmt_start < bytes.len() {
            ranges.push((stmt_start, bytes.len()));
        }

        let mut any_rewritten = false;
        let mut rendered_parts: Vec<Cow<'_, str>> = Vec::with_capacity(ranges.len());
        for (start, end) in ranges {
            let Some(seg) = sql.get(start..end) else {
                continue;
            };
            let trimmed = seg.trim();
            if trimmed.is_empty() {
                continue;
            }
            if crate::repl::pipe_syntax::looks_like_pipe_query(trimmed) {
                let desugared = crate::repl::pipe_syntax::desugar_pipe_query(trimmed, Some(&col_lookup))
                    .map_err(Error::sql_parse)?;
                rendered_parts.push(Cow::Owned(desugared));
                any_rewritten = true;
            } else {
                rendered_parts.push(Cow::Borrowed(trimmed));
            }
        }
        if !any_rewritten {
            return Ok(Cow::Borrowed(sql));
        }
        Ok(Cow::Owned(rendered_parts.join("; ")))
    }

    /// Strip SQL comments from input: line comments (`-- …`, the newline is
    /// kept) and block comments (`/* … */`, nested as in PostgreSQL, replaced by one
    /// space so tokens do not merge).
    ///
    /// v01.5: text inside a literal is data and is copied as is: `'…'` (with
    /// `''`), `"…"`, `E'…'` (a backslash escapes the next character) and
    /// PostgreSQL dollar quotes `$tag$ … $tag$`. A `$` that follows an
    /// identifier character (`a$$`) or is followed by a digit (`$1`) does not
    /// open a dollar quote. Text with no `--` and no `/*` is returned borrowed.
    pub(crate) fn strip_sql_comments(sql: &str) -> std::borrow::Cow<'_, str> {
        use std::borrow::Cow;
        if !sql.contains("--") && !sql.contains("/*") {
            return Cow::Borrowed(sql);
        }
        let bytes = sql.as_bytes();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
        let at = |i: usize| bytes.get(i).copied();
        let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while let Some(b) = at(i) {
            match b {
                b'\'' => {
                    // E'…' when the quote follows a lone e/E.
                    let escapes =
                        i >= 1 && matches!(at(i - 1), Some(b'e' | b'E')) && (i < 2 || !at(i - 2).is_some_and(is_ident));
                    let mut j = i + 1;
                    loop {
                        match at(j) {
                            None => break,
                            Some(b'\\') if escapes => j += 2,
                            Some(b'\'') if at(j + 1) == Some(b'\'') => j += 2,
                            Some(b'\'') => {
                                j += 1;
                                break;
                            }
                            Some(_) => j += 1,
                        }
                    }
                    let j = j.min(bytes.len());
                    out.extend_from_slice(bytes.get(i..j).unwrap_or_default());
                    i = j;
                }
                b'"' => {
                    let j = bytes
                        .get(i + 1..)
                        .and_then(|rest| rest.iter().position(|&c| c == b'"'))
                        .map_or(bytes.len(), |p| i + 1 + p + 1);
                    out.extend_from_slice(bytes.get(i..j).unwrap_or_default());
                    i = j;
                }
                b'$' if !(i >= 1 && at(i - 1).is_some_and(is_ident)) => {
                    // `$tag$` with tag empty or [A-Za-z_][A-Za-z0-9_]*.
                    let mut j = i + 1;
                    if at(j).is_some_and(|c| c.is_ascii_alphabetic() || c == b'_') {
                        while at(j).is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_') {
                            j += 1;
                        }
                    }
                    if at(j) == Some(b'$') {
                        let delim = bytes.get(i..=j).unwrap_or_default();
                        let body_start = j + 1;
                        let end = bytes
                            .get(body_start..)
                            .and_then(|rest| rest.windows(delim.len()).position(|w| w == delim))
                            .map_or(bytes.len(), |p| body_start + p + delim.len());
                        out.extend_from_slice(bytes.get(i..end).unwrap_or_default());
                        i = end;
                    } else {
                        out.push(b);
                        i += 1;
                    }
                }
                b'-' if at(i + 1) == Some(b'-') => {
                    while at(i).is_some_and(|c| c != b'\n') {
                        i += 1;
                    }
                    if at(i).is_some() {
                        out.push(b'\n');
                        i += 1;
                    }
                }
                b'/' if at(i + 1) == Some(b'*') => {
                    // Block comments nest, as in PostgreSQL.
                    i += 2;
                    let mut depth = 1usize;
                    while depth > 0 && at(i).is_some() {
                        if at(i) == Some(b'/') && at(i + 1) == Some(b'*') {
                            depth += 1;
                            i += 2;
                        } else if at(i) == Some(b'*') && at(i + 1) == Some(b'/') {
                            depth -= 1;
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    out.push(b' ');
                }
                _ => {
                    out.push(b);
                    i += 1;
                }
            }
        }
        // Every cut above is at an ASCII byte, so the result is valid UTF-8.
        match String::from_utf8(out) {
            Ok(text) => Cow::Owned(text),
            Err(_) => Cow::Borrowed(sql),
        }
    }

    /// The rewrites of a statement that come first: `USER` to `ROLE`,
    /// `DECIMAL`, `UNLOGGED`, row lock clauses and `IS JSON`.
    /// `code` is the statement as [`sql_scan::rewrite_code`] shows it.
    fn rewrite_statement_head(&self, code: &str) -> String {
        // HC4: `CREATE/ALTER/DROP USER` → `CREATE/ALTER/DROP ROLE`. sqlparser
        // 0.53 has no USER grammar in its CREATE/ALTER/DROP dispatch at all, so
        // the standard PostgreSQL spelling died at the parse stage
        // ("Expected: an object type after CREATE, found: USER") before the
        // planner ever saw it. PostgreSQL defines CREATE USER as CREATE ROLE …
        // LOGIN, which is exactly what this produces.
        let mut processed_sql = Self::preprocess_user_to_role(code.to_string());

        // Preprocess DECIMAL to NUMERIC for sqlparser compatibility
        processed_sql = Self::preprocess_decimal_to_numeric(&processed_sql);

        // Strip PostgreSQL `UNLOGGED` table modifier (`CREATE UNLOGGED TABLE ...` ->
        // `CREATE TABLE ...`) before CREATE TABLE preprocessors run so pgbench -i
        // and dump scripts parse cleanly while keeping ACID durability intact.
        if let std::borrow::Cow::Owned(rewritten) = Self::preprocess_strip_create_unlogged(&processed_sql) {
            processed_sql = rewritten;
        }

        // Normalize PostgreSQL `FOR NO KEY UPDATE` / `FOR KEY SHARE` and MySQL
        // `LOCK IN SHARE MODE` into `FOR UPDATE` / `FOR SHARE` for sqlparser 0.53.
        processed_sql = Self::preprocess_row_lock_clauses(&processed_sql);

        // Preprocess `<col> IS [NOT] JSON` (SQL:2016 / Oracle predicate) into a
        // `json_valid(col)` call. sqlparser 0.53 has no IS JSON support, so an
        // Oracle->HeliosDB migrate emitting `CHECK (mfa IS JSON)` otherwise
        // fails to parse before the planner is ever reached.
        processed_sql = Self::preprocess_is_json(&processed_sql);
        processed_sql
    }

    /// The rewrites of clauses the grammar does not have, and the index method
    /// of a `CREATE INDEX ... USING`, which is taken out of the text. `code` is
    /// the statement as [`sql_scan::rewrite_code`] shows it.
    fn rewrite_statement_clauses(code: &str) -> Result<(String, Option<String>)> {
        // Preprocess to remove SECURITY INVOKER / DEFINER (not supported by sqlparser)
        let mut processed_sql = Self::preprocess_remove_security_clause(code);

        // Preprocess to remove STORAGE clauses from column definitions (not supported by sqlparser)
        processed_sql = Self::preprocess_remove_storage_clauses(&processed_sql);

        // `GENERATED … AS IDENTITY (sequence name … INCREMENT BY … CACHE …)`: the
        // grammar reads the options in one order only and has no `SEQUENCE NAME`.
        if let std::borrow::Cow::Owned(rewritten) = crate::serial_columns::rewrite_identity_options(&processed_sql)? {
            processed_sql = rewritten;
        }

        // Preprocess CREATE INDEX USING clause for sqlparser compatibility
        let index_type_override = if Self::is_create_index_using(&processed_sql) {
            let (cleaned_sql, index_type) = Self::preprocess_create_index_using(&processed_sql);
            processed_sql = cleaned_sql;
            index_type
        } else {
            None
        };

        // Reorder CREATE SEQUENCE option clauses (PostgreSQL allows any order;
        // sqlparser requires INCREMENT before START, etc.).
        processed_sql = Self::preprocess_create_sequence_clause_order(&processed_sql);

        // Round-2 pgrust-corpus compat: strip the PostgreSQL
        // `INHERITS (parent[, …])` table-option clause off CREATE TABLE
        // (sqlparser 0.53 has no INHERITS grammar, so it fails at the parse
        // stage). Faithful parent column/constraint merge is out of scope for
        // this pass; stripping the clause lets the child table create with
        // its own explicitly-listed columns, the pragmatic compatibility win.
        processed_sql = Self::preprocess_strip_inherits(&processed_sql);
        let (stripped_dml_only, _) = Self::strip_dml_only_clause(&processed_sql);
        processed_sql = stripped_dml_only;

        // Move a TRAILING `CREATE MATERIALIZED VIEW … AS <query> WITH (opts)` clause
        // to the pre-`AS` position sqlparser reads. Without this the documented
        // spelling parses "successfully" with an EMPTY option list, because the
        // trailing clause is swallowed as an MSSQL table hint on the last table in
        // the query — which is how `WITH (auto_refresh = true)` came to mean nothing.
        processed_sql = Self::preprocess_mv_with_options(&processed_sql);

        // Strip a trailing `WITH [NO] DATA` off `CREATE TABLE … AS <query>`:
        // sqlparser 0.53 has no grammar for it, so the documented PostgreSQL
        // spelling is a hard parse error otherwise. The planner recovers the
        // intent from the ORIGINAL text (`extract_ctas_with_no_data`).
        let trimmed_end = processed_sql.trim();
        let bytes = trimmed_end.as_bytes();
        let b0 = bytes.first().map(u8::to_ascii_uppercase);
        let is_drop = crate::starts_with_icase(trimmed_end, "DROP");
        let may_wrap = bytes.starts_with(b"--")
            || bytes.starts_with(b"/*")
            || trimmed_end.strip_suffix(';').unwrap_or(trimmed_end).contains(';');
        if may_wrap || matches!(b0, Some(b'C')) {
            processed_sql = Self::preprocess_ctas_with_data(&processed_sql);
            if let std::borrow::Cow::Owned(rewritten) = Self::preprocess_create_database_with(&processed_sql) {
                processed_sql = rewritten;
            }
        }
        if may_wrap || matches!(b0, Some(b'C' | b'A')) {
            if let std::borrow::Cow::Owned(rewritten) = Self::preprocess_role_connection_limit(&processed_sql) {
                processed_sql = rewritten;
            }
            if let std::borrow::Cow::Owned(rewritten) = Self::preprocess_fk_match_clause(&processed_sql) {
                processed_sql = rewritten;
            }
        }
        if may_wrap || is_drop {
            if let std::borrow::Cow::Owned(rewritten) = Self::preprocess_drop_routine(&processed_sql) {
                processed_sql = rewritten;
            }
        }
        Ok((processed_sql, index_type_override))
    }

    /// Parse a SQL statement
    pub fn parse(&self, sql: &str) -> Result<Vec<Statement>> {
        // Strip SQL comments first
        let sql_no_comments = Self::strip_sql_comments(sql);

        // If the result is only whitespace (comment-only line), return empty vec
        if sql_no_comments.trim().is_empty() {
            return Ok(Vec::new());
        }

        check_sql_lexical_depth(&sql_no_comments)?;

        // Wire Pipe SQL (`|>`, FROM-first) across all frontends (`EmbeddedDatabase`, PG wire,
        // MySQL wire, REST). Fast byte check skips allocation for standard queries.
        let sql_pipe_expanded = Self::preprocess_pipe_sql_if_needed(&sql_no_comments)?;

        // SQLite-compat preprocessing: ?-placeholders, INSERT OR REPLACE/IGNORE,
        // INTEGER PRIMARY KEY AUTOINCREMENT, DATETIME('now'). Runs before any
        // other rewrite so downstream stages see canonical PostgreSQL syntax.
        // Trigger statements the grammar cannot take as written (literal
        // EXECUTE FUNCTION arguments, inline bodies, ALTER TRIGGER): see
        // `trigger_syntax`. First, so no later rewrite reads a trigger body.
        let sql_triggers = crate::sql::trigger_syntax::preprocess(&sql_pipe_expanded)?;
        // `SELECT FROM t` (no columns). A function's body reaches this point
        // when it runs, statement by statement.
        let sql_projected = sql_scan::fill_empty_projection(&sql_triggers);
        let sql_compat = crate::sql::sqlite_compat::translate(&sql_projected)?;
        // Strip time-travel clauses (`AS OF ...`, `VERSIONS BETWEEN ...`) before
        // `normalize_pg_tokens` so `TIMESTAMP '...'` operands (including after
        // `BETWEEN` and `AND`) are not rewritten to `CAST('...' AS timestamp)`.
        let sql_no_time_travel = self.preprocess_time_travel_sql(&sql_compat);
        let sql_pg_norm = crate::sql::pg_frontend::lexer_norm::normalize_pg_tokens(&sql_no_time_travel);

        // The rewrites below edit text. `rewrite_code` keeps what literals and
        // quoted names hold out of their sight, so none of them can change data.
        let mut processed_sql = sql_scan::rewrite_code(&sql_pg_norm, |code| self.rewrite_statement_head(code));
        if let std::borrow::Cow::Owned(rewritten) = super::json_sql_std::preprocess_sql_json_std(&processed_sql) {
            processed_sql = rewritten;
        }

        // Preprocess: strip a trailing comma sitting immediately before the
        // closing `)` of a CREATE TABLE column/constraint list. a2h's
        // Oracle->HeliosDB export emits `... , PRIMARY KEY (id), )`; sqlparser
        // 0.53 (like PostgreSQL) rejects the dangling comma. Scoped to CREATE
        // TABLE.
        if crate::starts_with_icase(processed_sql.trim_start(), "CREATE TABLE") {
            processed_sql = sql_scan::rewrite_code(&processed_sql, Self::preprocess_strip_trailing_commas);
        }

        // Preprocess SHOW CREATE PROCEDURE/FUNCTION, SHOW PROCEDURE/FUNCTION STATUS,
        // CREATE/ALTER/DROP EVENT refusal, and LATERAL fn(...) WITH ORDINALITY.
        if let std::borrow::Cow::Owned(rewritten) = super::procedural::routine_ddl::preprocess_sql(&processed_sql)? {
            processed_sql = rewritten;
        }

        // SECURITY DEFINER on ALTER FUNCTION/PROCEDURE remains refused; CREATE
        // FUNCTION/PROCEDURE handles SECURITY DEFINER via RoutineMeta.
        if crate::starts_with_icase(processed_sql.trim_start(), "ALTER") {
            crate::privileges::statement::refuse_security_definer(&processed_sql)?;
        }
        let mut index_type_override = None;
        let mut rewrite_err = None;
        processed_sql = sql_scan::rewrite_code(&processed_sql, |code| {
            match Self::rewrite_statement_clauses(code) {
                Ok((rewritten, index_type)) => {
                    index_type_override = index_type;
                    rewritten
                }
                Err(err) => {
                    rewrite_err = Some(err);
                    code.to_string()
                }
            }
        });
        if let Some(err) = rewrite_err {
            return Err(err);
        }

        // `FROM ONLY t` / `JOIN ONLY t`: the grammar reads `ONLY` as the table
        // and `t` as its alias. Take the `ONLY` out and mark the reference, so
        // the planner reads the named table without its partitions.
        if let Some(marked) = super::partition::rewrite_from_only(&processed_sql) {
            processed_sql = marked;
        }

        // Attempt the normal parse first. Only if it fails do we apply the
        // Stage-0 partitioning rewrites (strip a parent `PARTITION BY …` clause,
        // rewrite a child `PARTITION OF …` to an empty-column CREATE) or the
        // `DELETE … RETURNING` alias-slot rewrite, so currently-passing SQL is
        // byte-identically untouched — the strictly-additive guarantee: the
        // rewrite fires ONLY on SQL that fails to parse today. A rewrite that
        // still won't parse reports the ORIGINAL diagnostic, never a masked one.
        //
        // The candidates are disjoint by leading keyword (`CREATE TABLE` vs
        // `DELETE` vs `DROP INDEX`), so `or_else` chaining is order-independent;
        // it is written this way so each rewrite keeps its own single
        // responsibility and any future sibling only has to return `None` for
        // what it does not own. The one exception is the LAST link, the
        // omitted-referenced-column-list rewrite (GH#27): it shares `CREATE
        // TABLE` with the partition rewrite, which declines unless it sees
        // `PARTITION OF/BY`, so the pair is disjoint in practice; a statement
        // that needs BOTH reports the original diagnostic — fail closed, never
        // masked. That link is also the only one that injects a placeholder
        // into the text, so it is flagged and the placeholder is erased from
        // the AST right here, before anything outside `parse` can see it.
        check_sql_lexical_depth(&processed_sql)?;

        #[cfg(feature = "pg18-parser")]
        if super::pg_frontend::ddl::is_eager_pg_ddl(&processed_sql) {
            if let Some(statements) = super::pg_frontend::ddl::try_parse_pg_ddl(&processed_sql)? {
                return check_and_guard_statements(statements);
            }
        }

        // Work around sqlparser-0.53's PostgreSqlDialect `?` tokenizer bug
        // (consume_and_return eats the trailing `-`/`#`/`|` of `?-`, `?#`, `?||`).
        #[cfg(feature = "pg18-parser")]
        let processed_sql =
            if processed_sql.contains("?-") || processed_sql.contains("?#") || processed_sql.contains("?||") {
                super::pg_frontend::pratt::rewrite_pg_syntax_for_compat(&processed_sql).unwrap_or(processed_sql)
            } else {
                processed_sql
            };

        let mut statements = match super::stmt_depth::parse_sql(&self.dialect, &processed_sql) {
            Ok(statements) => {
                if let Some(rewritten) = Self::rewrite_misbound_delete_returning(&processed_sql, &statements) {
                    match super::stmt_depth::parse_sql(&self.dialect, &rewritten) {
                        Ok(rewritten_stmts) => SafeStatements(rewritten_stmts),
                        Err(_) => SafeStatements(statements),
                    }
                } else {
                    SafeStatements(statements)
                }
            }
            // Deeper than it can be read: no other spelling of it is less deep.
            Err(sqlparser::parser::ParserError::RecursionLimitExceeded) => return Err(crate::stack_guard::too_deep()),
            Err(orig_err) => {
                if let (_, Some(Err(shard_err))) = crate::shard::ddl::extract_create_shard_clause(&processed_sql) {
                    return Err(shard_err);
                }
                if let Some(Err(part_err)) = super::partition::extract_partition_by(&processed_sql) {
                    return Err(part_err);
                }
                #[cfg(feature = "pg18-parser")]
                if let Some(statements) = super::pg_frontend::ddl::try_parse_pg_ddl(&processed_sql)? {
                    return check_and_guard_statements(statements);
                }
                let orig_msg = format!("Failed to parse SQL: {}", orig_err);
                let pg_pratt_rewrite = || -> Option<String> {
                    #[cfg(feature = "pg18-parser")]
                    {
                        super::pg_frontend::pratt::rewrite_pg_syntax_for_compat(&processed_sql)
                    }
                    #[cfg(not(feature = "pg18-parser"))]
                    {
                        None
                    }
                };
                let rewritten = Self::rewrite_partition_syntax(&processed_sql)
                    .or_else(|| Self::rewrite_delete_returning(&processed_sql))
                    .or_else(|| Self::rewrite_drop_index_on(&processed_sql))
                    .or_else(|| Self::rewrite_replace_into(&processed_sql))
                    .or_else(|| sql_scan::rewrite_code_if(&processed_sql, crate::rls::command::rewrite_force_syntax))
                    .or_else(|| crate::rls::command::rewrite_alter_view_owner(&processed_sql))
                    .or_else(|| super::alter_column_plan::rewrite_unparsed_forms(&processed_sql))
                    .or_else(|| crate::generated_columns::rewrite_virtual(&processed_sql))
                    .or_else(|| crate::serial_columns::rewrite_overriding(&processed_sql))
                    .or_else(|| sql_scan::rewrite_code_if(&processed_sql, super::quantified::rewrite_like_all))
                    .or_else(|| super::table_func_args::rewrite_colon_assign_named_args(&processed_sql))
                    .or_else(pg_pratt_rewrite)
                    .map(|s| (s, false))
                    .or_else(|| {
                        sql_scan::rewrite_code_if(&processed_sql, Self::rewrite_fk_default_referenced_columns)
                            .map(|s| (s, true))
                    });
                match rewritten {
                    Some((rewritten, injected_fk_sentinel)) => {
                        let mut stmts = SafeStatements(
                            super::stmt_depth::parse_sql(&self.dialect, &rewritten)
                                .map_err(|_| Error::sql_parse(orig_msg.clone()))?,
                        );
                        check_statements_expr_depth(&stmts.0)?;
                        if injected_fk_sentinel {
                            stmts.0.iter_mut().for_each(Self::strip_fk_default_pk_sentinel);
                            // Defense in depth: the placeholder must never leave
                            // this function. If the scrub could not account for
                            // every occurrence (a shape the rewrite did not
                            // anticipate), report the ORIGINAL diagnostic
                            // rather than hand a planted identifier downstream.
                            if stmts
                                .0
                                .iter()
                                .any(|s| s.to_string().to_ascii_lowercase().contains(FK_DEFAULT_PK_SENTINEL))
                            {
                                return Err(Error::sql_parse(orig_msg));
                            }
                        }
                        stmts
                    }
                    None => return Err(Error::sql_parse(orig_msg)),
                }
            }
        };

        // If we extracted an index type from USING clause, inject it into the CreateIndex statement
        if let Some(index_type) = index_type_override {
            for statement in &mut statements.0 {
                if let Statement::CreateIndex(create_index) = statement {
                    // Create an Identifier from the extracted index type
                    use sqlparser::ast::Ident;
                    create_index.using = Some(Ident::new(index_type.clone()));
                }
            }
        }

        check_statements_expr_depth(&statements.0)?;
        Ok(statements.into_inner())
    }

    /// Parse a single SQL statement
    pub fn parse_one(&self, sql: &str) -> Result<Statement> {
        let statements = self.parse(sql)?;

        if statements.is_empty() {
            return Err(Error::sql_parse("No SQL statement found"));
        }

        if statements.len() > 1 {
            return Err(Error::sql_parse("Multiple statements found, expected one"));
        }

        // Safe to unwrap here because we checked len() == 1, but use ok_or for safety
        statements
            .into_iter()
            .next()
            .ok_or_else(|| Error::sql_parse("Unexpected: statement vector empty after length check"))
    }

    /// Extract `(optional_verb_mode, remainder_after_BRANCH)` when `sql` starts with
    /// `CREATE [SOFT | HARD | EAGER | ADAPTIVE | EPHEMERAL] [DATABASE] BRANCH`.
    fn strip_create_branch_prefix(sql: &str) -> Option<(Option<crate::storage::BranchStorageMode>, &str)> {
        let mut rest = Self::skip_branch_blanks(sql);
        let word_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let first = rest.get(..word_end)?;
        if !first.eq_ignore_ascii_case("CREATE") {
            return None;
        }
        rest = Self::skip_branch_blanks(rest.get(word_end..)?);

        let w2_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let w2 = rest.get(..w2_end)?;
        let mut verb_mode = None;
        if let Some(mode) = Self::parse_create_branch_verb_keyword(w2) {
            verb_mode = Some(mode);
            rest = Self::skip_branch_blanks(rest.get(w2_end..)?);
        }

        let w_next_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let w_next = rest.get(..w_next_end)?;
        if w_next.eq_ignore_ascii_case("DATABASE") {
            rest = Self::skip_branch_blanks(rest.get(w_next_end..)?);
        }

        let w_branch_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let w_branch = rest.get(..w_branch_end)?;
        if !w_branch.eq_ignore_ascii_case("BRANCH") {
            return None;
        }
        Some((verb_mode, rest.get(w_branch_end..).unwrap_or("")))
    }

    fn parse_create_branch_verb_keyword(word: &str) -> Option<crate::storage::BranchStorageMode> {
        if word.eq_ignore_ascii_case("SOFT") {
            Some(crate::storage::BranchStorageMode::Soft)
        } else if word.eq_ignore_ascii_case("HARD") {
            Some(crate::storage::BranchStorageMode::Hard)
        } else if word.eq_ignore_ascii_case("EAGER") {
            Some(crate::storage::BranchStorageMode::Eager)
        } else if word.eq_ignore_ascii_case("ADAPTIVE") {
            Some(crate::storage::BranchStorageMode::Adaptive)
        } else if word.eq_ignore_ascii_case("EPHEMERAL") {
            Some(crate::storage::BranchStorageMode::Ephemeral)
        } else {
            None
        }
    }

    /// Check if SQL is a CREATE [SOFT|HARD|EAGER|ADAPTIVE|EPHEMERAL] [DATABASE] BRANCH statement.
    pub fn is_create_branch(sql: &str) -> bool {
        Self::strip_create_branch_prefix(sql).is_some()
    }

    /// Check if SQL is an `ALTER [DATABASE] BRANCH ...` statement.
    pub fn is_alter_branch(sql: &str) -> bool {
        Self::strip_alter_branch_prefix(sql).is_some()
    }

    fn strip_alter_branch_prefix(sql: &str) -> Option<&str> {
        let mut rest = Self::skip_branch_blanks(sql);
        let word_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let first = rest.get(..word_end)?;
        if !first.eq_ignore_ascii_case("ALTER") {
            return None;
        }
        rest = Self::skip_branch_blanks(rest.get(word_end..)?);
        let w2_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let w2 = rest.get(..w2_end)?;
        if w2.eq_ignore_ascii_case("DATABASE") {
            rest = Self::skip_branch_blanks(rest.get(w2_end..)?);
        }
        let wb_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let wb = rest.get(..wb_end)?;
        if !wb.eq_ignore_ascii_case("BRANCH") {
            return None;
        }
        Some(rest.get(wb_end..).unwrap_or(""))
    }

    /// Check if SQL is a DROP DATABASE BRANCH statement
    pub fn is_drop_branch(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("DROP DATABASE BRANCH") || upper.starts_with("DROP BRANCH")
    }

    /// Check if SQL is a `RESET [DATABASE] BRANCH [<name>] [KEEP SNAPSHOT]` statement (`N-L08`).
    pub fn is_reset_branch(sql: &str) -> bool {
        let trimmed = sql.trim();
        let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed);
        let mut words = trimmed.split_ascii_whitespace();
        if !words.next().is_some_and(|w| w.eq_ignore_ascii_case("RESET")) {
            return false;
        }
        let mut kw = words.next();
        if kw.is_some_and(|w| w.eq_ignore_ascii_case("DATABASE")) {
            kw = words.next();
        }
        kw.is_some_and(|w| w.eq_ignore_ascii_case("BRANCH"))
    }

    /// Check if SQL is a MERGE DATABASE BRANCH statement
    pub fn is_merge_branch(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("MERGE DATABASE BRANCH") || upper.starts_with("MERGE BRANCH")
    }

    /// sprinter 6bc4a4040eb7 (B3 second fix pass): the branch of `MERGE [DATABASE]
    /// BRANCH <source> ABORT`, the statement that abandons an unfinished merge;
    /// `None` for anything else (`MERGE BRANCH a INTO b`, `MERGE INTO t …`).
    pub fn parse_merge_branch_abort(sql: &str) -> Option<String> {
        let trimmed = sql.trim().trim_end_matches(';').trim_end();
        let mut words = trimmed.split_ascii_whitespace();
        if !words.next()?.eq_ignore_ascii_case("MERGE") {
            return None;
        }
        let mut word = words.next()?;
        if word.eq_ignore_ascii_case("DATABASE") {
            word = words.next()?;
        }
        if !word.eq_ignore_ascii_case("BRANCH") {
            return None;
        }
        let source = words.next()?;
        if !words.next()?.eq_ignore_ascii_case("ABORT") || words.next().is_some() {
            return None;
        }
        Some(source.trim_matches('"').to_string())
    }

    /// Check if SQL is a USE BRANCH statement
    pub fn is_use_branch(sql: &str) -> bool {
        // sprinter 6bc4a4040eb7 (B1 fix pass): WORDS, not a byte prefix. A
        // prefix test read MySQL's `USE branchoffice` (a database) as
        // `USE BRANCH office`, and `USE branches` as a branch statement. The
        // statement is `USE [DATABASE] BRANCH <name>`; anything else — `USE
        // branch` with no name included — is an ordinary `USE <db>`.
        let trimmed = sql.trim();
        let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed);
        let mut words = trimmed.split_whitespace();
        if !words.next().is_some_and(|word| word.eq_ignore_ascii_case("USE")) {
            return false;
        }
        let mut keyword = words.next();
        if keyword.is_some_and(|word| word.eq_ignore_ascii_case("DATABASE")) {
            keyword = words.next();
        }
        keyword.is_some_and(|word| word.eq_ignore_ascii_case("BRANCH")) && words.next().is_some()
    }

    /// Check if SQL is a SHOW BRANCHES statement
    pub fn is_show_branches(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SHOW BRANCHES") || upper.starts_with("SHOW DATABASE BRANCHES")
    }

    /// R4.3: check if SQL is a `VACUUM VERSIONS` statement (manual MVCC
    /// version-history collection pass).
    pub fn is_vacuum_versions(sql: &str) -> bool {
        sql.trim()
            .trim_end_matches(';')
            .trim()
            .eq_ignore_ascii_case("VACUUM VERSIONS")
    }

    /// Priority #5 of the pgrust-corpus diagnosis: does this statement begin
    /// with the standard PostgreSQL `VACUUM` keyword? sqlparser 0.53
    /// implements NO form of the VACUUM grammar at all (confirmed: no
    /// `Keyword::VACUUM` dispatch anywhere in its parser), so every VACUUM
    /// form -- bare, `ANALYZE`, `FULL`, with/without a table list -- fails
    /// at the parse stage with "Expected: an SQL statement, found: VACUUM"
    /// before it ever reaches the planner. This is a pre-parse intercept in
    /// the same spirit as `is_vacuum_versions` above, checked separately
    /// (and excluding the Nano-specific `VACUUM VERSIONS` form, which is
    /// handled by `is_vacuum_versions` earlier in the same dispatch chain).
    ///
    /// Runs on the shared pre-parse dispatch path for every statement
    /// (alongside `is_transaction_control` / `is_vacuum_versions`), so this
    /// is deliberately a single cheap prefix check via `starts_with_icase`
    /// -- no full uppercasing, no allocation -- before any further string
    /// work happens.
    pub fn is_vacuum_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        crate::starts_with_icase(trimmed, "VACUUM") && !Self::is_vacuum_versions(trimmed)
    }

    /// Strip leading `-- ...` and `/* ... */` SQL comments plus ASCII whitespace,
    /// returning the remaining statement slice without allocating.
    fn skip_leading_ws_and_comments(mut s: &str) -> &str {
        loop {
            s = s.trim_start();
            if let Some(rest) = s.strip_prefix("--") {
                match rest.find('\n') {
                    Some(nl) => s = &rest[nl + 1..],
                    None => return "",
                }
            } else if let Some(rest) = s.strip_prefix("/*") {
                match rest.find("*/") {
                    Some(end) => s = &rest[end + 2..],
                    None => return "",
                }
            } else {
                return s;
            }
        }
    }

    /// Normalize PostgreSQL `CREATE UNLOGGED TABLE ...` to `CREATE TABLE ...`
    /// while leaving `SELECT ... INTO UNLOGGED ...` and string literals untouched.
    pub fn preprocess_strip_create_unlogged(sql: &str) -> std::borrow::Cow<'_, str> {
        let trimmed = Self::skip_leading_ws_and_comments(sql);
        let Some(after_create) = Self::strip_kw(trimmed, "CREATE") else {
            return std::borrow::Cow::Borrowed(sql);
        };
        let Some(after_unlogged) = Self::strip_kw(after_create, "UNLOGGED") else {
            return std::borrow::Cow::Borrowed(sql);
        };
        if !Self::starts_kw(after_unlogged, "TABLE") {
            return std::borrow::Cow::Borrowed(sql);
        }
        let leading_ws_len = sql.len().saturating_sub(trimmed.len());
        let mut out = String::with_capacity(sql.len());
        out.push_str(&sql[..leading_ws_len]);
        out.push_str("CREATE ");
        out.push_str(after_unlogged);
        std::borrow::Cow::Owned(out)
    }

    /// Fold unquoted identifiers to lowercase and strip optional `public.` prefix,
    /// matching Nano's PostgreSQL identifier rules across `VACUUM` / `ANALYZE`.
    fn parse_maintenance_table_list(after_options: &str) -> Vec<String> {
        if after_options.trim().is_empty() {
            return Vec::new();
        }
        let mut entries = Vec::new();
        let mut start = 0usize;
        let mut paren_depth = 0usize;
        let mut in_quotes = false;
        let mut prev_escaped_quote = false;
        let bytes = after_options.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            let Some(&b) = bytes.get(i) else {
                break;
            };
            if in_quotes {
                if b == b'"' {
                    if prev_escaped_quote {
                        prev_escaped_quote = false;
                    } else if bytes.get(i + 1) == Some(&b'"') {
                        prev_escaped_quote = true;
                    } else {
                        in_quotes = false;
                    }
                }
            } else {
                match b {
                    b'"' => in_quotes = true,
                    b'(' => paren_depth = paren_depth.saturating_add(1),
                    b')' => paren_depth = paren_depth.saturating_sub(1),
                    b',' if paren_depth == 0 => {
                        entries.push(&after_options[start..i]);
                        start = i + 1;
                    }
                    _ => {}
                }
            }
            i += 1;
        }
        entries.push(&after_options[start..]);

        entries
            .into_iter()
            .filter_map(|entry| {
                let mut trimmed = entry.trim();
                if let Some(after_only) = Self::strip_kw(trimmed, "ONLY") {
                    trimmed = after_only.trim_start();
                }
                let before_paren = trimmed.split('(').next().unwrap_or(trimmed).trim();
                let name_part = before_paren.split_whitespace().next()?.trim();
                if name_part.is_empty() {
                    return None;
                }
                if let Some((schema_part, table_part)) = name_part.split_once('.') {
                    let schema_norm =
                        if schema_part.starts_with('"') && schema_part.ends_with('"') && schema_part.len() >= 2 {
                            schema_part[1..schema_part.len() - 1].to_string()
                        } else {
                            schema_part.to_lowercase()
                        };
                    if schema_norm == "public" && !table_part.is_empty() {
                        if table_part.starts_with('"') && table_part.ends_with('"') && table_part.len() >= 2 {
                            return Some(table_part[1..table_part.len() - 1].to_string());
                        }
                        return Some(table_part.to_lowercase());
                    }
                }
                if name_part.starts_with('"') && name_part.ends_with('"') && name_part.len() >= 2 {
                    Some(name_part[1..name_part.len() - 1].to_string())
                } else {
                    Some(name_part.to_lowercase())
                }
            })
            .collect()
    }

    /// Hand-parse the optional FULL/FREEZE/VERBOSE/ANALYZE flags (either the
    /// modern `VACUUM (option [, ...])` parenthesized form or the older
    /// bare-keyword form) and an optional comma-separated table list off a
    /// statement already confirmed by `is_vacuum_statement`.
    pub fn parse_vacuum_tables(sql: &str) -> Vec<String> {
        Self::parse_vacuum_tables_with_flags(sql).0
    }

    /// Same as [`Self::parse_vacuum_tables`], also returning whether `ANALYZE` /
    /// `ANALYSE` was requested (for `VACUUM ANALYZE ...` stats refresh).
    pub(crate) fn parse_vacuum_tables_with_flags(sql: &str) -> (Vec<String>, bool) {
        let cleaned = sql.trim().trim_end_matches(';').trim();
        let after_vacuum = cleaned.get(6..).unwrap_or("").trim_start();
        let mut with_analyze = false;

        let after_options = if let Some(rest) = after_vacuum.strip_prefix('(') {
            match rest.find(')') {
                Some(close) => {
                    let opts = &rest[..close];
                    with_analyze = opts
                        .split(|c: char| c.is_ascii_whitespace() || c == ',')
                        .any(|w| w.eq_ignore_ascii_case("ANALYZE") || w.eq_ignore_ascii_case("ANALYSE"));
                    rest[close + 1..].trim_start()
                }
                None => "",
            }
        } else {
            let mut rest = after_vacuum;
            loop {
                let word_end = rest.find(|c: char| c.is_whitespace() || c == ',').unwrap_or(rest.len());
                let word = &rest[..word_end];
                if word.eq_ignore_ascii_case("ANALYZE") || word.eq_ignore_ascii_case("ANALYSE") {
                    with_analyze = true;
                    rest = rest[word_end..].trim_start();
                } else if word.eq_ignore_ascii_case("FULL")
                    || word.eq_ignore_ascii_case("FREEZE")
                    || word.eq_ignore_ascii_case("VERBOSE")
                {
                    rest = rest[word_end..].trim_start();
                } else {
                    break;
                }
            }
            rest
        };

        (Self::parse_maintenance_table_list(after_options), with_analyze)
    }

    /// Returns `true` when `sql` is a top-level PostgreSQL `ANALYZE` / `ANALYSE`
    /// statement (bare, parenthesized options, `VERBOSE`, or `ANALYZE TABLE ...`).
    /// Does not match `EXPLAIN ANALYZE`.
    pub fn is_analyze_statement(sql: &str) -> bool {
        let trimmed = Self::skip_leading_ws_and_comments(sql);
        let rest = if Self::starts_kw(trimmed, "ANALYZE") {
            trimmed.get(7..).unwrap_or("")
        } else if Self::starts_kw(trimmed, "ANALYSE") {
            trimmed.get(7..).unwrap_or("")
        } else {
            return false;
        };
        rest.is_empty()
            || matches!(
                rest.as_bytes().first().copied(),
                Some(b' ' | b'\t' | b'\n' | b'\r' | b';' | b'(')
            )
    }

    /// Extract optional table names from a statement confirmed by
    /// [`Self::is_analyze_statement`], ignoring `(VERBOSE, ...)`, `VERBOSE`,
    /// optional `TABLE` keyword, and trailing column lists `t (col1, col2)`.
    pub fn parse_analyze_tables(sql: &str) -> Vec<String> {
        let cleaned = Self::skip_leading_ws_and_comments(sql).trim_end_matches(';').trim();
        let after_analyze = cleaned.get(7..).unwrap_or("").trim_start();
        let mut rest = if let Some(after_paren) = after_analyze.strip_prefix('(') {
            match after_paren.find(')') {
                Some(close) => after_paren[close + 1..].trim_start(),
                None => "",
            }
        } else {
            after_analyze
        };
        while Self::starts_kw(rest, "VERBOSE") || Self::starts_kw(rest, "TABLE") {
            if let Some(next) = Self::strip_kw(rest, "VERBOSE") {
                rest = next;
            } else if let Some(next) = Self::strip_kw(rest, "TABLE") {
                rest = next;
            } else {
                break;
            }
        }
        Self::parse_maintenance_table_list(rest)
    }

    /// Priority #7 of the pgrust-corpus diagnosis: does this statement begin
    /// with `CREATE TABLESPACE`? sqlparser 0.53 has no `CreateTablespace`
    /// grammar at all (confirmed: no `TABLESPACE` keyword anywhere in its
    /// parser), so this fails at the parse stage ("Expected: an object type
    /// after CREATE, found: TABLESPACE"), not at the planner's generic
    /// "Statement not yet supported" catch-all. A minimal no-op stub
    /// therefore needs the same pre-parse-intercept treatment as VACUUM
    /// above, rather than a `Statement::CreateTablespace` planner match arm
    /// (there is no such variant to match).
    ///
    /// Real multi-tablespace functionality (LOCATION handling, DROP
    /// TABLESPACE, ALTER ... SET TABLESPACE) is explicitly out of scope --
    /// this only lets the statement parse-and-succeed as a no-op so fixture
    /// loads that issue it (e.g. `CREATE TABLESPACE regress_tblspace
    /// LOCATION '';`) don't fail outright.
    pub fn is_create_tablespace_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        crate::starts_with_icase(trimmed, "CREATE TABLESPACE")
    }

    /// True if `keyword` appears in `text` as a WHOLE identifier token.
    ///
    /// Word boundaries matter here: a plain `contains("LOGIN")` would also fire
    /// on `NOLOGIN`, which would make `CREATE USER u NOLOGIN` silently keep its
    /// NOLOGIN *and* skip the LOGIN default — the right outcome by accident,
    /// but for `CREATE USER u LOGIN` it is the difference between correct and
    /// double-specified.
    fn contains_keyword_icase(text: &str, keyword: &str) -> bool {
        text.split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .any(|word| word.eq_ignore_ascii_case(keyword))
    }

    /// HC4 pre-parse rewrite: `CREATE|ALTER|DROP USER …` → `… ROLE …`.
    ///
    /// sqlparser 0.53 cannot parse ANY of the `USER` spellings (its
    /// CREATE/ALTER/DROP dispatch has no `USER` branch), so they failed at the
    /// parse stage with a syntax error before the planner could report
    /// anything useful. PostgreSQL itself defines `CREATE USER` as
    /// `CREATE ROLE … LOGIN`, so `CREATE USER` additionally appends `LOGIN`
    /// when the statement mentions neither `LOGIN` nor `NOLOGIN`; `ALTER`/`DROP
    /// USER` are pure synonyms and get no added option.
    ///
    /// Head-anchored and whole-keyword: only a statement that BEGINS with one
    /// of these three heads is touched, so no other SQL — including a query
    /// against a table called `user_roles` — can be rewritten. The command tag
    /// reported on the wire stays `CREATE ROLE` / `ALTER ROLE` / `DROP ROLE`,
    /// which is what PostgreSQL sends for the USER spelling too.
    ///
    /// Known edge: a role literally named `"login"` suppresses the appended
    /// `LOGIN` default (the name is one of the tokens scanned). Spell the
    /// option explicitly in that case.
    ///
    /// Takes and returns the owned `String` so the overwhelmingly common case
    /// (SQL that is not a USER statement) costs three prefix compares and ZERO
    /// allocations — this runs on every statement that reaches the parser.
    fn preprocess_user_to_role(sql: String) -> String {
        match Self::rewrite_user_to_role(&sql) {
            Some(rewritten) => rewritten,
            None => sql,
        }
    }

    /// The rewrite itself. `None` means "not a USER statement, leave it alone".
    fn rewrite_user_to_role(sql: &str) -> Option<String> {
        let leading_len = sql.len() - sql.trim_start().len();
        let (leading, rest) = sql.split_at(leading_len);
        for (head, add_login_default) in [("CREATE USER", true), ("ALTER USER", false), ("DROP USER", false)] {
            if !crate::starts_with_icase(rest, head) {
                continue;
            }
            let tail = rest.get(head.len()..)?;
            // Whole-keyword boundary: `CREATE USERS …` must not be rewritten.
            if !tail.is_empty() && !tail.starts_with(|c: char| c.is_whitespace()) {
                continue;
            }
            let verb = head.split_whitespace().next()?;
            let rewritten = format!("{leading}{verb} ROLE{tail}");
            if !add_login_default
                || Self::contains_keyword_icase(tail, "LOGIN")
                || Self::contains_keyword_icase(tail, "NOLOGIN")
            {
                return Some(rewritten);
            }
            // Append the LOGIN default INSIDE the statement — before a trailing
            // semicolon, never after it.
            let body = rewritten.trim_end();
            return Some(match body.strip_suffix(';') {
                Some(without_semicolon) => format!("{} LOGIN;", without_semicolon.trim_end()),
                None => format!("{body} LOGIN"),
            });
        }
        None
    }

    /// Round-2 pgrust-corpus compat (~464 corpus statements): standard
    /// PostgreSQL `RESET name` / `RESET ALL`. sqlparser 0.53 has no
    /// top-level RESET grammar at all (the RESET keyword appears only inside
    /// `ALTER … RESET` in its parser), so a `RESET <guc>` / `RESET ALL` that
    /// is not one of Nano's already-modelled session settings fails at the
    /// parse stage with "Expected: an SQL statement, found: RESET" before it
    /// ever reaches the planner. This is a pre-parse intercept in the same
    /// spirit as `is_create_tablespace_statement` above.
    ///
    /// It is deliberately checked only AFTER the specific SET/RESET handlers
    /// (`try_handle_db_setting_statement_with_schema`,
    /// `try_handle_fk_setting`, `try_handle_trace_*`), so a `RESET` of a
    /// real session setting still performs its actual reset; only the
    /// otherwise-unhandled GUCs (`RESET search_path`, `RESET
    /// statement_timeout`, `RESET ALL`, …) fall through to here and are
    /// accepted as a no-op — matching PostgreSQL's safe-anytime RESET
    /// semantics (a GUC Nano does not model has no session state to
    /// restore). A single cheap `starts_with_icase` prefix check, no
    /// allocation, matching the cost profile of the checks it sits beside.
    /// The trailing space excludes a bare `RESET` (not valid PostgreSQL)
    /// and any identifier that merely begins with those letters.
    pub fn is_reset_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        crate::starts_with_icase(trimmed, "RESET ") && !Self::is_reset_branch(trimmed)
    }

    /// Round-2 pgrust-corpus compat (~80 corpus statements): PostgreSQL
    /// `REINDEX [ ( option … ) ] { INDEX | TABLE | SCHEMA | DATABASE |
    /// SYSTEM } name`. sqlparser 0.53 has no REINDEX statement dispatch at
    /// all (the word appears only in doc comments in its AST, never in the
    /// parser), so every REINDEX form fails at the parse stage before the
    /// planner. Accepted as a pre-parse no-op: Nano's LSM/index storage has
    /// no external-fragmentation rebuild need that a user-issued REINDEX
    /// must satisfy, and PostgreSQL REINDEX is itself an idempotent,
    /// safe-anytime maintenance command, so a success-returning no-op is a
    /// faithful-enough surface.
    ///
    /// Whole-keyword boundary check: the byte immediately after `REINDEX`
    /// (if any) must not continue an identifier, so a hypothetical
    /// `REINDEXED`-prefixed token never matches. Valid REINDEX forms
    /// continue with whitespace (`REINDEX TABLE t`) or `(` (`REINDEX
    /// (VERBOSE) TABLE t`), both of which pass the boundary.
    pub fn is_reindex_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        if !crate::starts_with_icase(trimmed, "REINDEX") {
            return false;
        }
        // "REINDEX" is 7 ASCII bytes; index 7 is the byte right after it.
        match trimmed.as_bytes().get(7) {
            None => true,
            Some(&c) => !(c.is_ascii_alphanumeric() || c == b'_'),
        }
    }

    /// Round-2 pgrust-corpus compat (~144 corpus statements): PostgreSQL
    /// `CREATE DOMAIN name [AS] base_type [constraints]` and `DROP DOMAIN
    /// [IF EXISTS] name`. sqlparser 0.53 has no DOMAIN object type at all
    /// (no `parse_create_domain`, no `ObjectType::Domain`), so both fail at
    /// the parse stage before the planner -- CREATE DOMAIN as "Expected: an
    /// object type after CREATE, found: DOMAIN", DROP DOMAIN similarly.
    ///
    /// Accepted as a parse-and-accept no-op, the same "single flat
    /// namespace" precedent used for CREATE SCHEMA / CREATE TABLESPACE:
    /// the statement parse-and-succeeds so a fixture load that issues it no
    /// longer aborts. Faithful domain semantics (registering the domain as
    /// an alias of its base type so a later `CREATE TABLE t (c my_domain)`
    /// resolves, plus its CHECK/NOT NULL/DEFAULT constraints) are a
    /// deliberate non-goal for this zero-regression pass: that would touch
    /// the type-resolution / column-binding path. A table that references
    /// an undefined domain therefore still fails on the unknown custom type
    /// exactly as it did before -- this change is strictly additive (a hard
    /// parse error becomes a success for the DOMAIN statement itself) and
    /// regresses nothing.
    ///
    /// The trailing space anchors the whole keyword and excludes an
    /// identifier that merely begins with these letters. `DROP DOMAIN IF
    /// EXISTS name` is covered because it still begins with `DROP DOMAIN `.
    pub fn is_domain_ddl_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        crate::starts_with_icase(trimmed, "CREATE DOMAIN ") || crate::starts_with_icase(trimmed, "DROP DOMAIN ")
    }

    /// Round-3 pgrust-corpus compat (~341 ATTACH + ~78 DETACH + ~46 ALTER INDEX
    /// ATTACH corpus statements): PostgreSQL
    /// `ALTER TABLE … ATTACH PARTITION child { FOR VALUES … | DEFAULT }`,
    /// `ALTER TABLE … DETACH PARTITION child [CONCURRENTLY | FINALIZE]`, and
    /// `ALTER INDEX … ATTACH PARTITION idx`. sqlparser 0.53 gates ATTACH/DETACH
    /// PARTITION to the ClickHouse/Generic dialects, so under `PostgreSqlDialect`
    /// every form fails at the parse stage before the planner. Accepted as a
    /// pre-parse no-op at Stage 0 — the child already exists as an independent
    /// table, and real catalog attach/detach + overlap validation is Stage 2 —
    /// the same parse-and-accept precedent as CREATE DOMAIN / VACUUM.
    ///
    /// A cheap `ALTER TABLE` / `ALTER INDEX` prefix gate runs first (no work on
    /// the hot SELECT/INSERT path); the `{ATTACH|DETACH} PARTITION` phrase scan
    /// only runs on the rare ALTER path.
    pub fn is_partition_attach_detach_statement(sql: &str) -> bool {
        let trimmed = sql.trim();
        if !(crate::starts_with_icase(trimmed, "ALTER TABLE") || crate::starts_with_icase(trimmed, "ALTER INDEX")) {
            return false;
        }
        Self::contains_kw_phrase(trimmed, b"ATTACH PARTITION") || Self::contains_kw_phrase(trimmed, b"DETACH PARTITION")
    }

    /// v07.3: a `CREATE TABLE … PARTITION BY …` parent or a `CREATE TABLE …
    /// PARTITION OF …` child — the two CREATE shapes of partitioning DDL.
    /// Anything that does not start with `CREATE` is out after one prefix check.
    pub fn is_partition_create(sql: &str) -> bool {
        let trimmed = sql.trim_start();
        if !crate::starts_with_icase(trimmed, "CREATE") {
            return false;
        }
        Self::extract_partition_of(trimmed).is_some() || Self::preprocess_strip_partition_by(trimmed) != trimmed
    }

    /// v07.3: `ALTER TABLE [IF EXISTS] [ONLY] parent {ATTACH|DETACH} PARTITION
    /// child …` / `ALTER INDEX parent ATTACH PARTITION child`, split into its
    /// parts (names raw, quotes kept for the resolver). `None` for a statement
    /// that is not one of these or whose names cannot be read.
    pub fn parse_partition_attach_detach(sql: &str) -> Option<PartitionAttachDetach> {
        let trimmed = sql.trim().trim_end_matches(';').trim_end();
        let tokens = Self::split_sql_words(trimmed);
        let mut words = tokens.iter().map(String::as_str).peekable();
        if !words.next()?.eq_ignore_ascii_case("ALTER") {
            return None;
        }
        let is_index = match words.next()? {
            w if w.eq_ignore_ascii_case("TABLE") => false,
            w if w.eq_ignore_ascii_case("INDEX") => true,
            _ => return None,
        };
        let if_exists = if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("IF")) {
            words.next();
            if !words.next()?.eq_ignore_ascii_case("EXISTS") {
                return None;
            }
            true
        } else {
            false
        };
        if words.peek().is_some_and(|w| w.eq_ignore_ascii_case("ONLY")) {
            words.next();
        }
        let parent = words.next()?.to_string();
        let detach = match words.next()? {
            w if w.eq_ignore_ascii_case("ATTACH") => false,
            w if w.eq_ignore_ascii_case("DETACH") => true,
            _ => return None,
        };
        if !words.next()?.eq_ignore_ascii_case("PARTITION") {
            return None;
        }
        let child = words.next()?.to_string();
        Some(PartitionAttachDetach {
            is_index,
            if_exists,
            parent,
            detach,
            child,
        })
    }

    /// Whitespace-separated words of `sql`, a double-quoted span kept inside
    /// its word (so `"My Table"` and `s."T"` stay one word each).
    fn split_sql_words(sql: &str) -> Vec<String> {
        let mut words = Vec::new();
        let mut current = String::new();
        let mut quoted = false;
        for ch in sql.chars() {
            if ch == '"' {
                quoted = !quoted;
                current.push(ch);
            } else if ch.is_whitespace() && !quoted {
                if !current.is_empty() {
                    words.push(std::mem::take(&mut current));
                }
            } else {
                current.push(ch);
            }
        }
        if !current.is_empty() {
            words.push(current);
        }
        words
    }

    /// Allocation-free case-insensitive search for a two-word keyword phrase
    /// (`WORD1 WORD2`, single space in `phrase`), tolerating one-or-more
    /// whitespace between the words and requiring word boundaries on both ends.
    /// Quote-aware: `'`/`"` spans are skipped, so a currently-passing ALTER
    /// carrying the phrase inside a string literal or quoted identifier (e.g.
    /// `ADD COLUMN c int DEFAULT 'attach partition'`) is never mis-detected as
    /// a no-op — the strict-additive safety invariant.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n` + explicit `i + w1.len() <= n` check.
    fn contains_kw_phrase(sql: &str, phrase: &[u8]) -> bool {
        let sp = match phrase.iter().position(|&b| b == b' ') {
            Some(p) => p,
            None => return false,
        };
        let (w1, w2) = (&phrase[..sp], &phrase[sp + 1..]);
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let mut i = 0usize;
        while i < n {
            if bytes[i] == b'\'' || bytes[i] == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if i + w1.len() <= n
                && bytes[i..i + w1.len()].eq_ignore_ascii_case(w1)
                && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            {
                let mut j = i + w1.len();
                let ws0 = j;
                while j < n && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j > ws0
                    && j + w2.len() <= n
                    && bytes[j..j + w2.len()].eq_ignore_ascii_case(w2)
                    && (j + w2.len() >= n
                        || !(bytes[j + w2.len()].is_ascii_alphanumeric() || bytes[j + w2.len()] == b'_'))
                {
                    return true;
                }
            }
            i += 1;
        }
        false
    }

    /// Check if SQL is a REFRESH MATERIALIZED VIEW statement
    pub fn is_refresh_materialized_view(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("REFRESH MATERIALIZED VIEW")
    }

    /// Check if SQL is a CREATE MATERIALIZED VIEW statement.
    pub fn is_create_materialized_view(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("CREATE MATERIALIZED VIEW")
    }

    /// Parse CREATE MATERIALIZED VIEW for the PostgreSQL-compatible shape
    /// that sqlparser does not currently accept: `IF NOT EXISTS`.
    ///
    /// The caller still plans the inner query through the normal planner so
    /// the existing MV/DMV execution path stays authoritative.
    ///
    /// Returns `(view_name, query_sql, if_not_exists, options)`. The `WITH ( … )`
    /// option list is accepted in BOTH documented positions and is stripped out of
    /// `query_sql`/`view_name` so the caller can feed it to
    /// `MaterializedViewParser::parse_mv_options`. This path used to discard options
    /// entirely (the call site hard-coded `None`): a trailing clause was later
    /// swallowed as an MSSQL table hint, and a pre-`AS` clause was glued onto the
    /// view NAME.
    pub fn parse_create_materialized_view_sql(sql: &str) -> Result<(String, String, bool, Option<String>)> {
        let cleaned = sql.trim().trim_end_matches(';').trim();
        let after_create = cleaned
            .get("CREATE MATERIALIZED VIEW".len()..)
            .ok_or_else(|| Error::query_execution("CREATE MATERIALIZED VIEW requires a view name"))?
            .trim_start();

        let upper_after = after_create.to_uppercase();
        let if_not_exists = upper_after.starts_with("IF NOT EXISTS");
        let remaining = if if_not_exists {
            after_create["IF NOT EXISTS".len()..].trim_start()
        } else {
            after_create
        };

        let as_pos = Self::find_as_keyword(remaining)
            .ok_or_else(|| Error::query_execution("CREATE MATERIALIZED VIEW requires AS <query>"))?;
        let mut raw_name = remaining[..as_pos].trim();
        let mut query = remaining[as_pos + "AS".len()..].trim();

        // Pre-`AS` (PostgreSQL-standard) form: `… v WITH ( … ) AS <query>`.
        let mut options = None;
        if let Some((name_only, opts)) = Self::split_trailing_with_options(raw_name) {
            raw_name = name_only;
            options = Some(opts);
        }
        // Trailing form (what the REPL help and the module docs teach):
        // `… AS <query> WITH ( … )`.
        if options.is_none() {
            if let Some((query_only, opts)) = Self::split_trailing_with_options(query) {
                query = query_only;
                options = Some(opts);
            }
        }

        if raw_name.is_empty() {
            return Err(Error::query_execution("CREATE MATERIALIZED VIEW requires a view name"));
        }
        if query.is_empty() {
            return Err(Error::query_execution("CREATE MATERIALIZED VIEW requires AS <query>"));
        }

        Ok((
            Self::normalize_simple_object_name(raw_name),
            query.to_string(),
            if_not_exists,
            options,
        ))
    }

    /// Byte offsets of every whole-word, case-insensitive occurrence of the ASCII
    /// `keyword` in `sql` that sits at paren depth 0 and outside quoted spans.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`; `keyword` is ASCII.
    fn top_level_keyword_positions(sql: &str, keyword: &str) -> Vec<usize> {
        let bytes = sql.as_bytes();
        let kw = keyword.as_bytes();
        let n = bytes.len();
        let k = kw.len();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$';

        let mut hits = Vec::new();
        let mut depth = 0i32;
        let mut i = 0usize;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if c == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if c == b')' {
                depth -= 1;
                i += 1;
                continue;
            }
            if depth == 0
                && i + k <= n
                && bytes[i..i + k].eq_ignore_ascii_case(kw)
                && (i == 0 || !is_ident(bytes[i - 1]))
                && (i + k == n || !is_ident(bytes[i + k]))
            {
                hits.push(i);
                i += k;
                continue;
            }
            i += 1;
        }
        hits
    }

    /// Does `inner` (the text inside a `WITH ( … )`) read as an option list rather
    /// than an MSSQL table hint? Every top-level comma-separated element must carry
    /// a top-level `=`.
    ///
    /// This is the guard that keeps [`Self::find_trailing_with_options`] off genuinely
    /// hinted migrated SQL: `… FROM t WITH (NOLOCK)` must stay exactly as it parses
    /// today (sqlparser swallows it as a table hint), while
    /// `… WITH (auto_refresh = true)` is recognised as the option list it is.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`.
    fn with_options_are_assignments(inner: &str) -> bool {
        let bytes = inner.as_bytes();
        let n = bytes.len();
        let mut depth = 0i32;
        let mut i = 0usize;
        let mut element_has_eq = false;
        let mut element_nonempty = false;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                element_nonempty = true;
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            match c {
                b'(' => depth += 1,
                b')' => depth -= 1,
                b'=' if depth == 0 => element_has_eq = true,
                b',' if depth == 0 => {
                    if !element_nonempty || !element_has_eq {
                        return false;
                    }
                    element_has_eq = false;
                    element_nonempty = false;
                    i += 1;
                    continue;
                }
                _ => {}
            }
            if !c.is_ascii_whitespace() {
                element_nonempty = true;
            }
            i += 1;
        }
        // The final (or only) element must also be a non-empty assignment.
        element_nonempty && element_has_eq
    }

    /// Locate a *trailing* top-level `WITH ( … )` option list in `s`.
    ///
    /// Returns `(with_start, with_end, options_text)` where `with_start..with_end`
    /// spans `WITH ( … )` exactly and `options_text` is the parenthesised content.
    ///
    /// Deliberately does NOT match: a CTE (`WITH name AS ( … )` — the keyword must be
    /// followed immediately by `(`), a clause that is not the final token run of `s`
    /// (only whitespace and one statement terminator may follow), an empty `WITH ()`,
    /// or an MSSQL table hint (see [`Self::with_options_are_assignments`]).
    #[allow(clippy::indexing_slicing)] // Offsets come from the ASCII-only scanners above.
    fn find_trailing_with_options(s: &str) -> Option<(usize, usize, String)> {
        let with_start = Self::top_level_keyword_positions(s, "WITH").last().copied()?;
        let after_kw = with_start + "WITH".len();
        let paren = s[after_kw..]
            .find(|c: char| !c.is_whitespace())
            .map(|off| after_kw + off)?;
        if s.as_bytes().get(paren) != Some(&b'(') {
            return None;
        }
        let close = Self::matching_paren_bytes(s.as_bytes(), paren)?;
        if !s[close + 1..].trim().trim_end_matches(';').trim().is_empty() {
            return None;
        }
        let inner = s[paren + 1..close].trim();
        if inner.is_empty() || !Self::with_options_are_assignments(inner) {
            return None;
        }
        Some((with_start, close + 1, inner.to_string()))
    }

    /// Split a trailing top-level `WITH ( … )` option list off `s`, returning the text
    /// before it and the option text. See [`Self::find_trailing_with_options`].
    #[allow(clippy::indexing_slicing)] // `with_start` is a valid byte offset into `s`.
    fn split_trailing_with_options(s: &str) -> Option<(&str, String)> {
        let (with_start, _with_end, options) = Self::find_trailing_with_options(s)?;
        Some((s[..with_start].trim_end(), options))
    }

    /// Canonicalize the trailing-`WITH` spelling of `CREATE MATERIALIZED VIEW` into the
    /// pre-`AS` PostgreSQL-standard spelling that sqlparser actually reads.
    ///
    /// `CREATE MATERIALIZED VIEW v AS SELECT … WITH (auto_refresh = true)` is the form
    /// the REPL help, the `sql::phase3::materialized_views` module docs and the schema
    /// skill all teach. sqlparser 0.53 only accepts the option list BEFORE `AS`
    /// (`parse_create_view` → `parse_options(WITH)`); a trailing one is instead swallowed
    /// by `parse_table_factor` as an MSSQL-style table hint — a branch that is NOT
    /// dialect-gated. The statement therefore parsed cleanly with an EMPTY option list
    /// and every documented option, `auto_refresh` included, was silently discarded.
    ///
    /// Rewriting to the canonical position (rather than harvesting
    /// `TableFactor::with_hints` in the planner) keeps the option list out of the stored
    /// query text and plan, and leaves genuine table hints alone.
    #[allow(clippy::indexing_slicing)] // Offsets come from the ASCII-only scanners above.
    pub fn preprocess_mv_with_options(sql: &str) -> String {
        let trimmed = sql.trim_start();
        if !crate::starts_with_icase(trimmed, "CREATE MATERIALIZED VIEW") {
            return sql.to_string();
        }
        // `IF NOT EXISTS` never reaches sqlparser — it is pre-parsed in
        // `EmbeddedDatabase::execute_in_transaction_inner` via
        // `parse_create_materialized_view_sql`, which extracts the options itself.
        // Rewriting here would only turn a handled statement into a parse error.
        if Self::starts_kw(&trimmed["CREATE MATERIALIZED VIEW".len()..], "IF") {
            return sql.to_string();
        }

        let Some(as_pos) = Self::top_level_keyword_positions(sql, "AS").first().copied() else {
            return sql.to_string();
        };
        // A top-level `WITH` before the view's `AS` means the statement is already in
        // canonical form (or in a shape this rewrite must not touch).
        if Self::top_level_keyword_positions(sql, "WITH")
            .iter()
            .any(|&p| p < as_pos)
        {
            return sql.to_string();
        }
        let Some((with_start, with_end, options)) = Self::find_trailing_with_options(sql) else {
            return sql.to_string();
        };
        if with_start < as_pos {
            return sql.to_string();
        }

        let head = &sql[..as_pos];
        let mut out = String::with_capacity(sql.len() + 8);
        out.push_str(head);
        if !head.ends_with(char::is_whitespace) {
            out.push(' ');
        }
        out.push_str("WITH (");
        out.push_str(&options);
        out.push_str(") ");
        out.push_str(sql[as_pos..with_start].trim_end());
        out.push_str(&sql[with_end..]);
        out
    }

    /// Strip a trailing `WITH [NO] DATA` clause off `CREATE TABLE … AS <query>`.
    ///
    /// sqlparser 0.53 has no `[NO] DATA` grammar, so the documented PostgreSQL
    /// spelling does not parse at all today. Stripping it here — the
    /// [`Self::preprocess_mv_with_options`] precedent — makes the statement
    /// parse; the planner re-reads the intent from the ORIGINAL text via
    /// [`Self::extract_ctas_with_no_data`], so the clause never has to survive
    /// into an AST that cannot represent it. Non-CTAS SQL is returned unchanged.
    #[allow(clippy::indexing_slicing)] // Offsets come from the quote-aware scanners below.
    pub fn preprocess_ctas_with_data(sql: &str) -> String {
        match Self::find_ctas_with_data(sql) {
            Some((start, end, _)) => {
                let mut out = sql[..start].trim_end().to_string();
                out.push_str(&sql[end..]);
                out
            }
            None => sql.to_string(),
        }
    }

    /// Does `sql` spell `CREATE TABLE … AS <query> WITH NO DATA`?
    ///
    /// Read from the ORIGINAL statement text, after
    /// [`Self::preprocess_ctas_with_data`] removed the clause the AST cannot
    /// carry. `false` for `WITH DATA` and for a statement with no clause at all
    /// — both mean "populate", the SQL-standard default.
    pub(crate) fn extract_ctas_with_no_data(sql: &str) -> bool {
        Self::find_ctas_with_data(sql).is_some_and(|(_, _, no_data)| no_data)
    }

    /// Locate a trailing top-level `WITH [NO] DATA` clause in a
    /// `CREATE TABLE … AS <query>` statement, returning its byte range and
    /// whether it said NO.
    ///
    /// Confident-or-`None`: the clause must sit at paren depth 0, outside
    /// quoted spans, AFTER the CTAS `AS`, and be the LAST thing in the
    /// statement. So a `WITH (…)` option list, an MSSQL table hint, a CTE
    /// `WITH` in the query body, and every non-CTAS statement all yield `None`
    /// and are left byte-identically alone. `CREATE MATERIALIZED VIEW … WITH NO
    /// DATA` has no top-level `TABLE` keyword and is likewise untouched (it
    /// keeps whatever behavior it has today).
    fn find_ctas_with_data(sql: &str) -> Option<(usize, usize, bool)> {
        // Cheap bail before any scanning: only a CREATE can carry this clause.
        if !crate::starts_with_icase(sql.trim_start(), "CREATE") {
            return None;
        }
        let table_pos = *Self::top_level_keyword_positions(sql, "TABLE").first()?;
        let as_pos = Self::top_level_keyword_positions(sql, "AS")
            .into_iter()
            .find(|&p| p > table_pos)?;
        // The LAST top-level WITH after the `AS`: a CTAS body may legitimately
        // open with its own CTE `WITH`, which is not the clause we want.
        let with_pos = Self::top_level_keyword_positions(sql, "WITH")
            .into_iter()
            .rfind(|&p| p > as_pos)?;

        let after_with = sql.get(with_pos + "WITH".len()..)?;
        let (after_no, no_data) = match Self::strip_kw(after_with, "NO") {
            Some(rest) => (rest, true),
            None => (after_with.trim_start(), false),
        };
        let rest = Self::strip_kw(after_no, "DATA")?;
        // Anything other than an optional trailing `;` after DATA means this is
        // not the clause (or not a shape we understand) — leave it alone.
        if !rest.trim().trim_end_matches(';').trim().is_empty() {
            return None;
        }
        Some((with_pos, sql.len() - rest.len(), no_data))
    }

    fn find_as_keyword(sql: &str) -> Option<usize> {
        let upper = sql.to_uppercase();
        for (idx, _) in upper.match_indices("AS") {
            let before_ok = idx == 0 || upper[..idx].chars().next_back().is_some_and(|c| c.is_whitespace());
            let after_idx = idx + "AS".len();
            let after_ok =
                after_idx >= upper.len() || upper[after_idx..].chars().next().is_some_and(|c| c.is_whitespace());
            if before_ok && after_ok {
                return Some(idx);
            }
        }
        None
    }

    fn normalize_simple_object_name(raw_name: &str) -> String {
        let joined = raw_name
            .split('.')
            .map(|part| part.trim().trim_matches('"').to_ascii_lowercase())
            .collect::<Vec<_>>()
            .join(".");
        if let Some(rest) = joined.strip_prefix("public.") {
            return rest.to_string();
        }
        if let Some(rest) = joined.strip_prefix("pg_catalog.") {
            return rest.to_string();
        }
        joined
    }

    /// Parse REFRESH MATERIALIZED VIEW statement
    ///
    /// Syntax:
    /// - REFRESH MATERIALIZED VIEW `<name>`
    /// - REFRESH MATERIALIZED VIEW CONCURRENTLY `<name>`
    /// - REFRESH MATERIALIZED VIEW `<name>` INCREMENTALLY
    /// - REFRESH MATERIALIZED VIEW CONCURRENTLY `<name>` INCREMENTALLY
    ///
    /// Returns: (view_name, concurrent, incremental)
    pub fn parse_refresh_materialized_view_sql(sql: &str) -> Result<(String, bool, bool)> {
        let cleaned = sql.trim().to_string();

        // Skip "REFRESH MATERIALIZED VIEW"
        let after_refresh = cleaned["REFRESH MATERIALIZED VIEW".len()..].trim_start();
        let upper_after = after_refresh.to_uppercase();

        // Check for CONCURRENTLY
        let concurrent = upper_after.starts_with("CONCURRENTLY");
        let after_concurrent = if concurrent {
            after_refresh["CONCURRENTLY".len()..].trim_start()
        } else {
            after_refresh
        };

        // Check for INCREMENTALLY at the end
        let upper_remaining = after_concurrent.to_uppercase();
        let incremental = upper_remaining.ends_with("INCREMENTALLY") || upper_remaining.ends_with("INCREMENTALLY;");

        // Remove INCREMENTALLY from the end if present
        let without_incremental = if incremental {
            let upper = after_concurrent.to_uppercase();
            let inc_pos = upper.rfind("INCREMENTALLY").unwrap_or(after_concurrent.len());
            after_concurrent[..inc_pos].trim_end()
        } else {
            after_concurrent.trim_end_matches(';').trim_end()
        };

        // Extract view name
        let name_end = without_incremental
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(without_incremental.len());
        let view_name = without_incremental[..name_end].trim().to_string();

        if view_name.is_empty() {
            return Err(Error::query_execution("REFRESH MATERIALIZED VIEW requires a view name"));
        }

        Ok((view_name, concurrent, incremental))
    }

    /// Check if SQL is a DROP MATERIALIZED VIEW statement
    pub fn is_drop_materialized_view(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("DROP MATERIALIZED VIEW")
    }

    /// Parse DROP MATERIALIZED VIEW statement
    ///
    /// Syntax:
    /// - DROP MATERIALIZED VIEW `<name>`
    /// - DROP MATERIALIZED VIEW IF EXISTS `<name>`
    pub fn parse_drop_materialized_view_sql(sql: &str) -> Result<(String, bool)> {
        let cleaned = sql.trim().to_string();

        // Skip "DROP MATERIALIZED VIEW"
        let after_drop = cleaned["DROP MATERIALIZED VIEW".len()..].trim_start();
        let upper_after = after_drop.to_uppercase();

        // Check for IF EXISTS
        let if_exists = upper_after.starts_with("IF EXISTS");
        let remaining = if if_exists {
            after_drop["IF EXISTS".len()..].trim_start()
        } else {
            after_drop
        };

        // Extract view name
        let name_end = remaining
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(remaining.len());
        let view_name = remaining[..name_end].trim().to_string();

        if view_name.is_empty() {
            return Err(Error::query_execution("DROP MATERIALIZED VIEW requires a view name"));
        }

        Ok((view_name, if_exists))
    }

    /// Check if SQL is an ALTER MATERIALIZED VIEW statement
    pub fn is_alter_materialized_view(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("ALTER MATERIALIZED VIEW")
    }

    /// Parse ALTER MATERIALIZED VIEW statement
    ///
    /// Syntax:
    /// - ALTER MATERIALIZED VIEW `<name>` SET (option = value, ...)
    ///
    /// Supported options:
    /// - auto_refresh = true | false
    /// - staleness_threshold = `<seconds>`
    /// - max_cpu_percent = `<percent>`
    /// - refresh_strategy = 'manual' | 'auto' | 'incremental'
    /// - priority = <0-10>
    /// - incremental_enabled = true | false
    pub fn parse_alter_materialized_view_sql(sql: &str) -> Result<(String, std::collections::HashMap<String, String>)> {
        let cleaned = sql.trim().to_string();

        // Skip "ALTER MATERIALIZED VIEW"
        let after_alter = cleaned["ALTER MATERIALIZED VIEW".len()..].trim_start();

        // Extract view name (ends at SET or whitespace)
        let upper_after = after_alter.to_uppercase();
        let set_pos = upper_after.find(" SET ");

        let view_name = if let Some(pos) = set_pos {
            after_alter[..pos].trim().to_string()
        } else {
            return Err(Error::query_execution("ALTER MATERIALIZED VIEW requires SET clause"));
        };

        if view_name.is_empty() {
            return Err(Error::query_execution("ALTER MATERIALIZED VIEW requires a view name"));
        }

        // Parse the SET clause
        let set_pos = set_pos.unwrap_or_else(|| unreachable!());
        let after_set = after_alter[set_pos + 5..].trim_start(); // 5 = " SET ".len()

        // Find options within parentheses
        let options_str = if after_set.starts_with('(') {
            let end_paren = after_set.rfind(')');
            if let Some(end) = end_paren {
                &after_set[1..end]
            } else {
                return Err(Error::query_execution(
                    "ALTER MATERIALIZED VIEW SET requires closing parenthesis",
                ));
            }
        } else {
            // Options without parentheses (single option)
            after_set.trim_end_matches(';').trim()
        };

        // Parse key=value pairs
        let mut options = std::collections::HashMap::new();
        for pair in options_str.split(',') {
            let pair = pair.trim();
            if pair.is_empty() {
                continue;
            }

            let parts: Vec<&str> = pair.splitn(2, '=').collect();
            if parts.len() != 2 {
                return Err(Error::query_execution(format!(
                    "Invalid option format '{}', expected 'key = value'",
                    pair
                )));
            }

            let key = parts
                .get(0)
                .ok_or_else(|| {
                    Error::query_execution(format!("Invalid option format '{}', expected 'key = value'", pair))
                })?
                .trim()
                .to_lowercase();
            let value = parts
                .get(1)
                .ok_or_else(|| {
                    Error::query_execution(format!("Invalid option format '{}', expected 'key = value'", pair))
                })?
                .trim()
                .trim_matches('\'')
                .trim_matches('"')
                .to_string();

            // Validate known options
            match key.as_str() {
                "staleness_threshold" | "max_cpu_percent" | "priority" => {
                    // Validate numeric
                    if value.parse::<f64>().is_err() {
                        return Err(Error::query_execution(format!(
                            "Option '{}' requires a numeric value, got '{}'",
                            key, value
                        )));
                    }
                }
                "refresh_strategy" => {
                    let lower = value.to_lowercase();
                    if !["manual", "auto", "incremental"].contains(&lower.as_str()) {
                        return Err(Error::query_execution(format!(
                            "refresh_strategy must be 'manual', 'auto', or 'incremental', got '{}'",
                            value
                        )));
                    }
                }
                "incremental_enabled" | "auto_refresh" => {
                    let lower = value.to_lowercase();
                    if !["true", "false"].contains(&lower.as_str()) {
                        return Err(Error::query_execution(format!(
                            "{} must be 'true' or 'false', got '{}'",
                            key, value
                        )));
                    }
                }
                _ => {
                    // Allow unknown options for future extensibility
                    tracing::debug!("Unknown ALTER MATERIALIZED VIEW option: {}", key);
                }
            }

            options.insert(key, value);
        }

        if options.is_empty() {
            return Err(Error::query_execution(
                "ALTER MATERIALIZED VIEW SET requires at least one option",
            ));
        }

        Ok((view_name, options))
    }

    /// Check if SQL is an ALTER TABLE ALTER COLUMN SET STORAGE statement
    ///
    /// Syntax: ALTER TABLE `<table>` ALTER COLUMN `<column>` SET STORAGE `<mode>`
    pub fn is_alter_column_storage(sql: &str) -> bool {
        matches!(Self::try_parse_alter_column_storage(sql), Ok(Some(_)))
    }

    /// Parse ALTER TABLE ALTER COLUMN SET STORAGE statement
    ///
    /// Syntax: ALTER TABLE `<table_name>` ALTER COLUMN `<column_name>` SET STORAGE `<mode>`
    ///
    /// Supported storage modes:
    /// - DEFAULT: Standard row-oriented storage
    /// - DICTIONARY: Dictionary-encoded strings for low-cardinality columns
    /// - CONTENT_ADDRESSED: Hash-based deduplication for large values
    /// - COLUMNAR: Column-grouped storage for analytics workloads
    pub fn parse_alter_column_storage(sql: &str) -> Result<(String, String, ColumnStorageMode)> {
        let (table, column, mode) = Self::try_parse_alter_column_storage(sql)?
            .ok_or_else(|| Error::sql_parse("Expected ALTER TABLE … ALTER COLUMN … SET STORAGE"))?;
        Ok((table.to_string(), super::Planner::normalize_ident(&column), mode))
    }

    /// sqlparser 0.53 has no SET STORAGE operation. Read that grammar with its
    /// tokenizer and identifier parser, retaining quoting for catalog resolution.
    /// Consume the whole statement before returning a plan: a trailing clause or
    /// second statement must never run after a separately committed rewrite.
    pub(crate) fn try_parse_alter_column_storage(
        sql: &str,
    ) -> Result<Option<(sqlparser::ast::ObjectName, sqlparser::ast::Ident, ColumnStorageMode)>> {
        use sqlparser::keywords::Keyword;
        use sqlparser::tokenizer::Token;

        let head = sql.trim_start();
        if !head.get(..5).is_some_and(|prefix| prefix.eq_ignore_ascii_case("ALTER"))
            && !head.starts_with("--")
            && !head.starts_with("/*")
        {
            return Ok(None);
        }
        let dialect = PgDialect;
        let mut parser = SqlParser::new(&dialect).try_with_sql(sql)?;
        if !parser.parse_keywords(&[Keyword::ALTER, Keyword::TABLE]) {
            return Ok(None);
        }
        let table = parser.parse_object_name(false)?;
        if !parser.parse_keywords(&[Keyword::ALTER, Keyword::COLUMN]) {
            return Ok(None);
        }
        let column = parser.parse_identifier(false)?;
        if !parser.parse_keyword(Keyword::SET) {
            return Ok(None);
        }
        // STORAGE is a non-keyword Word in sqlparser 0.53.
        match parser.next_token().token {
            Token::Word(word) if word.quote_style.is_none() && word.value.eq_ignore_ascii_case("STORAGE") => {}
            _ => return Ok(None),
        }
        let mode_str = match parser.next_token().token {
            Token::Word(word) if word.quote_style.is_none() => word.value.to_ascii_uppercase(),
            token => return Err(Error::sql_parse(format!("Expected storage mode, found: {token}"))),
        };
        let storage_mode = match mode_str.as_str() {
            "DEFAULT" => ColumnStorageMode::Default,
            "DICTIONARY" => ColumnStorageMode::Dictionary,
            "CONTENT_ADDRESSED" => ColumnStorageMode::ContentAddressed,
            "COLUMNAR" => ColumnStorageMode::Columnar,
            _ => {
                return Err(Error::query_execution(format!(
                    "Invalid storage mode '{}'. Expected: DEFAULT, DICTIONARY, CONTENT_ADDRESSED, or COLUMNAR",
                    mode_str
                )))
            }
        };

        if parser.peek_token().token == Token::Comma {
            return Err(Error::query_execution(format!(
                "SET STORAGE together with other ALTER TABLE clauses {}: run the storage rewrite as a statement of its own",
                crate::error::UNSUPPORTED_STATEMENT_KIND_MARKER
            )));
        }
        let _ = parser.consume_token(&Token::SemiColon);
        if parser.peek_token().token != Token::EOF {
            return Err(Error::sql_parse("Unexpected trailing input after SET STORAGE mode"));
        }
        Ok(Some((table, column, storage_mode)))
    }

    /// Does this SQL look like `ALTER TABLE … SET SCHEMA …`?
    ///
    /// sqlparser 0.53 has no `SetSchema` ALTER-TABLE operation (its trailing
    /// arm only accepts `SET [TBLPROPERTIES] (…)` and otherwise errors), so
    /// `ALTER TABLE t SET SCHEMA s` is routed through a custom pre-parse path
    /// (mirroring `is_alter_column_storage` / `is_alter_sequence`). Guarded to
    /// exclude the column form (`ALTER TABLE … ALTER COLUMN … SET …`), which is
    /// handled by sqlparser / `is_alter_column_storage`.
    pub fn is_alter_table_set_schema(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("ALTER TABLE") && upper.contains(" SET SCHEMA") && !upper.contains(" ALTER COLUMN")
    }

    /// Parse `ALTER TABLE [IF EXISTS] <name> SET SCHEMA <new_schema>` into
    /// `(table_name_raw, new_schema, if_exists)`. `table_name_raw` is the
    /// verbatim (possibly schema-qualified / quoted) name — session
    /// `search_path` resolution to a storage key happens in the caller. The
    /// target schema is lowercased when unquoted, matching how schema keys are
    /// stored; a double-quoted target keeps its case.
    pub fn parse_alter_table_set_schema(sql: &str) -> Result<(String, String, bool)> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_uppercase();
        if !upper.starts_with("ALTER TABLE") {
            return Err(Error::query_execution("Expected ALTER TABLE"));
        }
        // Peel "ALTER TABLE" and an optional "IF EXISTS".
        let mut rest = trimmed["ALTER TABLE".len()..].trim_start();
        let if_exists = rest.to_uppercase().starts_with("IF EXISTS");
        if if_exists {
            rest = rest["IF EXISTS".len()..].trim_start();
        }

        // Split on the (case-insensitive) " SET SCHEMA " delimiter.
        let rest_upper = rest.to_uppercase();
        let set_pos = rest_upper
            .find(" SET SCHEMA")
            .ok_or_else(|| Error::query_execution("ALTER TABLE … SET SCHEMA requires a SET SCHEMA clause"))?;
        let table_name = rest[..set_pos].trim().to_string();
        if table_name.is_empty() {
            return Err(Error::query_execution("ALTER TABLE … SET SCHEMA requires a table name"));
        }
        let after = rest
            .get(set_pos + " SET SCHEMA".len()..)
            .ok_or_else(|| Error::query_execution("Invalid SET SCHEMA clause"))?
            .trim();
        if after.is_empty() {
            return Err(Error::query_execution(
                "ALTER TABLE … SET SCHEMA requires a target schema",
            ));
        }
        // A quoted target keeps its case; an unquoted one is folded to lower
        // (matching `normalize_object_name`'s schema handling).
        let new_schema = if after.starts_with('"') && after.ends_with('"') && after.len() >= 2 {
            after[1..after.len() - 1].to_string()
        } else {
            after.to_lowercase()
        };
        Ok((table_name, new_schema, if_exists))
    }

    /// Does this SQL start an `ALTER SEQUENCE` statement?
    ///
    /// sqlparser 0.53 has no `AlterSequence` variant — `parse_alter` only
    /// accepts VIEW/TABLE/INDEX/ROLE/POLICY and otherwise errors — so this is
    /// routed through a custom pre-parse path (mirroring
    /// `is_alter_column_storage`).
    pub fn is_alter_sequence(sql: &str) -> bool {
        let upper = sql.trim_start().to_uppercase();
        upper.starts_with("ALTER SEQUENCE")
    }

    /// Parse `ALTER SEQUENCE [IF EXISTS] <name> <actions...>` into an
    /// [`AlterSequenceAction`]. Actions may appear in any order:
    /// `RESTART [[WITH] n]`, `INCREMENT [BY] n`, `MINVALUE n | NO MINVALUE`,
    /// `MAXVALUE n | NO MAXVALUE`, `CACHE n`, `CYCLE | NO CYCLE`,
    /// `START [WITH] n`, `AS <type>`, `OWNED BY <table>.<col> | OWNED BY NONE`.
    ///
    /// Strip-and-scan style (mirrors `parse_alter_column_storage`): peel the
    /// `ALTER SEQUENCE [IF EXISTS]` header, read the sequence name up to the
    /// first action keyword, then extract each recognised clause with a regex,
    /// blanking it out. Any non-whitespace left over is an unsupported clause →
    /// a clear error (so we never silently accept a malformed ALTER).
    pub fn parse_alter_sequence(sql: &str) -> Result<AlterSequenceAction> {
        use regex::Regex;
        use std::sync::OnceLock;

        let trimmed = sql.trim().trim_end_matches(';').trim();

        // Strip "ALTER SEQUENCE".
        let upper = trimmed.to_uppercase();
        if !upper.starts_with("ALTER SEQUENCE") {
            return Err(Error::query_execution("Expected ALTER SEQUENCE"));
        }
        let mut rest = trimmed["ALTER SEQUENCE".len()..].trim_start();

        // Optional IF EXISTS.
        let mut if_exists = false;
        if rest.len() >= 9 && rest[..9].eq_ignore_ascii_case("IF EXISTS") {
            if_exists = true;
            rest = rest[9..].trim_start();
        }

        // Read the (possibly quoted, possibly schema-qualified) sequence name,
        // which ends at the first whitespace OUTSIDE a quoted segment. The
        // surrounding clause keywords are all alphabetic, so the first space
        // after the name terminates it.
        let (raw_name, after_name) = Self::read_sequence_name(rest)?;
        if raw_name.is_empty() {
            return Err(Error::query_execution("ALTER SEQUENCE requires a sequence name"));
        }
        let normalized = crate::sql::Planner::normalize_dotted_name(&raw_name);
        let name = if let Some((schema, bare)) = normalized.split_once('.') {
            if schema != "information_schema" {
                bare.to_string()
            } else {
                normalized
            }
        } else {
            normalized
        };

        // Scan the action tail. Each entry: (kind, whole-clause matcher).
        // RESTART/START/AS/OWNED BY/CACHE/INCREMENT/MIN/MAX/CYCLE.
        static CLAUSES: OnceLock<Vec<(SeqClauseKind, Regex)>> = OnceLock::new();
        let clauses = CLAUSES.get_or_init(|| {
            use SeqClauseKind::*;
            [
                // RESTART must be tried before START so "RESTART" isn't seen as
                // a bare token; the `RESTART\b` alternative (no value) is last
                // in the alternation so `RESTART WITH n` wins greedily.
                (Restart, r"(?i)\bRESTART(?:\s+WITH)?\s+[+-]?\d+|\bRESTART\b"),
                (Increment, r"(?i)\bINCREMENT(?:\s+BY)?\s+[+-]?\d+"),
                (MinValue, r"(?i)\bNO\s+MINVALUE|\bMINVALUE\s+[+-]?\d+"),
                (MaxValue, r"(?i)\bNO\s+MAXVALUE|\bMAXVALUE\s+[+-]?\d+"),
                (Cache, r"(?i)\bCACHE\s+[+-]?\d+"),
                (Cycle, r"(?i)\bNO\s+CYCLE|\bCYCLE\b"),
                (Start, r"(?i)\bSTART(?:\s+WITH)?\s+[+-]?\d+"),
                (As, r"(?i)\bAS\s+(?:SMALLINT|INTEGER|INT|BIGINT|INT2|INT4|INT8)\b"),
                (
                    OwnedBy,
                    r#"(?i)\bOWNED\s+BY\s+(?:NONE|(?:"[^"]+"|[A-Za-z_][\w$]*)(?:\.(?:"[^"]+"|[A-Za-z_][\w$]*))*)"#,
                ),
            ]
            .into_iter()
            .filter_map(|(kind, pat)| Regex::new(pat).ok().map(|re| (kind, re)))
            .collect()
        });

        let mut remaining = after_name.to_string();
        let mut action = AlterSequenceAction {
            name,
            if_exists,
            ..Default::default()
        };

        for (kind, re) in clauses {
            // A clause may legitimately appear at most once; loop in case the
            // statement repeats it (last write wins, like PG tolerates).
            while let Some(m) = re.find(&remaining) {
                let clause = m.as_str().trim().to_string();
                let (a, b) = (m.start(), m.end());
                Self::apply_alter_seq_clause(*kind, &clause, &mut action)?;
                remaining.replace_range(a..b, " ");
            }
        }

        // PostgreSQL/Oracle ALTER SEQUENCE has no SET keyword — the clauses are
        // bare (INCREMENT BY n, MINVALUE m, …). But a2h-style migration tooling
        // (and the request that drove this) may emit `SET <option>`; tolerate a
        // stray standalone SET token as noise rather than erroring.
        let leftover: Vec<&str> = remaining
            .split_whitespace()
            .filter(|t| !t.eq_ignore_ascii_case("SET"))
            .collect();
        if !leftover.is_empty() {
            return Err(Error::query_execution(format!(
                "Unsupported or malformed ALTER SEQUENCE clause: '{}'",
                leftover.join(" ")
            )));
        }

        Ok(action)
    }

    /// Read a (quoted / schema-qualified) sequence name from the front of
    /// `s`, returning `(name, rest)`. Handles `"Quoted Name"`, `schema.name`,
    /// and bare identifiers; the name ends at the first whitespace that is not
    /// inside a double-quoted segment.
    fn read_sequence_name(s: &str) -> Result<(String, &str)> {
        let bytes = s.as_bytes();
        let mut i = 0;
        let mut in_quote = false;
        while let Some(&c) = bytes.get(i) {
            if c == b'"' {
                in_quote = !in_quote;
            } else if c.is_ascii_whitespace() && !in_quote {
                break;
            }
            i += 1;
        }
        if in_quote {
            return Err(Error::query_execution(
                "Unterminated quoted identifier in ALTER SEQUENCE",
            ));
        }
        let name = s[..i].trim().to_string();
        Ok((name, s[i..].trim_start()))
    }

    /// Apply one parsed ALTER SEQUENCE clause to the accumulating action.
    fn apply_alter_seq_clause(kind: SeqClauseKind, clause: &str, action: &mut AlterSequenceAction) -> Result<()> {
        let upper = clause.to_uppercase();
        // Pull a trailing signed integer out of a clause (the last token).
        let trailing_i64 = |c: &str| -> Option<i64> { c.split_whitespace().last().and_then(|t| t.parse::<i64>().ok()) };
        match kind {
            SeqClauseKind::Restart => {
                // `RESTART` (no value) → Some(None); `RESTART [WITH] n` → Some(Some(n)).
                if upper == "RESTART" {
                    action.restart = Some(None);
                } else {
                    let n = trailing_i64(clause)
                        .ok_or_else(|| Error::query_execution("ALTER SEQUENCE RESTART requires an integer"))?;
                    action.restart = Some(Some(n));
                }
            }
            SeqClauseKind::Increment => {
                let n = trailing_i64(clause)
                    .ok_or_else(|| Error::query_execution("ALTER SEQUENCE INCREMENT requires an integer"))?;
                action.increment = Some(n);
            }
            SeqClauseKind::MinValue => {
                if upper.starts_with("NO") {
                    action.min_value = Some(None);
                } else {
                    let n = trailing_i64(clause)
                        .ok_or_else(|| Error::query_execution("ALTER SEQUENCE MINVALUE requires an integer"))?;
                    action.min_value = Some(Some(n));
                }
            }
            SeqClauseKind::MaxValue => {
                if upper.starts_with("NO") {
                    action.max_value = Some(None);
                } else {
                    let n = trailing_i64(clause)
                        .ok_or_else(|| Error::query_execution("ALTER SEQUENCE MAXVALUE requires an integer"))?;
                    action.max_value = Some(Some(n));
                }
            }
            SeqClauseKind::Cache => {
                let n = trailing_i64(clause)
                    .ok_or_else(|| Error::query_execution("ALTER SEQUENCE CACHE requires an integer"))?;
                action.cache = Some(n);
            }
            SeqClauseKind::Cycle => {
                action.cycle = Some(!upper.starts_with("NO"));
            }
            SeqClauseKind::Start => {
                let n = trailing_i64(clause)
                    .ok_or_else(|| Error::query_execution("ALTER SEQUENCE START requires an integer"))?;
                action.start_value = Some(n);
            }
            SeqClauseKind::As => {
                // `AS <type>` — last token is the type keyword.
                let ty = upper.split_whitespace().last().unwrap_or("BIGINT");
                let canonical = match ty {
                    "SMALLINT" | "INT2" => "smallint",
                    "INT" | "INTEGER" | "INT4" => "integer",
                    _ => "bigint",
                };
                action.data_type = Some(canonical.to_string());
            }
            SeqClauseKind::OwnedBy => {
                // `OWNED BY NONE` → Some(None); `OWNED BY t.c` → Some(Some((t, c))).
                // Strip the two leading keywords (OWNED, BY) by token, keeping
                // the original-cased reference intact.
                let after_owned =
                    clause[clause.char_indices().nth(5).map(|(i, _)| i).unwrap_or(clause.len())..].trim_start();
                let ref_part = if after_owned.len() >= 2 && after_owned[..2].eq_ignore_ascii_case("BY") {
                    after_owned[2..].trim()
                } else {
                    after_owned
                };
                if ref_part.eq_ignore_ascii_case("NONE") {
                    action.owned_by = Some(None);
                } else {
                    let normalized = crate::sql::Planner::normalize_dotted_name(ref_part);
                    let parts: Vec<&str> = normalized.split('.').collect();
                    if parts.len() >= 2 {
                        let table = parts[parts.len() - 2].to_string();
                        let col = parts[parts.len() - 1].to_string();
                        action.owned_by = Some(Some((table, col)));
                    } else {
                        action.owned_by = Some(None);
                    }
                }
            }
        }
        Ok(())
    }

    /// Extract column storage modes from CREATE TABLE SQL
    ///
    /// Parses STORAGE DICTIONARY, STORAGE CONTENT_ADDRESSED, and STORAGE COLUMNAR
    /// clauses from column definitions in CREATE TABLE statements.
    ///
    /// Returns: HashMap<column_name, ColumnStorageMode>
    pub fn extract_column_storage_modes(sql: &str) -> std::collections::HashMap<String, ColumnStorageMode> {
        use std::collections::HashMap;

        let mut modes: HashMap<String, ColumnStorageMode> = HashMap::new();
        let upper = sql.to_uppercase();

        // Only process CREATE TABLE statements
        if !upper.trim_start().starts_with("CREATE TABLE") {
            return modes;
        }

        // Find the column definitions section (between first ( and matching ))
        let paren_start = match sql.find('(') {
            Some(pos) => pos + 1,
            None => return modes,
        };

        // Find the matching close paren
        let mut depth = 1;
        let mut paren_end = sql.len();
        for (i, c) in sql[paren_start..].char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        paren_end = paren_start + i;
                        break;
                    }
                }
                _ => {}
            }
        }

        let columns_section = &sql[paren_start..paren_end];

        // Split by comma (but be careful of nested parentheses)
        let column_defs = Self::split_column_defs(columns_section);

        for col_def in column_defs {
            let col_upper = col_def.to_uppercase();

            // Check for STORAGE clause
            if let Some(storage_pos) = col_upper.find(" STORAGE ") {
                // Extract column name (first identifier)
                let col_trimmed = col_def.trim();
                let col_name = col_trimmed.split_whitespace().next().unwrap_or("");

                // Skip if it looks like a constraint (PRIMARY, FOREIGN, UNIQUE, CHECK)
                let first_word = col_name.to_uppercase();
                if first_word == "PRIMARY"
                    || first_word == "FOREIGN"
                    || first_word == "UNIQUE"
                    || first_word == "CHECK"
                    || first_word == "CONSTRAINT"
                {
                    continue;
                }

                // Extract storage mode
                let after_storage = &col_upper[storage_pos + 9..]; // " STORAGE ".len() = 9
                let mode_end = after_storage
                    .find(|c: char| !c.is_alphabetic() && c != '_')
                    .unwrap_or(after_storage.len());
                let mode_str = after_storage[..mode_end].trim();

                let storage_mode = match mode_str {
                    "DICTIONARY" => ColumnStorageMode::Dictionary,
                    "CONTENT_ADDRESSED" => ColumnStorageMode::ContentAddressed,
                    "COLUMNAR" => ColumnStorageMode::Columnar,
                    "DEFAULT" => ColumnStorageMode::Default,
                    _ => continue, // Unknown mode, skip
                };

                modes.insert(col_name.to_string(), storage_mode);
            }
        }

        modes
    }

    /// Remove STORAGE clauses from CREATE TABLE SQL for sqlparser compatibility
    ///
    /// sqlparser doesn't support PostgreSQL-style STORAGE clauses in column definitions,
    /// so we remove them before parsing and extract them separately.
    /// Reorder `CREATE SEQUENCE` option clauses into the fixed order
    /// sqlparser 0.53 requires (INCREMENT, MINVALUE, MAXVALUE, START, CACHE,
    /// CYCLE). PostgreSQL accepts these clauses in any order; sqlparser does
    /// not, so `CREATE SEQUENCE s START 100 INCREMENT 10` fails to parse even
    /// though `INCREMENT BY 10 START WITH 100` succeeds. Only the option tail
    /// of each CREATE SEQUENCE statement is rewritten; on any clause we don't
    /// recognise we leave the statement untouched (never corrupt valid DDL).
    pub fn preprocess_create_sequence_clause_order(sql: &str) -> String {
        use regex::Regex;
        use std::sync::OnceLock;

        // Cheap bail-out: only touch input that creates a sequence.
        let upper = sql.to_ascii_uppercase();
        if !upper.contains("SEQUENCE") || !upper.contains("CREATE") {
            return sql.to_string();
        }

        static STMT_RE: OnceLock<Regex> = OnceLock::new();
        // (1) header up to and including the sequence name,
        // (2) the option tail (non-greedy, up to the terminator),
        // (3) the terminator (`;` or end of string).
        let stmt_re = STMT_RE.get_or_init(|| {
            Regex::new(
                r#"(?is)(CREATE\s+(?:TEMP\s+|TEMPORARY\s+)?SEQUENCE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:"[^"]+"|[A-Za-z_][\w$]*)(?:\.(?:"[^"]+"|[A-Za-z_][\w$]*))?)(\s+[^;]*?)?(\s*(?:;|$))"#,
            )
            .expect("static CREATE SEQUENCE regex is valid")
        });

        stmt_re
            .replace_all(sql, |caps: &regex::Captures<'_>| {
                let header = &caps[1];
                let tail = caps.get(2).map_or("", |m| m.as_str());
                let term = &caps[3];
                if tail.trim().is_empty() {
                    return format!("{header}{term}");
                }
                match Self::reorder_sequence_option_tail(tail.trim()) {
                    Some(reordered) => format!("{header} {reordered}{term}"),
                    // Unknown clause present — leave the statement verbatim.
                    None => format!("{header}{tail}{term}"),
                }
            })
            .into_owned()
    }

    /// Extract the recognised sequence-option clauses from `tail` (in any
    /// order) and re-emit them in sqlparser's canonical order. Returns `None`
    /// if anything other than whitespace is left over (i.e. an option we don't
    /// model, such as `AS bigint` or `OWNED BY`), so the caller can leave the
    /// original statement untouched.
    fn reorder_sequence_option_tail(tail: &str) -> Option<String> {
        use regex::Regex;
        use std::sync::OnceLock;

        // (canonical rank, clause matcher). Each matches a whole clause.
        // Ranks mirror sqlparser 0.53's canonical Display order for a CREATE
        // SEQUENCE: `AS <type>` (immediately after the name) → the option
        // clauses (strict-ordered) → `OWNED BY <ref>` last. Matching AS/OWNED
        // BY here (instead of bailing) lets the preprocess reorder the FULL
        // statement so sqlparser both accepts it AND fills the data_type /
        // owned_by AST fields.
        static CLAUSES: OnceLock<Vec<(usize, Regex)>> = OnceLock::new();
        let clauses = CLAUSES.get_or_init(|| {
            [
                (0usize, r"(?i)\bAS\s+(?:SMALLINT|INTEGER|INT|BIGINT|INT2|INT4|INT8)\b"),
                (1, r"(?i)\bINCREMENT(?:\s+BY)?\s+[+-]?\d+"),
                (2, r"(?i)\b(?:NO\s+MINVALUE|MINVALUE\s+[+-]?\d+)"),
                (3, r"(?i)\b(?:NO\s+MAXVALUE|MAXVALUE\s+[+-]?\d+)"),
                (4, r"(?i)\bSTART(?:\s+WITH)?\s+[+-]?\d+"),
                (5, r"(?i)\bCACHE\s+[+-]?\d+"),
                (6, r"(?i)\b(?:NO\s+CYCLE|CYCLE)\b"),
                (
                    7,
                    r#"(?i)\bOWNED\s+BY\s+(?:NONE|(?:"[^"]+"|[A-Za-z_][\w$]*)(?:\.(?:"[^"]+"|[A-Za-z_][\w$]*))*)"#,
                ),
            ]
            .into_iter()
            .filter_map(|(rank, pat)| Regex::new(pat).ok().map(|re| (rank, re)))
            .collect()
        });

        let mut remaining = tail.to_string();
        let mut found: Vec<(usize, String)> = Vec::new();
        for (rank, re) in clauses {
            if let Some(m) = re.find(&remaining) {
                let clause = m.as_str().trim().to_string();
                let (a, b) = (m.start(), m.end());
                remaining.replace_range(a..b, " ");
                found.push((*rank, clause));
            }
        }
        // Leftover non-whitespace ⇒ an option we don't understand: bail.
        if !remaining.trim().is_empty() || found.is_empty() {
            return None;
        }
        found.sort_by_key(|(rank, _)| *rank);
        Some(found.into_iter().map(|(_, c)| c).collect::<Vec<_>>().join(" "))
    }

    pub fn preprocess_remove_storage_clauses(sql: &str) -> String {
        let upper = sql.to_ascii_uppercase();

        // Only process CREATE TABLE statements
        if !upper.trim_start().starts_with("CREATE TABLE") {
            return sql.to_string();
        }

        let mut result = sql.to_string();

        // Remove all variations of STORAGE clause
        for mode in &[
            "STORAGE DICTIONARY",
            "STORAGE CONTENT_ADDRESSED",
            "STORAGE COLUMNAR",
            "STORAGE DEFAULT",
        ] {
            loop {
                let upper_result = result.to_ascii_uppercase();
                if let Some(pos) = upper_result.find(mode) {
                    // Remove the STORAGE clause and any following whitespace
                    let end_pos = pos + mode.len();
                    let before = &result[..pos];
                    let after = &result[end_pos..];
                    result = format!("{}{}", before.trim_end(), after);
                } else {
                    break;
                }
            }
        }

        result
    }

    /// Split column definitions by comma, respecting parentheses
    fn split_column_defs(section: &str) -> Vec<&str> {
        let mut result = Vec::new();
        let mut depth: i32 = 0;
        let mut start = 0;

        for (i, c) in section.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => depth = (depth - 1).max(0),
                ',' if depth == 0 => {
                    result.push(section[start..i].trim());
                    start = i + 1;
                }
                _ => {}
            }
        }

        // Don't forget the last segment
        let last = section[start..].trim();
        if !last.is_empty() {
            result.push(last);
        }

        result
    }

    /// Remove SECURITY DEFINER/INVOKER from SQL for sqlparser compatibility
    ///
    /// PostgreSQL supports SECURITY DEFINER and SECURITY INVOKER clauses on functions,
    /// but sqlparser doesn't parse these. We remove them to allow parsing.
    fn preprocess_remove_security_clause(sql: &str) -> String {
        let upper = sql.to_ascii_uppercase();

        // Check if SECURITY clause exists
        if !upper.contains("SECURITY DEFINER") && !upper.contains("SECURITY INVOKER") {
            return sql.to_string();
        }

        let mut result = sql.to_string();

        // Remove SECURITY DEFINER (case-insensitive)
        if let Some(pos) = result.to_ascii_uppercase().find("SECURITY DEFINER") {
            result = format!("{}{}", &result[..pos].trim_end(), &result[pos + 16..]);
        }

        // Remove SECURITY INVOKER (case-insensitive)
        if let Some(pos) = result.to_ascii_uppercase().find("SECURITY INVOKER") {
            result = format!("{}{}", &result[..pos].trim_end(), &result[pos + 16..]);
        }

        result
    }

    /// Check if SQL is a PostgreSQL-style CREATE PROCEDURE statement
    ///
    /// PostgreSQL uses: CREATE PROCEDURE name(...) LANGUAGE plpgsql AS $$...$$
    /// sqlparser expects: CREATE PROCEDURE name(...) AS BEGIN ... END
    pub fn is_pg_create_procedure(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("CREATE PROCEDURE")
            && upper.contains("LANGUAGE")
            && (upper.contains(" AS ") || upper.contains(" AS$"))
    }

    /// Check if SQL is a PostgreSQL-style CREATE OR REPLACE PROCEDURE statement
    pub fn is_pg_create_or_replace_procedure(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("CREATE OR REPLACE PROCEDURE")
            && upper.contains("LANGUAGE")
            && (upper.contains(" AS ") || upper.contains(" AS$"))
    }

    /// Parse PostgreSQL-style CREATE [OR REPLACE] PROCEDURE statement
    ///
    /// Syntax: CREATE [OR REPLACE] PROCEDURE name(params) LANGUAGE lang AS $$body$$
    ///
    /// Returns: (name, or_replace, params, language, body)
    pub fn parse_pg_create_procedure(sql: &str) -> Result<(String, bool, Vec<(String, String)>, String, String)> {
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Check for OR REPLACE
        let or_replace = upper.starts_with("CREATE OR REPLACE PROCEDURE");

        // Find start of procedure name
        let name_start = if or_replace {
            "CREATE OR REPLACE PROCEDURE".len()
        } else {
            "CREATE PROCEDURE".len()
        };

        let after_create = cleaned[name_start..].trim_start();

        // Find the opening parenthesis for parameters
        let paren_pos = after_create
            .find('(')
            .ok_or_else(|| Error::sql_parse("CREATE PROCEDURE requires parameter list"))?;

        let proc_name = after_create[..paren_pos].trim().to_string();

        if proc_name.is_empty() {
            return Err(Error::sql_parse("CREATE PROCEDURE requires a name"));
        }

        // Find matching closing parenthesis
        let after_name = &after_create[paren_pos..];
        let close_paren = Self::find_matching_paren(after_name)
            .ok_or_else(|| Error::sql_parse("Unmatched parenthesis in parameter list"))?;

        // Extract parameters
        let params_str = &after_name[1..close_paren]; // Skip opening paren
        let params = Self::parse_procedure_params(params_str)?;

        // Parse rest: LANGUAGE lang AS $$body$$
        let after_params = after_name[close_paren + 1..].trim_start();
        let upper_after = after_params.to_uppercase();

        // Find LANGUAGE
        let lang_pos = upper_after
            .find("LANGUAGE")
            .ok_or_else(|| Error::sql_parse("CREATE PROCEDURE requires LANGUAGE clause"))?;

        let after_lang = after_params[lang_pos + 8..].trim_start(); // "LANGUAGE".len() = 8

        // Extract language name (ends at whitespace or AS)
        let lang_end = after_lang.find(|c: char| c.is_whitespace()).unwrap_or(after_lang.len());
        let language = after_lang[..lang_end].trim().to_string();

        // Find AS
        let after_lang_name = after_lang[lang_end..].trim_start();
        let upper_remaining = after_lang_name.to_uppercase();

        if !upper_remaining.starts_with("AS") {
            return Err(Error::sql_parse("CREATE PROCEDURE requires AS clause after LANGUAGE"));
        }

        let after_as = after_lang_name[2..].trim_start(); // "AS".len() = 2

        // Extract body (either dollar-quoted or single-quoted)
        let body = Self::extract_procedure_body(after_as)?;

        Ok((proc_name, or_replace, params, language, body))
    }

    /// Find matching closing parenthesis
    fn find_matching_paren(s: &str) -> Option<usize> {
        let mut depth = 0;
        for (i, c) in s.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(i);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Parse procedure parameters
    fn parse_procedure_params(params_str: &str) -> Result<Vec<(String, String)>> {
        let mut params = Vec::new();

        if params_str.trim().is_empty() {
            return Ok(params);
        }

        for param in params_str.split(',') {
            let param = param.trim();
            if param.is_empty() {
                continue;
            }

            // Skip IN/OUT/INOUT mode if present
            let upper_param = param.to_uppercase();
            let param_content = if upper_param.starts_with("IN ") || upper_param.starts_with("OUT ") {
                param[3..].trim()
            } else if upper_param.starts_with("INOUT ") {
                param[6..].trim()
            } else {
                param
            };

            // Split name and type
            let parts: Vec<&str> = param_content.splitn(2, char::is_whitespace).collect();
            if parts.len() >= 2 {
                if let (Some(name), Some(typ)) = (parts.get(0), parts.get(1)) {
                    params.push((name.trim().to_string(), typ.trim().to_string()));
                }
            } else if let Some(typ) = parts.first() {
                // Type only (unnamed parameter)
                params.push(("".to_string(), typ.trim().to_string()));
            }
        }

        Ok(params)
    }

    /// Extract procedure body from dollar-quoted or single-quoted string
    fn extract_procedure_body(s: &str) -> Result<String> {
        let trimmed = s.trim();

        // Dollar quoting: $$...$$ or $tag$...$tag$
        if trimmed.starts_with('$') {
            // Find the end of opening delimiter
            let delim_end = if trimmed.starts_with("$$") {
                2
            } else {
                // Custom tag: $tag$
                trimmed[1..].find('$').map(|p| p + 2).unwrap_or(0)
            };

            if delim_end == 0 {
                return Err(Error::sql_parse("Invalid dollar quoting in procedure body"));
            }

            let delimiter = &trimmed[..delim_end];
            let body_start = delim_end;

            // Find closing delimiter
            if let Some(body_end) = trimmed[body_start..].find(delimiter) {
                let body = trimmed[body_start..body_start + body_end].to_string();
                return Ok(body);
            } else {
                return Err(Error::sql_parse("Unterminated dollar-quoted string in procedure body"));
            }
        }

        // Single-quoted string
        if trimmed.starts_with('\'') {
            // Find matching closing quote (handle escaped quotes)
            let mut i = 1;
            let chars: Vec<char> = trimmed.chars().collect();
            // SAFETY: All indexing below is guarded by `while i < chars.len()` and
            // `i + 1 < chars.len()` checks that structurally guarantee bounds.
            #[allow(clippy::indexing_slicing)]
            while i < chars.len() {
                if chars[i] == '\'' {
                    if i + 1 < chars.len() && chars[i + 1] == '\'' {
                        // Escaped quote
                        i += 2;
                    } else {
                        // End of string
                        let body: String = chars[1..i].iter().collect();
                        // Unescape doubled quotes
                        return Ok(body.replace("''", "'"));
                    }
                } else {
                    i += 1;
                }
            }
            return Err(Error::sql_parse("Unterminated string in procedure body"));
        }

        Err(Error::sql_parse(
            "Procedure body must be quoted with $$ or single quotes",
        ))
    }

    /// Check if SQL is a CREATE INDEX with USING clause
    pub fn is_create_index_using(sql: &str) -> bool {
        Self::create_index_using_pos(&sql.to_ascii_uppercase()).is_some()
    }

    /// Where the `USING` of a `CREATE INDEX … USING …` stands in `upper`, the
    /// upper-cased text: in the same statement, after its `CREATE INDEX`.
    fn create_index_using_pos(upper: &str) -> Option<usize> {
        let create = upper.find("CREATE INDEX")?;
        let statement = upper.get(create..)?.split(';').next()?;
        statement.find(" USING ").map(|at| create + at + 1)
    }

    /// Remove USING clause from CREATE INDEX statement for sqlparser compatibility
    ///
    /// Supports two syntax forms:
    /// 1. PostgreSQL/pgvector: CREATE INDEX idx ON table USING hnsw(col vector_ops) WITH (...)
    ///    -> CREATE INDEX idx ON table (col) WITH (...)
    /// 2. SQLite style: CREATE INDEX idx ON table(col) USING hnsw
    ///    -> CREATE INDEX idx ON table(col)
    ///
    /// The index type is stored and can be extracted separately
    pub fn preprocess_create_index_using(sql: &str) -> (String, Option<String>) {
        let Some(using_pos) = Self::create_index_using_pos(&sql.to_ascii_uppercase()) else {
            return (sql.to_string(), None);
        };

        let before_using = sql[..using_pos].trim_end();
        let after_using = sql[using_pos + 5..].trim_start(); // Skip "USING"

        // Check if there's a parenthesis before USING (SQLite style: ON table(col) USING hnsw)
        let has_paren_before = before_using.rsplit(';').next().unwrap_or("").contains('(');

        if has_paren_before {
            // SQLite style: CREATE INDEX idx ON table(col) USING hnsw
            // Extract just the index type (word after USING, stop at whitespace/semicolon/paren)
            let index_type_end = after_using
                .find(|c: char| c.is_whitespace() || c == ';' || c == '(')
                .unwrap_or(after_using.len());
            let index_type = after_using[..index_type_end].trim().to_string();
            let remaining = after_using[index_type_end..].trim();
            // What follows the statement stays.
            let (tail, next) = remaining.split_once(';').unwrap_or((remaining, ""));

            // `WITH` and `WHERE` are the grammar's to read. Other clauses
            // (`TABLESPACE`, MySQL's index options) are left out.
            let kept = if crate::starts_with_icase(tail, "WITH") {
                tail.trim_end()
            } else {
                sql_scan::tokens(tail)
                    .iter()
                    .find(|tok| tok.depth == 0 && tok.is_word(tail, "WHERE"))
                    .and_then(|tok| tail.get(tok.start..))
                    .unwrap_or("")
                    .trim_end()
            };
            let cleaned_sql = if kept.is_empty() {
                format!("{before_using};{next}")
            } else {
                format!("{before_using} {kept};{next}")
            };

            (cleaned_sql, Some(index_type))
        } else {
            // PostgreSQL style: CREATE INDEX idx ON table USING hnsw(col vector_ops) WITH (...)
            // Extract index type (hnsw or ivfflat) - ends at '(' or whitespace
            let index_type_end = after_using
                .find(|c: char| c == '(' || c.is_whitespace())
                .unwrap_or(after_using.len());
            let index_type = after_using[..index_type_end].trim().to_string();
            let remaining = after_using[index_type_end..].trim_start();

            // Parse column specification from parentheses
            if let Some(paren_start) = remaining.find('(') {
                let paren_content_start = paren_start + 1;
                if let Some(paren_end) = remaining[paren_content_start..].find(')') {
                    let paren_content = &remaining[paren_content_start..paren_content_start + paren_end];

                    // Extract just the column name(s), preserving vector
                    // operator-class metric as a regular WITH option.
                    let (column_spec, metric) = Self::strip_operator_classes(paren_content);

                    // Get anything after the closing paren (WITH clause, semicolon, etc.)
                    let after_paren = remaining[paren_content_start + paren_end + 1..].trim();
                    let after_paren = Self::append_metric_index_option(after_paren, metric);

                    // Reconstruct: before_using + (column_spec) + after_paren
                    let cleaned_sql = if after_paren.is_empty() || after_paren == ";" {
                        format!("{} ({});", before_using, column_spec)
                    } else {
                        format!(
                            "{} ({}) {};",
                            before_using,
                            column_spec,
                            after_paren.trim_end_matches(';')
                        )
                    };

                    return (cleaned_sql, Some(index_type));
                }
            }

            // Fallback: couldn't parse parentheses, just remove USING clause
            (format!("{};", before_using), Some(index_type))
        }
    }

    /// Strip operator classes from column specification
    /// E.g., "embedding vector_l2_ops" -> "embedding"
    /// E.g., "col1, col2 vector_cosine_ops" -> "col1, col2"
    fn strip_operator_classes(column_spec: &str) -> (String, Option<&'static str>) {
        // Known vector operator classes to strip
        let op_classes = [
            ("vector_l2_ops", "l2"),
            ("vector_cosine_ops", "cosine"),
            ("vector_ip_ops", "inner_product"),
            ("vector_inner_product_ops", "inner_product"),
        ];

        let mut result = column_spec.to_string();
        let mut metric = None;
        for (op_class, op_metric) in &op_classes {
            // Case-insensitive removal
            let upper_result = result.to_uppercase();
            let upper_op = op_class.to_uppercase();
            if let Some(pos) = upper_result.find(&upper_op) {
                metric.get_or_insert(*op_metric);
                result = format!(
                    "{}{}",
                    result[..pos].trim_end(),
                    result[pos + op_class.len()..].trim_start()
                );
            }
        }
        (result.trim().to_string(), metric)
    }

    fn append_metric_index_option(after_paren: &str, metric: Option<&str>) -> String {
        let Some(metric) = metric else {
            return after_paren.to_string();
        };
        let trimmed = after_paren.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return format!("WITH (metric = '{metric}')");
        }

        let upper = trimmed.to_uppercase();
        if upper.starts_with("WITH") {
            if let Some(close_pos) = trimmed.rfind(')') {
                let before_close = trimmed[..close_pos].trim_end();
                let after_close = trimmed[close_pos..].trim_start_matches(')');
                let separator = if before_close.ends_with('(') { "" } else { ", " };
                return format!("{before_close}{separator}metric = '{metric}'){after_close}");
            }
        }

        format!("{trimmed} WITH (metric = '{metric}')")
    }

    /// Rewrite the SQL:2016 / Oracle `<column> IS [NOT] JSON [STRICT|LAX]
    /// [WITH|WITHOUT [UNIQUE] KEYS]` predicate into a `json_valid(<column>)`
    /// call that sqlparser 0.53 accepts.
    ///
    /// sqlparser only understands `IS [NOT] NULL`, `IS TRUE|FALSE|UNKNOWN` and
    /// `IS [NOT] DISTINCT FROM` after `IS`; the bare `JSON` keyword otherwise
    /// errors during parsing — before the planner is ever reached — and blocks
    /// an Oracle→HeliosDB migrate that emits e.g. `CHECK (mfa IS JSON)`.
    ///
    /// The lowering is operand-faithful and NULL-safe:
    ///   `<col> IS JSON`      → `json_valid(<col>)`
    ///   `<col> IS NOT JSON`  → `(NOT json_valid(<col>))`
    /// `json_valid` returns NULL for a NULL input, so inside a CHECK (enforced
    /// per-row) a NULL value is treated as satisfied — exactly as real `IS JSON`
    /// behaves — and a migrate never spuriously rejects a NULL row. Because the
    /// result is a function call it is also precedence-safe inside compound
    /// `AND`/`OR` predicates (unlike rewriting to `IS NOT NULL OR TRUE`).
    ///
    /// Conservative by design: only a simple (optionally schema-qualified)
    /// column-reference operand is matched, and never inside a single-quoted
    /// string literal or a double-quoted identifier. A non-trivial operand
    /// (function call, concatenation, parenthesised sub-expression) is left
    /// untouched and will still fail to parse — acceptable, as migrated `IS
    /// JSON` predicates are applied to bare columns. The optional Oracle
    /// modifier tail (STRICT/LAX, WITH/WITHOUT [UNIQUE] KEYS) is consumed.
    pub fn preprocess_is_json(sql: &str) -> String {
        // Fast path: nothing to do without the JSON keyword.
        if !sql.to_ascii_uppercase().contains("JSON") {
            return sql.to_string();
        }
        use regex::Regex;
        use std::sync::OnceLock;
        // Operand = simple (optionally `schema.col`) identifier, then
        // `IS [NOT] JSON`, then the optional Oracle modifier tail.
        static RE: OnceLock<Regex> = OnceLock::new();
        let re = RE.get_or_init(|| {
            Regex::new(
                r"(?i)\b([A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*)?)\s+IS\s+(NOT\s+)?JSON\b(?:\s+(?:STRICT|LAX))?(?:\s+(?:WITH|WITHOUT)(?:\s+UNIQUE)?(?:\s+KEYS)?)?",
            )
            .expect("static IS JSON regex is valid")
        });

        let rewrite_unquoted = |span: &str, out: &mut String| {
            let replaced = re.replace_all(span, |caps: &regex::Captures<'_>| {
                let whole = caps.get(0).map_or("", |m| m.as_str());
                let tail = caps.get(0).and_then(|m| span.get(m.end()..)).unwrap_or("").trim_start();
                let tail_word = tail.split(|c: char| !c.is_ascii_alphanumeric()).next().unwrap_or("");
                if whole.to_ascii_uppercase().contains("UNIQUE")
                    || matches!(
                        tail_word.to_ascii_uppercase().as_str(),
                        "VALUE" | "ARRAY" | "OBJECT" | "SCALAR"
                    )
                {
                    return whole.to_string();
                }
                let operand = &caps[1];
                if caps.get(2).is_some() {
                    format!("(NOT json_valid({operand}))")
                } else {
                    format!("json_valid({operand})")
                }
            });
            out.push_str(&replaced);
        };

        // Quote-aware: copy single-quoted string literals and double-quoted
        // identifiers verbatim; only rewrite the unquoted spans between them, so
        // a literal like `'this is json text'` is never corrupted. Quote bytes
        // are ASCII, so byte indices land on char boundaries.
        let bytes = sql.as_bytes();
        let mut out = String::with_capacity(sql.len() + 16);
        let mut seg_start = 0usize;
        let mut i = 0usize;
        while i < bytes.len() {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                rewrite_unquoted(&sql[seg_start..i], &mut out);
                let quote = c;
                let qstart = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        i += 1;
                        // A doubled quote ('' or "") is an escape: stay in the literal.
                        if i < bytes.len() && bytes[i] == quote {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                out.push_str(&sql[qstart..i]);
                seg_start = i;
                continue;
            }
            i += 1;
        }
        rewrite_unquoted(&sql[seg_start..], &mut out);
        out
    }

    /// Strip a trailing comma that sits immediately before the closing `)` of a
    /// CREATE TABLE column/constraint list.
    ///
    /// a2h's Oracle->HeliosDB export emits `CREATE TABLE t ( ... , PRIMARY KEY
    /// (id), )` — a dangling comma after the last item. sqlparser 0.53 (like
    /// PostgreSQL) rejects it: "Expected: column name or constraint definition,
    /// found: )". Nano positions as migration-friendly, so this defensive
    /// rewrite removes only the offending comma.
    ///
    /// Safety:
    /// - Scoped to CREATE TABLE statements only (early return otherwise), so
    ///   INSERT ... VALUES, multi-row `(..),(..)`, ARRAY / row constructors and
    ///   function-call defaults in other statements are never touched.
    /// - Quote-aware (mirrors `preprocess_is_json`): single-quoted string
    ///   literals and double-quoted identifiers are copied verbatim, so a
    ///   literal such as `DEFAULT ',)'` is preserved.
    /// - Only the comma is removed, never the paren; a legitimate `),`
    ///   (comma followed by the next column/constraint) does not match because
    ///   the comma is not immediately followed by `)`.
    pub fn preprocess_strip_trailing_commas(sql: &str) -> String {
        // Only CREATE TABLE statements can carry this artifact.
        if !sql.trim_start().to_ascii_uppercase().starts_with("CREATE TABLE") {
            return sql.to_string();
        }
        // Fast path: no `,` means nothing to strip.
        if !sql.contains(',') {
            return sql.to_string();
        }
        use regex::Regex;
        use std::sync::OnceLock;
        // A comma, then only whitespace, then a closing paren.
        static RE: OnceLock<Regex> = OnceLock::new();
        let re = RE.get_or_init(|| Regex::new(r",\s*\)").expect("static trailing-comma regex is valid"));

        let rewrite_unquoted = |span: &str, out: &mut String| {
            let replaced = re.replace_all(span, ")");
            out.push_str(&replaced);
        };

        // Quote-aware walk: copy single-quoted string literals and double-quoted
        // identifiers verbatim; only rewrite the unquoted spans between them.
        // Quote bytes are ASCII, so byte indices land on char boundaries.
        let bytes = sql.as_bytes();
        let mut out = String::with_capacity(sql.len());
        let mut seg_start = 0usize;
        let mut i = 0usize;
        while i < bytes.len() {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                rewrite_unquoted(&sql[seg_start..i], &mut out);
                let quote = c;
                let qstart = i;
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        i += 1;
                        // A doubled quote ('' or "") is an escape: stay in the literal.
                        if i < bytes.len() && bytes[i] == quote {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                out.push_str(&sql[qstart..i]);
                seg_start = i;
                continue;
            }
            i += 1;
        }
        rewrite_unquoted(&sql[seg_start..], &mut out);
        out
    }

    /// Round-2 pgrust-corpus compat (~207 corpus statements): strip the
    /// PostgreSQL `INHERITS (parent[, …])` table-option clause from a
    /// CREATE TABLE so the statement parses. sqlparser 0.53 has no INHERITS
    /// grammar at all, so `CREATE TABLE child (…) INHERITS (parent)` fails
    /// at the parse stage before the planner. Faithful column/constraint
    /// merge from the parent(s) is intentionally out of scope for this
    /// zero-regression pass -- stripping the clause lets the child table be
    /// created with its own explicitly-listed columns, which is the
    /// pragmatic compatibility win the round-2 diagnosis asked for.
    ///
    /// Quote-aware and keyword-boundary-aware, mirroring
    /// `preprocess_strip_trailing_commas` above: an `INHERITS (` sequence
    /// inside a single-quoted string literal or a double-quoted identifier
    /// is copied through untouched, a column named `inherits` (not followed
    /// by `(`) is left alone, and an identifier that merely embeds the
    /// letters (`my_inherits`) never matches. Only the first INHERITS clause
    /// is removed -- a CREATE TABLE carries at most one. Any options that
    /// follow the clause (`WITH (…)`, `TABLESPACE …`, …) are preserved.
    ///
    /// Cheap early-outs keep this off the hot path: an allocation-free
    /// `starts_with_icase("CREATE TABLE")` gate, then a single
    /// case-insensitive substring probe for "INHERITS"; only a CREATE TABLE
    /// statement that actually contains those letters does any byte-walk
    /// work. This runs only at parse time (once per statement, alongside the
    /// sibling preprocessors).
    /// Scans `CREATE TABLE ... INHERITS (parent, ...)` and returns byte offsets
    /// `(left_ws_start, close_paren_idx, open_paren_idx)` if present.
    fn find_inherits_paren_span(sql: &str) -> Option<(usize, usize, usize)> {
        if !crate::starts_with_icase(sql.trim_start(), "CREATE TABLE") {
            return None;
        }
        if !sql.to_ascii_uppercase().contains("INHERITS") {
            return None;
        }

        let bytes = sql.as_bytes();
        let len = bytes.len();
        let mut idx = 0usize;
        while idx < len {
            let cur_byte = *bytes.get(idx)?;
            if cur_byte == b'\'' || cur_byte == b'"' {
                let quote = cur_byte;
                idx += 1;
                while idx < len {
                    if bytes.get(idx).copied() == Some(quote) {
                        idx += 1;
                        if bytes.get(idx).copied() == Some(quote) {
                            idx += 1;
                            continue;
                        }
                        break;
                    }
                    idx += 1;
                }
                continue;
            }

            if (cur_byte == b'I' || cur_byte == b'i')
                && bytes
                    .get(idx..idx.saturating_add(8))
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"INHERITS"))
                && (idx == 0
                    || !bytes
                        .get(idx - 1)
                        .is_some_and(|&b| b.is_ascii_alphanumeric() || b == b'_'))
            {
                let after = idx + 8;
                let right_boundary_ok = !bytes
                    .get(after)
                    .is_some_and(|&b| b.is_ascii_alphanumeric() || b == b'_');
                if right_boundary_ok {
                    let mut open_pos = after;
                    while bytes.get(open_pos).is_some_and(u8::is_ascii_whitespace) {
                        open_pos += 1;
                    }
                    if bytes.get(open_pos) == Some(&b'(') {
                        let mut depth = 0usize;
                        let mut scan = open_pos;
                        while let Some(&ck) = bytes.get(scan) {
                            if ck == b'\'' || ck == b'"' {
                                let inner_quote = ck;
                                scan += 1;
                                while let Some(&qb) = bytes.get(scan) {
                                    if qb == inner_quote {
                                        scan += 1;
                                        if bytes.get(scan) == Some(&inner_quote) {
                                            scan += 1;
                                            continue;
                                        }
                                        break;
                                    }
                                    scan += 1;
                                }
                                continue;
                            }
                            if ck == b'(' {
                                depth += 1;
                            } else if ck == b')' {
                                depth -= 1;
                                if depth == 0 {
                                    let mut left = idx;
                                    while left > 0 && bytes.get(left - 1).is_some_and(u8::is_ascii_whitespace) {
                                        left -= 1;
                                    }
                                    return Some((left, scan, open_pos));
                                }
                            }
                            scan += 1;
                        }
                    }
                }
            }
            idx += 1;
        }
        None
    }

    /// Extract normalized parent table names from a PostgreSQL `INHERITS (p1, ...)`
    /// clause on a `CREATE TABLE` statement, preserving schema qualifiers.
    pub fn extract_inherits_parents(sql: &str) -> Vec<String> {
        let Some((_, close, open)) = Self::find_inherits_paren_span(sql) else {
            return Vec::new();
        };
        let Some(inner) = sql.get(open + 1..close) else {
            return Vec::new();
        };
        let mut parents = Vec::new();
        let bytes = inner.as_bytes();
        let mut start = 0usize;
        let mut i = 0usize;
        while i <= bytes.len() {
            let at_end = i == bytes.len();
            if !at_end && bytes.get(i) == Some(&b'"') {
                i += 1;
                while i < bytes.len() {
                    if bytes.get(i) == Some(&b'"') {
                        i += 1;
                        if bytes.get(i) == Some(&b'"') {
                            i += 1;
                            continue;
                        }
                        break;
                    }
                    i += 1;
                }
                continue;
            }
            if at_end || bytes.get(i) == Some(&b',') {
                let raw = inner.get(start..i).unwrap_or_default().trim();
                if !raw.is_empty() {
                    let norm = raw
                        .split('.')
                        .map(|seg| {
                            let seg = seg.trim();
                            if seg.starts_with('"') && seg.ends_with('"') && seg.len() >= 2 {
                                seg.get(1..seg.len() - 1).unwrap_or_default().replace("\"\"", "\"")
                            } else {
                                seg.to_ascii_lowercase()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(".");
                    if !norm.is_empty() {
                        parents.push(norm);
                    }
                }
                start = i + 1;
            }
            i += 1;
        }
        parents
    }

    pub fn preprocess_strip_inherits(sql: &str) -> String {
        let Some((left, close, _)) = Self::find_inherits_paren_span(sql) else {
            return sql.to_string();
        };
        if let (Some(prefix), Some(suffix)) = (sql.get(..left), sql.get(close + 1..)) {
            let mut out = String::with_capacity(sql.len());
            out.push_str(prefix);
            out.push_str(suffix);
            return out;
        }
        sql.to_string()
    }

    fn skip_ws_and_comments(bytes: &[u8], mut idx: usize) -> usize {
        while let Some(&byte) = bytes.get(idx) {
            if byte.is_ascii_whitespace() {
                idx += 1;
                continue;
            }
            if byte == b'-' && bytes.get(idx + 1) == Some(&b'-') {
                idx += 2;
                while bytes.get(idx).is_some_and(|&cur| cur != b'\n') {
                    idx += 1;
                }
                continue;
            }
            if byte == b'/' && bytes.get(idx + 1) == Some(&b'*') {
                idx += 2;
                while let Some(&cur) = bytes.get(idx) {
                    if cur == b'*' && bytes.get(idx + 1) == Some(&b'/') {
                        idx += 2;
                        break;
                    }
                    idx += 1;
                }
                continue;
            }
            break;
        }
        idx
    }

    fn match_keyword_ci(bytes: &[u8], pos: usize, kw: &[u8]) -> Option<usize> {
        let end = pos + kw.len();
        let slice = bytes.get(pos..end)?;
        if !slice.eq_ignore_ascii_case(kw) {
            return None;
        }
        if let Some(prev_pos) = pos.checked_sub(1) {
            if let Some(&prev) = bytes.get(prev_pos) {
                if prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'$' {
                    return None;
                }
            }
        }
        if let Some(&next) = bytes.get(end) {
            if next.is_ascii_alphanumeric() || next == b'_' || next == b'$' {
                return None;
            }
        }
        Some(end)
    }

    /// Strips a PostgreSQL `ONLY` target modifier from top-level `UPDATE ONLY <table>`
    /// or `DELETE FROM ONLY <table>` statements so `sqlparser` accepts them while the
    /// planner still records `only = true` from `original_sql`. Returns `(rewritten, had_only)`.
    pub fn strip_dml_only_clause(sql: &str) -> (String, bool) {
        let bytes = sql.as_bytes();
        let mut idx = Self::skip_ws_and_comments(bytes, 0);
        if let Some(after_explain) = Self::match_keyword_ci(bytes, idx, b"EXPLAIN") {
            idx = Self::skip_ws_and_comments(bytes, after_explain);
            if bytes.get(idx) == Some(&b'(') {
                let mut depth = 1usize;
                idx += 1;
                while depth > 0 {
                    let Some(&byte) = bytes.get(idx) else {
                        break;
                    };
                    match byte {
                        b'\'' => {
                            idx += 1;
                            while let Some(&qbyte) = bytes.get(idx) {
                                idx += 1;
                                if qbyte == b'\'' {
                                    if bytes.get(idx) == Some(&b'\'') {
                                        idx += 1;
                                        continue;
                                    }
                                    break;
                                }
                            }
                        }
                        b'(' => {
                            depth += 1;
                            idx += 1;
                        }
                        b')' => {
                            depth -= 1;
                            idx += 1;
                        }
                        _ => idx += 1,
                    }
                }
                idx = Self::skip_ws_and_comments(bytes, idx);
            } else {
                while let Some(next_idx) = Self::match_keyword_ci(bytes, idx, b"ANALYZE")
                    .or_else(|| Self::match_keyword_ci(bytes, idx, b"ANALYSE"))
                    .or_else(|| Self::match_keyword_ci(bytes, idx, b"VERBOSE"))
                {
                    idx = Self::skip_ws_and_comments(bytes, next_idx);
                }
            }
        }

        let after_head = if let Some(after_upd) = Self::match_keyword_ci(bytes, idx, b"UPDATE") {
            Self::skip_ws_and_comments(bytes, after_upd)
        } else if let Some(after_del) = Self::match_keyword_ci(bytes, idx, b"DELETE") {
            let after_ws = Self::skip_ws_and_comments(bytes, after_del);
            if let Some(after_from) = Self::match_keyword_ci(bytes, after_ws, b"FROM") {
                Self::skip_ws_and_comments(bytes, after_from)
            } else {
                return (sql.to_string(), false);
            }
        } else {
            return (sql.to_string(), false);
        };

        let Some(after_only) = Self::match_keyword_ci(bytes, after_head, b"ONLY") else {
            return (sql.to_string(), false);
        };
        let target_start = Self::skip_ws_and_comments(bytes, after_only);
        if target_start == after_only {
            return (sql.to_string(), false);
        }
        // Refuse stripping if ONLY was actually a table named "only" followed by SET/WHERE/USING/RETURNING.
        if Self::match_keyword_ci(bytes, target_start, b"SET").is_some()
            || Self::match_keyword_ci(bytes, target_start, b"WHERE").is_some()
            || Self::match_keyword_ci(bytes, target_start, b"USING").is_some()
            || Self::match_keyword_ci(bytes, target_start, b"RETURNING").is_some()
            || Self::match_keyword_ci(bytes, target_start, b"AS").is_some()
        {
            return (sql.to_string(), false);
        }

        if let (Some(prefix), Some(suffix)) = (sql.get(..after_head), sql.get(target_start..)) {
            let mut out = String::with_capacity(sql.len());
            out.push_str(prefix);
            if !prefix.bytes().last().is_some_and(|b| b.is_ascii_whitespace()) {
                out.push(' ');
            }
            // Unwrap optional `ONLY (table)` and strip legacy `table *`.
            let trimmed_suffix = suffix.trim_start();
            if let Some(after_lp) = trimmed_suffix.strip_prefix('(') {
                if let Some(close_pos) = after_lp.find(')') {
                    let inner = after_lp[..close_pos].trim();
                    if !inner.is_empty() && !inner.contains('(') {
                        out.push_str(inner);
                        let rest = after_lp[close_pos + 1..].trim_start();
                        if let Some(after_star) = rest.strip_prefix('*') {
                            let tail = after_star.trim_start();
                            if !tail.is_empty() {
                                out.push(' ');
                                out.push_str(tail);
                            }
                        } else if !rest.is_empty() {
                            out.push(' ');
                            out.push_str(rest);
                        }
                        return (out, true);
                    }
                }
            }
            // Strip optional standalone `*` right after `[schema.]table`.
            let sbytes = suffix.as_bytes();
            let mut pos = 0usize;
            let mut in_quote = false;
            while pos < sbytes.len() {
                let b = sbytes[pos];
                if b == b'"' {
                    in_quote = !in_quote;
                    pos += 1;
                } else if !in_quote && (b.is_ascii_whitespace() || b == b'*') {
                    break;
                } else {
                    pos += 1;
                }
            }
            let after_name = Self::skip_ws_and_comments(sbytes, pos);
            if sbytes.get(after_name) == Some(&b'*') {
                let after_star = Self::skip_ws_and_comments(sbytes, after_name + 1);
                if after_star >= sbytes.len()
                    || matches!(sbytes.get(after_star), Some(b';'))
                    || Self::match_keyword_ci(sbytes, after_star, b"SET").is_some()
                    || Self::match_keyword_ci(sbytes, after_star, b"WHERE").is_some()
                    || Self::match_keyword_ci(sbytes, after_star, b"USING").is_some()
                    || Self::match_keyword_ci(sbytes, after_star, b"RETURNING").is_some()
                    || Self::match_keyword_ci(sbytes, after_star, b"AS").is_some()
                {
                    if let (Some(tbl), Some(tail)) = (suffix.get(..pos), suffix.get(after_star..)) {
                        out.push_str(tbl);
                        if !tail.is_empty() {
                            out.push(' ');
                            out.push_str(tail);
                        }
                        return (out, true);
                    }
                }
            }
            out.push_str(suffix);
            return (out, true);
        }
        (sql.to_string(), false)
    }

    /// Returns true if top-level `UPDATE ONLY <table>` or `DELETE FROM ONLY <table>` is present.
    pub fn has_dml_only(sql: &str) -> bool {
        Self::strip_dml_only_clause(sql).1
    }

    /// Stage-0 partitioning fallback (invoked by [`Parser::parse`] ONLY after
    /// the normal parse fails): apply the child `PARTITION OF` rewrite then the
    /// parent `PARTITION BY` strip. Returns `Some` only when something changed,
    /// so a non-partition parse error is reported unchanged and currently-
    /// passing SQL is never rewritten.
    fn rewrite_partition_syntax(sql: &str) -> Option<String> {
        // A partition list after the key (`PARTITION BY RANGE (d) (PARTITION p0
        // VALUES LESS THAN (10), …)`, `PARTITIONS n`): parse the table without
        // the clause, so the statement reaches the executor, which refuses it
        // with a message that says what to write instead (it was a syntax error).
        let (after_shard, shard_clause) = crate::shard::ddl::extract_create_shard_clause(sql);
        if let Some(Err(_)) = shard_clause {
            // Keep invalid SHARD syntax stripped only when the rest parses, or let extract_create_shard_clause
            // report its specific syntax error inside execute_create_table_plan!
        }
        let base_sql = if shard_clause.is_some() {
            after_shard.as_str()
        } else {
            sql
        };
        match super::partition::extract_partition_by(base_sql) {
            Some(Ok(clause)) => {
                if clause.mysql_style
                    || clause.auto_spec.is_some()
                    || clause.lifecycle.is_some()
                    || clause.vector_subpartition.is_some()
                    || clause.strategy.makes_its_partitions()
                {
                    if let Some(head) =
                        super::partition::partition_by_offset(base_sql).and_then(|at| base_sql.get(..at))
                    {
                        return Some(Self::preprocess_partition_of(head.trim_end()));
                    }
                }
            }
            Some(Err(_)) => {
                if let Some(at) = super::partition::partition_by_offset(base_sql) {
                    if let Some(after_by) = base_sql
                        .get(at + "PARTITION".len()..)
                        .map(str::trim_start)
                        .and_then(|s| s.get("BY".len()..))
                        .map(str::trim_start)
                    {
                        let kw = after_by
                            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                            .next()
                            .unwrap_or("");
                        if kw.eq_ignore_ascii_case("VECTOR")
                            || kw.eq_ignore_ascii_case("HILBERT")
                            || kw.eq_ignore_ascii_case("ZORDER")
                            || kw.eq_ignore_ascii_case("COMMUNITY")
                        {
                            if let Some(head) = base_sql.get(..at) {
                                return Some(Self::preprocess_partition_of(head.trim_end()));
                            }
                        }
                    }
                }
            }
            None => {}
        }
        let after_of = Self::preprocess_partition_of(base_sql);
        let rewritten = Self::preprocess_strip_partition_by(&after_of);
        if rewritten != sql {
            Some(rewritten)
        } else {
            None
        }
    }

    /// `DELETE … RETURNING` fallback (invoked by [`Parser::parse`] ONLY after
    /// the normal parse fails, exactly like the sibling
    /// [`Parser::rewrite_partition_syntax`]).
    ///
    /// **The defect.** sqlparser 0.53's DELETE grammar allows a BARE table
    /// alias, and `RETURNING` is not reserved in that position — so
    /// `DELETE FROM t RETURNING id` binds `RETURNING` as the alias and then
    /// rejects the leftover column list with
    /// `Expected: end of statement, found: id`, the error column landing
    /// immediately after `RETURNING `. Anything that fills or ends the alias
    /// slot parses today, which is what pins the mechanism:
    /// `DELETE FROM t AS x RETURNING id` (slot filled) and
    /// `DELETE FROM t WHERE TRUE RETURNING id` (`WHERE` ends alias lookahead)
    /// both work, and `UPDATE … RETURNING` is immune because its grammar has no
    /// bare-alias slot there. `RETURNING` is advertised for DELETE in the README
    /// and the `heliosdb-nano-query` skill, so the documented surface was
    /// reachable only with a redundant `WHERE`.
    ///
    /// **The rewrite.** Insert `WHERE TRUE` between the table reference and
    /// `RETURNING`. That is semantically neutral for DELETE: both executor
    /// families' `Delete` arms treat a missing selection as "every row matches"
    /// (`} else { true }`), and no DELETE path branches on `selection.is_none()`
    /// — the only two selection-keyed optimizations are
    /// `EmbeddedDatabase::pk_write_candidates`, which needs a
    /// primary-key conjunct and therefore declines for `None` and for
    /// `TRUE` alike (both fall to the same `scan_table_branch_aware`), and the
    /// text fast path `EmbeddedDatabase::prepare_fast_delete`, which declines on
    /// any `RETURNING` before it ever looks at the predicate. Filling the alias
    /// slot instead would also parse, but would plant a bogus alias in
    /// `TableFactor::Table { alias }`; `WHERE TRUE` leaves the alias field
    /// exactly as written.
    ///
    /// **Why it can never fire inside a string literal or comment.** It does not
    /// search the statement for the word `RETURNING`. It parses the head
    /// structurally — `DELETE`, `FROM`, one object name — and requires
    /// `RETURNING` to be the VERY NEXT token, which by construction is outside
    /// any literal, comment or dollar-quoted body (a literal starts with `'` or
    /// `$`, a comment with `--` / `/*`, none of which pass the keyword test).
    /// [`Parser::read_object_name`] is double-quote aware, so
    /// `DELETE FROM "my table" RETURNING *` reads one name, and
    /// [`Parser::is_plain_object_name`] then rejects any "name" that is really a
    /// literal fragment, a comma-separated table list or a parenthesized
    /// expression.
    ///
    /// Returns `None` — leaving the ORIGINAL diagnostic untouched — for
    /// everything that is not exactly `DELETE FROM <object-name> RETURNING …`:
    /// an existing alias (`… t AS x …`, `… t x …`), an existing `WHERE`, a
    /// non-plain table reference, or a `RETURNING` that is not the next token.
    /// A `DELETE` that fails to parse for an unrelated reason is therefore
    /// reported unchanged.
    ///
    /// SCOPE: only the FIRST statement of the text is inspected. A multi-
    /// statement string whose SECOND statement carries the bare
    /// `DELETE … RETURNING` still fails, and still reports its original
    /// diagnostic.
    fn split_bare_delete_returning(sql: &str) -> Option<(String, &str)> {
        let after_delete = Self::strip_kw(sql, "DELETE")?;
        let after_from = Self::strip_kw(after_delete, "FROM")?;
        let (table, rest) = Self::read_object_name(after_from)?;
        if !Self::is_plain_object_name(&table) {
            return None;
        }
        if !Self::starts_kw(rest, "RETURNING") {
            return None;
        }
        Some((table, rest.trim_start()))
    }

    fn rewrite_delete_returning(sql: &str) -> Option<String> {
        let (table, rest) = Self::split_bare_delete_returning(sql)?;
        // Everything from `RETURNING` onward is carried through VERBATIM —
        // including the projection list, a trailing `;` and anything after it.
        Some(format!("DELETE FROM {table} WHERE TRUE {rest}"))
    }

    /// Detects when `sqlparser 0.53` succeeded on `DELETE FROM <table> RETURNING ...`
    /// only by binding `RETURNING` as a bare table alias (`alias = returning`).
    ///
    /// Rewrites two misbound shapes via [`Self::split_bare_delete_returning`]:
    /// 1. `DELETE FROM t RETURNING (id)` / `RETURNING (returning)` / `RETURNING (a, b)`:
    ///    `alias.columns` is non-empty and `delete.returning` is `None`.
    /// 2. `DELETE FROM t RETURNING returning + 1` / `returning - 1` / `returning ~ ...` / `returning AS r`:
    ///    `alias.columns` is empty, `delete.returning` is `Some(...)`, and the
    ///    token immediately following the second `returning` is `AS` or a unary/infix
    ///    punctuation operator (`+`, `-` excluding `->`, `~` excluding `~*`/`~=`).
    ///
    /// Preserves `DELETE FROM t returning RETURNING *`, `AS returning RETURNING ...`,
    /// `"returning" RETURNING ...`, `returning RETURNING |/ 9`,
    /// `returning RETURNING returning`, `returning RETURNING returning + 1`,
    /// `returning RETURNING returning - 1`, `returning RETURNING returning AS r`,
    /// `returning RETURNING (id)`, `returning WHERE ...`, and bare `returning`.
    ///
    /// # Precedence
    ///
    /// Because `DELETE FROM t RETURNING returning <op> ...` and
    /// `DELETE FROM t returning RETURNING <op> ...` are lexically identical modulo
    /// case and whitespace and PostgreSQL reserves `RETURNING`, `RETURNING returning <op> ...`
    /// (`+`, `-`, `~`, `AS`) takes precedence over an unquoted bare table alias `returning`.
    /// Callers pairing table alias `returning` with a unary `RETURNING` expression
    /// (`-1`, `+1`, `~1`) must write `AS returning` or `"returning"`.
    fn rewrite_misbound_delete_returning(processed_sql: &str, statements: &[Statement]) -> Option<String> {
        let Some(Statement::Delete(delete)) = statements.first() else {
            return None;
        };
        if !delete.tables.is_empty() || delete.using.is_some() || delete.selection.is_some() {
            return None;
        }
        let from_tables = match &delete.from {
            sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => t,
        };
        let [table_with_joins] = from_tables.as_slice() else {
            return None;
        };
        if !table_with_joins.joins.is_empty() {
            return None;
        }
        let sqlparser::ast::TableFactor::Table { alias: Some(alias), .. } = &table_with_joins.relation else {
            return None;
        };
        if alias.name.quote_style.is_some() || !alias.name.value.eq_ignore_ascii_case("returning") {
            return None;
        }

        // Must match `DELETE FROM <plain_object_name> RETURNING ...` (rejects `AS returning`).
        let (table, rest) = Self::split_bare_delete_returning(processed_sql)?;

        let is_misbound_paren_returning = !alias.columns.is_empty() && delete.returning.is_none();
        let is_misbound_col_returning = alias.columns.is_empty() && delete.returning.is_some() && {
            let toks = sql_scan::tokens(rest);
            let second_is_returning = toks.get(1).is_some_and(|t| t.is_word(rest, "RETURNING"));
            let third_is_unary_op_or_as = toks.get(2).is_some_and(|t| {
                if t.is_word(rest, "AS") {
                    return true;
                }
                if t.kind != sql_scan::TokKind::Punct {
                    return false;
                }
                let adj = rest.as_bytes().get(t.end).copied();
                match t.text(rest).as_bytes().first().copied() {
                    Some(b'+') => true,
                    Some(b'-') => adj != Some(b'>'),
                    Some(b'~') => !matches!(adj, Some(b'*' | b'=')),
                    _ => false,
                }
            });
            second_is_returning && third_is_unary_op_or_as
        };

        if is_misbound_paren_returning || is_misbound_col_returning {
            Some(format!("DELETE FROM {table} WHERE TRUE {rest}"))
        } else {
            None
        }
    }

    /// `REPLACE [INTO] t ...` -> `INSERT OR REPLACE INTO t ...`.
    ///
    /// sqlparser refuses `REPLACE` under the PostgreSQL dialect ("Unsupported
    /// statement REPLACE"), but reads `INSERT OR REPLACE`. Runs only from the
    /// parse-failure fallback, so SQL that parses today is untouched.
    fn rewrite_replace_into(sql: &str) -> Option<String> {
        let after = Self::strip_kw(sql, "REPLACE")?;
        let rest = Self::strip_kw(after, "INTO").unwrap_or(after);
        Some(format!("INSERT OR REPLACE INTO {rest}"))
    }

    /// MySQL spelling `DROP INDEX [IF EXISTS] <index> ON <table>` → the
    /// PostgreSQL spelling `DROP INDEX [IF EXISTS] <index>`.
    ///
    /// sqlparser 0.53's `parse_drop` reads `DROP INDEX <name>` and stops; the
    /// trailing `ON <table>` then fails the statement-delimiter check with
    /// "Expected: end of statement, found: ON". So the MySQL wire — where this
    /// is the ONLY legal spelling — could not drop an index at all.
    ///
    /// The table qualifier is dropped, not ignored-by-accident: HeliosDB's index
    /// namespace is GLOBAL (`meta:index:<name>`, and `create_manual_index`
    /// rejects a duplicate name outright), so unlike MySQL — where index names
    /// are scoped per table — a name here identifies exactly one index and the
    /// qualifier cannot disambiguate anything. What it CANNOT currently do is
    /// reject `DROP INDEX i ON wrong_table`; that divergence is recorded in the
    /// CHANGELOG rather than hidden.
    ///
    /// Runs only from the parse-failure fallback, so SQL that parses today is
    /// byte-identically untouched. A trailing MySQL `ALGORITHM=` / `LOCK=`
    /// option is NOT accepted — it returns `None` and the original parse
    /// diagnostic stands, rather than silently discarding a clause the caller
    /// asked for.
    fn rewrite_drop_index_on(sql: &str) -> Option<String> {
        // `read_object_name` stops at whitespace, so a trailing `;` would be
        // read as part of the table token and fail `is_plain_object_name`.
        // Strip exactly one statement terminator up front; anything left after
        // the table name (including a SECOND statement) then makes the tail
        // non-empty and the rewrite declines.
        let sql = sql.trim_end();
        let sql = sql.strip_suffix(';').unwrap_or(sql);

        let after_drop = Self::strip_kw(sql, "DROP")?;
        let after_index = Self::strip_kw(after_drop, "INDEX")?;

        let (if_exists, rest) = match Self::strip_kw(after_index, "IF") {
            Some(after_if) => (true, Self::strip_kw(after_if, "EXISTS")?),
            None => (false, after_index),
        };

        let (index, rest) = Self::read_object_name(rest)?;
        if !Self::is_plain_object_name(&index) {
            return None;
        }

        let rest = Self::strip_kw(rest, "ON")?;
        let (table, tail) = Self::read_object_name(rest)?;
        if !Self::is_plain_object_name(&table) {
            return None;
        }

        // Only a bare statement is rewritten. A trailing MySQL `ALGORITHM=` /
        // `LOCK=` clause, or a second statement, lands here and declines.
        if !tail.trim().is_empty() {
            return None;
        }

        Some(if if_exists {
            format!("DROP INDEX IF EXISTS {index}")
        } else {
            format!("DROP INDEX {index}")
        })
    }

    /// Omitted referenced-column list on a TABLE-level foreign key (GH#27):
    /// `[CONSTRAINT n] FOREIGN KEY (c) REFERENCES p` → `… REFERENCES p
    /// (__hdb_fk_ref_default_pk)`. Invoked by [`Parser::parse`] ONLY after
    /// the normal parse fails, exactly like its siblings, so SQL that parses
    /// today is byte-identically untouched.
    ///
    /// **The defect.** PostgreSQL allows the list to be omitted, defaulting to
    /// the referenced table's PRIMARY KEY. sqlparser 0.53 accepts that on the
    /// COLUMN-level production (`p INT REFERENCES parent` parses, with an empty
    /// `referred_columns`) but makes the list `Mandatory` on the TABLE-level
    /// production, so `ALTER TABLE t ADD FOREIGN KEY (c) REFERENCES p` and the
    /// same clause inside `CREATE TABLE` died with "Expected: a list of columns
    /// in parentheses, found: EOF" before the planner was ever reached. There
    /// is no dialect hook for it, and `REFERENCES p ()` is rejected too.
    ///
    /// **The rewrite.** A structural, quote-aware byte walk that matches
    /// `FOREIGN` → `KEY` → a balanced `(…)` → `REFERENCES` → ONE object name
    /// and then asks a single question: is the next non-blank byte `(`? If not,
    /// the placeholder list is spliced in right after the name. Every trailing
    /// clause is covered by that one question (`)`, `,`, `;`, `ON DELETE …`,
    /// `DEFERRABLE …`, end of text). Anchoring on `FOREIGN KEY (…)` — never on
    /// the bare word `REFERENCES` — is what guarantees the already-legal
    /// column-level `REFERENCES p` and `GRANT REFERENCES` are never touched.
    /// The placeholder is then erased from the parsed AST by
    /// [`Parser::strip_fk_default_pk_sentinel`], leaving `referred_columns`
    /// EMPTY — byte-identical to what the column-level spelling produces, so
    /// the planner needs no change: the executor resolves the empty list
    /// against the parent's PRIMARY KEY at DDL time (and fails closed with
    /// 42830 when there is none).
    ///
    /// Returns `None` — leaving the ORIGINAL diagnostic untouched — unless the
    /// statement starts with `ALTER`/`CREATE`, names `TABLE` before its first
    /// `(` (this excludes `CREATE FUNCTION / PROCEDURE / TRIGGER`, whose
    /// dollar-quoted bodies a `'`/`"` quote walk does not track), contains the
    /// phrase `FOREIGN KEY` outside quotes, does NOT already contain the
    /// placeholder text, and at least one splice happened. An unbalanced
    /// parenthesis declines outright.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`; every slice end is an ASCII byte or the text end.
    fn rewrite_fk_default_referenced_columns(sql: &str) -> Option<String> {
        // 1. Head gate: `ALTER …` / `CREATE …` with `TABLE` before the first `(`.
        let head = sql.trim_start();
        if !(Self::starts_kw(head, "ALTER") || Self::starts_kw(head, "CREATE")) {
            return None;
        }
        let prefix_end = head.find('(').unwrap_or(head.len());
        let prefix = head.as_bytes();
        if !(0..prefix_end).any(|i| Self::kw_at(&prefix[..prefix_end], i, b"TABLE")) {
            return None;
        }
        // 2. Cheap probes.
        if !Self::contains_kw_phrase(sql, b"FOREIGN KEY") {
            return None;
        }
        if sql.to_ascii_lowercase().contains(FK_DEFAULT_PK_SENTINEL) {
            return None;
        }
        // 3. Structural, quote-aware walk.
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let skip_ws = |mut k: usize| {
            while k < n && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            k
        };
        let mut out = String::with_capacity(n + 32);
        let mut copied = 0usize;
        let mut i = 0usize;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if !Self::kw_at(bytes, i, b"FOREIGN") {
                i += 1;
                continue;
            }
            let mut j = i + b"FOREIGN".len();
            let ws = skip_ws(j);
            if ws == j || !Self::kw_at(bytes, ws, b"KEY") {
                i += 1;
                continue;
            }
            j = skip_ws(ws + b"KEY".len());
            if j >= n || bytes[j] != b'(' {
                i += 1;
                continue;
            }
            let close = Self::matching_paren_bytes(bytes, j)?;
            j = skip_ws(close + 1);
            if !Self::kw_at(bytes, j, b"REFERENCES") {
                i = close + 1;
                continue;
            }
            j += b"REFERENCES".len();
            let ws = skip_ws(j);
            if ws == j {
                i = close + 1;
                continue;
            }
            let Some(name_end) = Self::object_name_end(bytes, ws) else {
                i = close + 1;
                continue;
            };
            let after = skip_ws(name_end);
            if after < n && bytes[after] == b'(' {
                // The list is present: untouched.
                i = name_end;
                continue;
            }
            out.push_str(sql.get(copied..name_end)?);
            out.push_str(" (");
            out.push_str(FK_DEFAULT_PK_SENTINEL);
            out.push(')');
            copied = name_end;
            i = name_end;
        }
        if copied == 0 {
            return None;
        }
        out.push_str(sql.get(copied..)?);
        Some(out)
    }

    /// Case-insensitive, word-bounded keyword test at byte offset `i`.
    #[allow(clippy::indexing_slicing)] // Bounds checked explicitly before every index.
    fn kw_at(bytes: &[u8], i: usize, kw: &[u8]) -> bool {
        let n = bytes.len();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
        i + kw.len() <= n
            && bytes[i..i + kw.len()].eq_ignore_ascii_case(kw)
            && (i == 0 || !is_ident(bytes[i - 1]))
            && (i + kw.len() >= n || !is_ident(bytes[i + kw.len()]))
    }

    /// End offset (exclusive) of ONE object name starting at `start`: parts
    /// separated by `.`, each either `"…"` (with `""` doubling) or a bare run of
    /// `[A-Za-z0-9_$]` / non-ASCII bytes. `None` if no name starts there.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while k < n`.
    fn object_name_end(bytes: &[u8], start: usize) -> Option<usize> {
        let n = bytes.len();
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
        let mut k = start;
        loop {
            if k >= n {
                return None;
            }
            if bytes[k] == b'"' {
                let end = Self::skip_quoted_span(bytes, k);
                if end <= k + 1 || bytes[end - 1] != b'"' {
                    return None; // unterminated
                }
                k = end;
            } else if is_ident(bytes[k]) {
                while k < n && is_ident(bytes[k]) {
                    k += 1;
                }
            } else {
                return None;
            }
            if k < n && bytes[k] == b'.' {
                k += 1;
                continue;
            }
            return Some(k);
        }
    }

    /// Erase the placeholder planted by
    /// [`Parser::rewrite_fk_default_referenced_columns`]: wherever a table-level
    /// foreign key's `referred_columns` is exactly one UNQUOTED identifier equal
    /// to [`FK_DEFAULT_PK_SENTINEL`], clear it back to EMPTY — the shape the
    /// column-level `REFERENCES p` already produces and the executor already
    /// resolves against the parent's PRIMARY KEY. Only the two positions the
    /// rewrite can reach are visited (`CREATE TABLE` constraints and `ALTER
    /// TABLE … ADD <constraint>`); the caller verifies nothing else carries it.
    fn strip_fk_default_pk_sentinel(stmt: &mut Statement) {
        fn clear(tc: &mut sqlparser::ast::TableConstraint) {
            if let sqlparser::ast::TableConstraint::ForeignKey { referred_columns, .. } = tc {
                let is_sentinel = referred_columns.len() == 1
                    && referred_columns
                        .first()
                        .is_some_and(|i| i.quote_style.is_none() && i.value == FK_DEFAULT_PK_SENTINEL);
                if is_sentinel {
                    referred_columns.clear();
                }
            }
        }
        match stmt {
            Statement::CreateTable(ct) => ct.constraints.iter_mut().for_each(clear),
            Statement::AlterTable { operations, .. } => {
                for op in operations {
                    if let sqlparser::ast::AlterTableOperation::AddConstraint(tc) = op {
                        clear(tc);
                    }
                }
            }
            _ => {}
        }
    }

    /// True when `name` is a plain, possibly schema-qualified object name: one
    /// or more `.`-separated parts, each either a bare identifier (letter /
    /// `_` / non-ASCII start, then alphanumerics / `_` / `$` / non-ASCII) or a
    /// `"quoted identifier"` with `""` for an embedded quote.
    ///
    /// Deliberately strict, and the ONLY reason it exists: it is the guard that
    /// keeps [`Parser::rewrite_delete_returning`] from mistaking the inside of a
    /// string literal for a table reference. [`Parser::read_object_name`] stops
    /// at whitespace outside DOUBLE quotes only, so on the (already
    /// unparseable) input `DELETE FROM 'abc RETURNING def'` it would hand back
    /// the fragment `'abc` and leave a `rest` that starts with the word
    /// `RETURNING`. Rejecting `'abc` here makes "we never rewrite across a
    /// literal boundary" a structural property rather than a lucky one.
    ///
    /// Byte-wise on purpose: `.` and `"` are ASCII, so in valid UTF-8 they can
    /// never appear as a continuation byte, and every byte `>= 0x80` is part of
    /// a multi-byte character and is accepted as an identifier byte.
    #[allow(clippy::indexing_slicing)] // Every index is guarded by an `i < n` test on the same line or the loop head.
    fn is_plain_object_name(name: &str) -> bool {
        let bytes = name.as_bytes();
        let n = bytes.len();
        let mut i = 0usize;

        loop {
            // ---- one dot-separated part ----
            if i >= n {
                return false; // empty input, or a trailing `.`
            }
            if bytes[i] == b'"' {
                i += 1;
                loop {
                    if i >= n {
                        return false; // unterminated quoted identifier
                    }
                    if bytes[i] == b'"' {
                        // A doubled "" is an embedded quote, not the end.
                        if i + 1 < n && bytes[i + 1] == b'"' {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            } else {
                // The start byte is checked against the stricter start set, and
                // every byte in that set is also a continuation byte, so the
                // loop below always consumes at least one byte.
                let first = bytes[i];
                if !(first.is_ascii_alphabetic() || first == b'_' || first >= 0x80) {
                    return false;
                }
                while i < n {
                    let c = bytes[i];
                    if c.is_ascii_alphanumeric() || c == b'_' || c == b'$' || c >= 0x80 {
                        i += 1;
                    } else {
                        break;
                    }
                }
            }

            // ---- separator ----
            if i == n {
                return true;
            }
            if bytes[i] != b'.' {
                return false; // `t,u`, `t(`, `t'`, … — not a plain name
            }
            i += 1;
        }
    }

    /// Stage-0 partitioning: rewrite a child
    /// `CREATE TABLE [IF NOT EXISTS] [schema.]child PARTITION OF …` declaration
    /// into a plain empty-column `CREATE TABLE [IF NOT EXISTS] [schema.]child ()`
    /// that sqlparser 0.53 accepts (0.53 has no `PARTITION OF` grammar, so the
    /// original fails as "Expected: end of statement, found: PARTITION"). This
    /// only makes the statement parse; the parent-column clone happens later in
    /// the planner (the first layer with catalog access) keyed off
    /// [`Parser::extract_partition_of`] of the original SQL. Non-`PARTITION OF`
    /// SQL is returned unchanged.
    pub fn preprocess_partition_of(sql: &str) -> String {
        match Self::extract_partition_of(sql) {
            Some(spec) => {
                let ine = if spec.if_not_exists { "IF NOT EXISTS " } else { "" };
                let semi = if sql.trim_end().ends_with(';') { ";" } else { "" };
                format!("CREATE TABLE {ine}{child} (){semi}", child = spec.child)
            }
            None => sql.to_string(),
        }
    }

    /// Stage-0 partitioning: match `CREATE TABLE [IF NOT EXISTS]
    /// [schema.]child PARTITION OF [schema.]parent { FOR VALUES … | DEFAULT }
    /// [PARTITION BY …] [WITH (…)] [TABLESPACE …]` and capture the
    /// `(child, parent, bound)` reference. Returns `None` for any statement that
    /// is not a `CREATE TABLE … PARTITION OF …` child declaration — in
    /// particular a plain `CREATE TABLE t ()` or `CREATE TABLE t () INHERITS
    /// (…)` (no `PARTITION OF`) yields `None`, so the planner's empty-column
    /// disambiguation holds. Whitespace/newline tolerant, case-insensitive,
    /// quote-aware for the name tokens. Only plain `CREATE TABLE` is matched
    /// (not `TEMP`/`UNLOGGED`), the same deliberate scope as the sibling
    /// `preprocess_strip_inherits`.
    pub(crate) fn extract_partition_of(sql: &str) -> Option<PartitionOfSpec> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let after_create = Self::strip_kw(trimmed, "CREATE")?;
        let after_table = Self::strip_kw(after_create, "TABLE")?;
        let (after_head, if_not_exists) = match Self::strip_kw(after_table, "IF") {
            Some(rest) => {
                let rest = Self::strip_kw(rest, "NOT")?;
                let rest = Self::strip_kw(rest, "EXISTS")?;
                (rest, true)
            }
            None => (after_table, false),
        };
        let (child, after_child) = Self::read_object_name(after_head)?;
        let after_partition = Self::strip_kw(after_child, "PARTITION")?;
        let after_of = Self::strip_kw(after_partition, "OF")?;
        let (parent, after_parent) = Self::read_object_name(after_of)?;
        let bound_full = after_parent.trim();
        // A genuine child clause continues with FOR VALUES / DEFAULT; this guard
        // keeps a stray `PARTITION OF` in some other construct from mis-firing.
        if !(Self::starts_kw(bound_full, "FOR") || Self::starts_kw(bound_full, "DEFAULT")) {
            return None;
        }
        Some(PartitionOfSpec {
            if_not_exists,
            child,
            parent,
            bound: Self::trim_partition_of_bound(bound_full),
        })
    }

    /// Detect and split a PostgreSQL `CREATE SCHEMA <name> [element …]`
    /// statement that carries embedded schema elements, returning the schema
    /// name, `IF NOT EXISTS` flag, and each embedded element as a standalone,
    /// re-parseable SQL statement string. Returns `None` — leaving the statement
    /// untouched for the normal (sqlparser) path — for every input that is NOT a
    /// confident multi-element `CREATE SCHEMA`:
    ///
    /// * anything that does not begin `CREATE SCHEMA [IF NOT EXISTS] <name>`,
    /// * the BARE form with no trailing content (`CREATE SCHEMA foo` /
    ///   `CREATE SCHEMA foo;`) — the existing sqlparser path handles it,
    /// * trailing content that does not begin with a top-level `CREATE` keyword
    ///   (e.g. `AUTHORIZATION bob …`) — likewise deferred to sqlparser.
    ///
    /// SCOPE: only `CREATE` is recognized as an element-boundary keyword in this
    /// first version (the real-world corpus need is `CREATE TABLE` and
    /// `CREATE TABLE … PARTITION OF …` children). `GRANT` / `REVOKE` / other
    /// element kinds are deliberately NOT split here; a future extension that
    /// needs them adds their keyword to the depth-0 boundary scan below. This is
    /// pure text scanning — no sqlparser call — so each split piece is parsed
    /// normally later by the recursive execution path.
    ///
    /// Fail-safe: this function only ever returns a CONFIDENT correct split or
    /// `None`; it never emits a silently-wrong split.
    // Byte-scanner idiom mirrors `preprocess_strip_partition_by`: paren-depth
    // tracking, quote-span skipping, explicit word-boundary checks. Bounds are
    // guarded by `while i < n` plus `i + 6 <= n`.
    #[allow(clippy::indexing_slicing)]
    pub(crate) fn try_split_create_schema_elements(sql: &str) -> Option<CreateSchemaElementsSpec> {
        let trimmed = sql.trim();
        let after_create = Self::strip_kw(trimmed, "CREATE")?;
        let after_schema = Self::strip_kw(after_create, "SCHEMA")?;
        let (after_head, if_not_exists) = match Self::strip_kw(after_schema, "IF") {
            Some(rest) => {
                let rest = Self::strip_kw(rest, "NOT")?;
                let rest = Self::strip_kw(rest, "EXISTS")?;
                (rest, true)
            }
            None => (after_schema, false),
        };
        let (raw_name, after_name) = Self::read_object_name(after_head)?;

        // Trailing content after the schema name. A BARE `CREATE SCHEMA name`
        // (optionally `;`) has nothing here — defer to the existing sqlparser
        // path unchanged.
        let body = after_name.trim();
        if body.is_empty() || body == ";" {
            return None;
        }
        // The element list must begin with a `CREATE` keyword; anything else
        // (e.g. `AUTHORIZATION …`) is not an element list this pass handles.
        if !Self::starts_kw(body, "CREATE") {
            return None;
        }

        // Strip surrounding double-quotes off the schema name (`"foo"` → `foo`)
        // so the forced `search_path` entry matches how bare table names key.
        let schema_name = Self::unquote_ident(&raw_name);
        if schema_name.is_empty() {
            return None;
        }

        // Scan the body for successive top-level (paren-depth-0, unquoted)
        // `CREATE` keyword boundaries; each starts a new element.
        let bytes = body.as_bytes();
        let n = bytes.len();
        let mut starts: Vec<usize> = Vec::new();
        let mut i = 0usize;
        let mut depth = 0i32;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if c == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if c == b')' {
                depth -= 1;
                i += 1;
                continue;
            }
            if depth == 0
                && (c == b'C' || c == b'c')
                && i + 6 <= n
                && bytes[i..i + 6].eq_ignore_ascii_case(b"CREATE")
                && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
                && (i + 6 >= n || !(bytes[i + 6].is_ascii_alphanumeric() || bytes[i + 6] == b'_'))
            {
                starts.push(i);
                i += 6;
                continue;
            }
            i += 1;
        }

        // Defensive: `starts_kw` above already proved the body begins with
        // `CREATE`, so there is at least one boundary and it sits at offset 0.
        if starts.is_empty() || starts[0] != 0 {
            return None;
        }

        let mut elements = Vec::with_capacity(starts.len());
        for (idx, &start) in starts.iter().enumerate() {
            let end = if idx + 1 < starts.len() { starts[idx + 1] } else { n };
            // Trim whitespace and any trailing statement separator(s).
            let piece = body[start..end].trim().trim_end_matches(';').trim();
            if piece.is_empty() {
                return None;
            }
            elements.push(piece.to_string());
        }

        Some(CreateSchemaElementsSpec {
            schema_name,
            if_not_exists,
            elements,
        })
    }

    /// Strip a single pair of surrounding double-quotes off an identifier token
    /// and collapse any doubled `""` escapes, returning the logical name. A
    /// token with no surrounding quotes is returned verbatim.
    fn unquote_ident(tok: &str) -> String {
        let t = tok.trim();
        match t.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(inner) => inner.replace("\"\"", "\""),
            None => t.to_string(),
        }
    }

    /// Stage-0 partitioning: strip a parent `PARTITION BY RANGE|LIST|HASH (…)`
    /// clause (whole clause, balanced parens) off a `CREATE TABLE` so sqlparser
    /// 0.53 can parse the parent. 0.53 already accepts a single-column key
    /// (`PARTITION BY RANGE (a)`) but rejects multi-column / expression /
    /// opclass keys (`RANGE (a, (b+0))`, `HASH (a part_test_int4_ops)`);
    /// stripping the whole clause uniformly accepts them all, flattening the
    /// parent to a plain empty table (Stage-0: the parent holds no rows).
    /// Anything after the clause (`WITH (…)`, `TABLESPACE …`, `;`) is preserved.
    ///
    /// The scan matches only a `PARTITION BY {RANGE|LIST|HASH} (` at **paren
    /// depth 0** inside a `CREATE TABLE`, which excludes window
    /// `OVER (PARTITION BY …)` (always inside `OVER`'s parens, depth ≥ 1) even
    /// within a `CREATE TABLE … AS SELECT …`. Quote-aware, case-insensitive,
    /// whitespace/newline tolerant. Because [`Parser::parse`] only calls this on
    /// the post-failure fallback path, a single-column parent that already
    /// parses is never touched.
    // Byte-scanner idiom (bounds guarded by `while i < n` + explicit
    // `i + k <= n` checks), matching the sibling `preprocess_strip_inherits`.
    #[allow(clippy::indexing_slicing)]
    pub fn preprocess_strip_partition_by(sql: &str) -> String {
        if !crate::starts_with_icase(sql.trim_start(), "CREATE TABLE") {
            return sql.to_string();
        }
        // Cheap keyword pre-check before any byte walk.
        if !sql.to_ascii_uppercase().contains("PARTITION") {
            return sql.to_string();
        }
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let mut i = 0usize;
        let mut depth = 0i32;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if c == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if c == b')' {
                depth -= 1;
                i += 1;
                continue;
            }
            // `PARTITION` at depth 0 with a left word boundary.
            if depth == 0
                && (c == b'P' || c == b'p')
                && i + 9 <= n
                && bytes[i..i + 9].eq_ignore_ascii_case(b"PARTITION")
                && (i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            {
                // … whitespace … BY … whitespace … {RANGE|LIST|HASH} … '('
                let mut j = i + 9;
                let ws0 = j;
                while j < n && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j > ws0
                    && j + 2 <= n
                    && bytes[j..j + 2].eq_ignore_ascii_case(b"BY")
                    && (j + 2 >= n || !(bytes[j + 2].is_ascii_alphanumeric() || bytes[j + 2] == b'_'))
                {
                    let mut k = j + 2;
                    while k < n && bytes[k].is_ascii_whitespace() {
                        k += 1;
                    }
                    let strat_start = k;
                    while k < n && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
                        k += 1;
                    }
                    if sql[strat_start..k].eq_ignore_ascii_case("AUTO") {
                        let mut k2 = k;
                        while k2 < n && bytes[k2].is_ascii_whitespace() {
                            k2 += 1;
                        }
                        let s2 = k2;
                        while k2 < n && (bytes[k2].is_ascii_alphanumeric() || bytes[k2] == b'_') {
                            k2 += 1;
                        }
                        if sql[s2..k2].eq_ignore_ascii_case("LIST") {
                            k = k2;
                        }
                    }
                    let is_strategy = {
                        let s = &sql[strat_start..k];
                        s.eq_ignore_ascii_case("RANGE")
                            || s.eq_ignore_ascii_case("LIST")
                            || s.eq_ignore_ascii_case("HASH")
                            || s.eq_ignore_ascii_case("VECTOR")
                            || s.eq_ignore_ascii_case("REFERENCE")
                            || s.eq_ignore_ascii_case("HILBERT")
                            || s.eq_ignore_ascii_case("ZORDER")
                            || s.eq_ignore_ascii_case("COMMUNITY")
                            || s.eq_ignore_ascii_case("AUTO LIST")
                            || s.to_ascii_uppercase().starts_with("AUTO ")
                    };
                    if is_strategy {
                        let mut m = k;
                        while m < n && bytes[m].is_ascii_whitespace() {
                            m += 1;
                        }
                        if m < n && bytes[m] == b'(' {
                            if let Some(close) = Self::matching_paren_bytes(bytes, m) {
                                // Also drop the whitespace run before PARTITION.
                                let mut left = i;
                                while left > 0 && bytes[left - 1].is_ascii_whitespace() {
                                    left -= 1;
                                }
                                let mut out = String::with_capacity(n);
                                out.push_str(&sql[..left]);
                                out.push_str(&sql[close + 1..]);
                                return out;
                            }
                        }
                    }
                }
            }
            i += 1;
        }
        sql.to_string()
    }

    /// Strip a leading ASCII keyword `kw` (case-insensitive) from `s` (after
    /// leading whitespace), requiring a right word boundary, and return the
    /// remainder with leading whitespace trimmed. `None` if `s` does not start
    /// with the whole keyword as a distinct token.
    #[allow(clippy::indexing_slicing)] // kw is ASCII and `starts_with_icase` proved `s` starts with it.
    fn strip_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
        let s = s.trim_start();
        if !crate::starts_with_icase(s, kw) {
            return None;
        }
        let rest = &s[kw.len()..];
        if let Some(c) = rest.chars().next() {
            if c.is_alphanumeric() || c == '_' {
                return None;
            }
        }
        Some(rest.trim_start())
    }

    /// `starts_with_icase` plus a right word boundary — tests a clause's leading
    /// keyword without consuming it.
    #[allow(clippy::indexing_slicing)] // kw is ASCII and `starts_with_icase` proved `s` starts with it.
    fn starts_kw(s: &str, kw: &str) -> bool {
        let s = s.trim_start();
        if !crate::starts_with_icase(s, kw) {
            return false;
        }
        match s[kw.len()..].chars().next() {
            Some(c) => !(c.is_alphanumeric() || c == '_'),
            None => true,
        }
    }

    /// Read one object-name token from the front of `s` (after leading
    /// whitespace): a possibly schema-qualified, possibly double-quoted
    /// identifier, terminated by ASCII whitespace at quote depth 0. Returns the
    /// raw token (verbatim, quotes preserved) and the remaining slice.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`; slices are on ASCII boundaries.
    fn read_object_name(s: &str) -> Option<(String, &str)> {
        let s = s.trim_start();
        let bytes = s.as_bytes();
        let n = bytes.len();
        if n == 0 {
            return None;
        }
        let mut i = 0usize;
        let mut in_quote = false;
        while i < n {
            let c = bytes[i];
            if c == b'"' {
                if in_quote {
                    // Doubled "" is an embedded quote — stay inside.
                    if i + 1 < n && bytes[i + 1] == b'"' {
                        i += 2;
                        continue;
                    }
                    in_quote = false;
                } else {
                    in_quote = true;
                }
                i += 1;
                continue;
            }
            if !in_quote && c.is_ascii_whitespace() {
                break;
            }
            i += 1;
        }
        if i == 0 {
            return None;
        }
        Some((s[..i].to_string(), &s[i..]))
    }

    /// Trim a trailing sub-partition / storage tail (`PARTITION BY …`,
    /// `TABLESPACE …`) off a captured bound clause, leaving the `FOR VALUES …`
    /// / `DEFAULT` text (which may itself contain a `WITH (MODULUS …,
    /// REMAINDER …)` HASH bound — so `WITH` is deliberately NOT a cut point).
    /// Scans at paren depth 0, outside quotes. The result is recorded verbatim
    /// and never interpreted at Stage 0.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`; slices are on ASCII boundaries.
    fn trim_partition_of_bound(bound: &str) -> String {
        let bytes = bound.as_bytes();
        let n = bytes.len();
        let mut i = 0usize;
        let mut depth = 0i32;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if c == b'(' {
                depth += 1;
                i += 1;
                continue;
            }
            if c == b')' {
                depth -= 1;
                i += 1;
                continue;
            }
            if depth == 0 && c.is_ascii_whitespace() {
                let mut ws_end = i;
                while ws_end < n && bytes[ws_end].is_ascii_whitespace() {
                    ws_end += 1;
                }
                let rest = &bound[ws_end..];
                if Self::starts_kw(rest, "PARTITION") || Self::starts_kw(rest, "TABLESPACE") {
                    return bound[..i].trim_end().to_string();
                }
                i = ws_end;
                continue;
            }
            i += 1;
        }
        bound.trim_end().to_string()
    }

    /// If `bytes[i]` opens a `'`/`"` quoted span, return the index just past its
    /// closing quote (a doubled quote is an escape); otherwise return `i`.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while k < n`; `i` is a valid caller index.
    fn skip_quoted_span(bytes: &[u8], i: usize) -> usize {
        let n = bytes.len();
        let q = bytes[i];
        if q != b'\'' && q != b'"' {
            return i;
        }
        let mut k = i + 1;
        while k < n {
            if bytes[k] == q {
                k += 1;
                if k < n && bytes[k] == q {
                    k += 1;
                    continue;
                }
                return k;
            }
            k += 1;
        }
        k
    }

    /// Index of the `)` matching the `(` at `open`, honoring quoted spans.
    /// `None` if unbalanced.
    #[allow(clippy::indexing_slicing)] // Byte cursor bounded by `while i < n`.
    fn matching_paren_bytes(bytes: &[u8], open: usize) -> Option<usize> {
        let n = bytes.len();
        let mut depth = 0i32;
        let mut i = open;
        while i < n {
            let c = bytes[i];
            if c == b'\'' || c == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if c == b'(' {
                depth += 1;
            } else if c == b')' {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            i += 1;
        }
        None
    }

    /// Convert DECIMAL type to NUMERIC for sqlparser compatibility
    ///
    /// Converts: DECIMAL, DECIMAL(p), DECIMAL(p,s) → NUMERIC, NUMERIC(p), NUMERIC(p,s)
    ///
    /// This allows SQLite DECIMAL syntax to work with PostgreSQL parser.
    /// Both types represent arbitrary-precision numbers in HeliosDB.
    pub fn preprocess_decimal_to_numeric(sql: &str) -> String {
        // LINEAR. The previous implementation called `slice.to_uppercase()` on
        // the ENTIRE remaining statement at EVERY character position — O(n^2)
        // with a full allocation per step. A 500-row `INSERT ... VALUES` of
        // VECTOR(384) literals is ~1.45 MB of SQL, so that was ~10^12 bytes of
        // work: the "60 s per statement" in the PGConf.Brasil 2026 capture, on
        // a path every statement pays before it is even parsed.
        //
        // Fast exit: no `decimal` substring at all (case-insensitive) — true for
        // essentially every INSERT — costs one scan and zero allocation.
        let bytes = sql.as_bytes();
        if !bytes.windows(7).any(|w| w.eq_ignore_ascii_case(b"DECIMAL")) {
            return sql.to_string();
        }
        let mut result = String::with_capacity(sql.len());
        let n = bytes.len();
        let mut i = 0;
        // Quote-aware: never rewrite inside '...' (with '' escapes) or "...".
        while let Some(&b) = bytes.get(i) {
            if b == b'\'' {
                let start = i;
                i += 1;
                while let Some(&cb) = bytes.get(i) {
                    if cb == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
                if let Some(seg) = sql.get(start..i) {
                    result.push_str(seg);
                }
                continue;
            }
            if b == b'"' {
                let start = i;
                i += 1;
                while bytes.get(i).is_some_and(|&cb| cb != b'"') {
                    i += 1;
                }
                i = (i + 1).min(n);
                if let Some(seg) = sql.get(start..i) {
                    result.push_str(seg);
                }
                continue;
            }
            if bytes
                .get(i..i.saturating_add(7))
                .is_some_and(|s| s.eq_ignore_ascii_case(b"DECIMAL"))
            {
                let word_start = i == 0
                    || !bytes
                        .get(i - 1)
                        .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_');
                let word_end = !bytes
                    .get(i + 7)
                    .is_some_and(|&c| c.is_ascii_alphanumeric() || c == b'_');
                if word_start && word_end {
                    result.push_str("NUMERIC");
                    i += 7;
                    continue;
                }
            }
            let ch_len = match b {
                0..=0x7F => 1,
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            }
            .min(n - i);
            result.push_str(&sql[i..i + ch_len]);
            i += ch_len;
        }
        result
    }

    /// Parse CREATE DATABASE BRANCH statement
    ///
    /// Syntax variations:
    /// - CREATE DATABASE BRANCH `<name>` FROM `<parent>` AS OF NOW
    /// - CREATE DATABASE BRANCH `<name>` PARENT `<parent>` AS OF NOW
    /// - CREATE BRANCH `<name>` AS OF NOW
    /// - CREATE DATABASE BRANCH IF NOT EXISTS `<name>` FROM `<parent>` AS OF NOW
    /// - CREATE DATABASE BRANCH `<name>` WITH (option = value)
    fn parse_branch_name_token<'a>(input: &'a str, err_msg: &str) -> Result<(String, &'a str)> {
        let after = Self::skip_branch_blanks(input);
        let (name, used) = if let Some(rest) = after.strip_prefix('\'') {
            let close = rest
                .find('\'')
                .ok_or_else(|| Error::query_execution("BRANCH: unterminated quoted branch name"))?;
            (rest.get(..close).unwrap_or("").to_string(), 1 + close + 1)
        } else if let Some(rest) = after.strip_prefix('"') {
            let close = rest
                .find('"')
                .ok_or_else(|| Error::query_execution("BRANCH: unterminated double-quoted branch name"))?;
            (rest.get(..close).unwrap_or("").to_string(), 1 + close + 1)
        } else {
            let end = after
                .find(|c: char| c.is_whitespace() || c == ';' || c == '(')
                .unwrap_or(after.len());
            (after.get(..end).unwrap_or("").to_string(), end)
        };
        if name.is_empty() {
            return Err(Error::query_execution(err_msg));
        }
        Ok((name, after.get(used..).unwrap_or("")))
    }

    pub fn parse_create_branch_sql(sql: &str) -> Result<(String, Option<String>, String, Option<String>, bool)> {
        let (branch_name, parent, as_of_clause, with_options, if_not_exists, _) =
            Self::parse_create_branch_sql_with_mode(sql)?;
        Ok((branch_name, parent, as_of_clause, with_options, if_not_exists))
    }

    /// Parse `CREATE [SOFT|HARD|EAGER|ADAPTIVE|EPHEMERAL] [DATABASE] BRANCH ...`,
    /// also returning any optional leading mode verb.
    #[allow(clippy::type_complexity)]
    pub fn parse_create_branch_sql_with_mode(
        sql: &str,
    ) -> Result<(
        String,
        Option<String>,
        String,
        Option<String>,
        bool,
        Option<crate::storage::BranchStorageMode>,
    )> {
        let (verb_mode, after_branch) = Self::strip_create_branch_prefix(sql)
            .ok_or_else(|| Error::query_execution("Expected CREATE BRANCH statement"))?;

        let mut after_create = Self::skip_branch_blanks(after_branch);
        let if_not_exists = if crate::starts_with_icase(after_create, "IF ") {
            let after_if = Self::skip_branch_blanks(after_create.get(3..).unwrap_or(""));
            if crate::starts_with_icase(after_if, "NOT ") {
                let after_not = Self::skip_branch_blanks(after_if.get(4..).unwrap_or(""));
                if crate::starts_with_icase(after_not, "EXISTS") {
                    let after_clause = after_not.get(6..).unwrap_or("");
                    if !after_clause.is_empty() && after_clause.chars().next().is_some_and(|c| c.is_whitespace()) {
                        after_create = Self::skip_branch_blanks(after_clause);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };

        let (branch_name, remainder) =
            Self::parse_branch_name_token(after_create, "CREATE BRANCH requires a branch name")?;

        let (parent, as_of_clause, with_options) = Self::parse_create_branch_clauses(remainder)?;

        Ok((
            branch_name,
            parent,
            as_of_clause,
            with_options,
            if_not_exists,
            verb_mode,
        ))
    }

    /// Parse `ALTER [DATABASE] BRANCH <name> {DETACH [TABLE t1, ...] [WAIT] | SET (...)}`.
    pub fn parse_alter_branch_sql(sql: &str) -> Result<super::logical_plan::LogicalPlan> {
        use super::logical_plan::{AlterBranchAction, LogicalPlan};
        let after_branch =
            Self::strip_alter_branch_prefix(sql).ok_or_else(|| Error::sql_parse("Expected ALTER BRANCH statement"))?;
        let (branch_name, remainder) =
            Self::parse_branch_name_token(after_branch, "ALTER BRANCH requires a branch name")?;
        let mut rest = Self::skip_branch_blanks(remainder);
        let word_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        let verb = rest.get(..word_end).unwrap_or("");
        rest = Self::skip_branch_blanks(rest.get(word_end..).unwrap_or(""));

        if verb.eq_ignore_ascii_case("DETACH") {
            let mut tables: Option<Vec<String>> = None;
            let mut wait = false;
            loop {
                rest = Self::skip_branch_blanks(rest);
                if rest.is_empty() || rest.starts_with(';') {
                    Self::refuse_branch_statement_tail("ALTER BRANCH", rest)?;
                    break;
                }
                let kw_end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
                let kw = rest.get(..kw_end).unwrap_or("");
                if kw.eq_ignore_ascii_case("WAIT") {
                    if wait {
                        return Err(Error::sql_parse("ALTER BRANCH DETACH: duplicate WAIT"));
                    }
                    wait = true;
                    rest = Self::skip_branch_blanks(rest.get(kw_end..).unwrap_or(""));
                    Self::refuse_branch_statement_tail("ALTER BRANCH", rest)?;
                    break;
                } else if kw.eq_ignore_ascii_case("TABLE") || kw.eq_ignore_ascii_case("TABLES") {
                    if tables.is_some() {
                        return Err(Error::sql_parse("ALTER BRANCH DETACH: duplicate TABLE clause"));
                    }
                    let mut parsed_tables = Vec::new();
                    rest = Self::skip_branch_blanks(rest.get(kw_end..).unwrap_or(""));
                    loop {
                        rest = Self::skip_branch_blanks(rest);
                        if rest.is_empty() || rest.starts_with(';') {
                            break;
                        }
                        let (tok, after_tok) = if let Some(inner_rest) = rest.strip_prefix('"') {
                            let close = inner_rest
                                .find('"')
                                .ok_or_else(|| Error::sql_parse("ALTER BRANCH DETACH: unterminated identifier"))?;
                            let t = inner_rest.get(..close).unwrap_or("").trim().to_string();
                            (t, inner_rest.get(close + 1..).unwrap_or(""))
                        } else if let Some(inner_rest) = rest.strip_prefix('\'') {
                            let close = inner_rest
                                .find('\'')
                                .ok_or_else(|| Error::sql_parse("ALTER BRANCH DETACH: unterminated string"))?;
                            let t = inner_rest.get(..close).unwrap_or("").trim().to_string();
                            (t, inner_rest.get(close + 1..).unwrap_or(""))
                        } else {
                            let tend = rest
                                .find(|c: char| c.is_whitespace() || c == ',' || c == ';')
                                .unwrap_or(rest.len());
                            let t = rest.get(..tend).unwrap_or("").trim().to_string();
                            (t, rest.get(tend..).unwrap_or(""))
                        };
                        if tok.eq_ignore_ascii_case("WAIT") && parsed_tables.is_empty() {
                            return Err(Error::sql_parse(
                                "ALTER BRANCH DETACH TABLE requires at least one table name",
                            ));
                        }
                        if tok.eq_ignore_ascii_case("WAIT") {
                            break;
                        }
                        if tok.is_empty() {
                            return Err(Error::sql_parse(
                                "ALTER BRANCH DETACH TABLE requires at least one table name",
                            ));
                        }
                        parsed_tables.push(tok);
                        let after_comma = Self::skip_branch_blanks(after_tok);
                        if let Some(next_item) = after_comma.strip_prefix(',') {
                            rest = Self::skip_branch_blanks(next_item);
                            if rest.is_empty() || rest.starts_with(';') {
                                return Err(Error::sql_parse("ALTER BRANCH DETACH TABLE: trailing comma"));
                            }
                            continue;
                        }
                        rest = after_comma;
                        break;
                    }
                    if parsed_tables.is_empty() {
                        return Err(Error::sql_parse(
                            "ALTER BRANCH DETACH TABLE requires at least one table name",
                        ));
                    }
                    tables = Some(parsed_tables);
                } else {
                    return Err(Error::sql_parse(format!(
                        "ALTER BRANCH DETACH: unexpected '{kw}' (expected TABLE or WAIT)"
                    )));
                }
            }
            return Ok(LogicalPlan::AlterBranch {
                branch_name,
                action: AlterBranchAction::Detach { tables, wait },
            });
        }

        if verb.eq_ignore_ascii_case("SET") {
            let options = Self::skip_branch_blanks(rest);
            let end = if options.starts_with('(') {
                Self::find_matching_paren(options)
                    .map(|close| close + 1)
                    .ok_or_else(|| Error::sql_parse("ALTER BRANCH SET: unmatched parenthesis"))?
            } else {
                let trimmed = options.trim_end();
                trimmed.strip_suffix(';').unwrap_or(trimmed).len()
            };
            let list = options.get(..end).unwrap_or("").trim();
            if list.is_empty() {
                return Err(Error::sql_parse("ALTER BRANCH SET requires options"));
            }
            Self::refuse_branch_statement_tail("ALTER BRANCH", options.get(end..).unwrap_or(""))?;
            let parsed_opts = super::phase3::branching::BranchingParser::parse_alter_branch_options(list)?;
            return Ok(LogicalPlan::AlterBranch {
                branch_name,
                action: AlterBranchAction::Set(parsed_opts),
            });
        }

        Err(Error::sql_parse("ALTER BRANCH: expected DETACH or SET (...)"))
    }

    /// What follows the name in CREATE [DATABASE] BRANCH, word by word, separated by
    /// any whitespace: `FROM <p>` or `PARENT <p>`, `AS OF <point>`, `WITH <options>`,
    /// each at most once. Anything else is refused. A search for `"FROM "` with one
    /// space used to miss `FROM<newline>p`, and a clause nothing recognised was
    /// ignored, so either way the branch silently forked from the session's branch
    /// (sprinter 6bc4a4040eb7).
    ///
    /// AS OF is OPTIONAL and defaults to NOW. The documented grammar
    /// (`CREATE DATABASE BRANCH x FROM main;`) omits it; through v4.29.0 that form
    /// was rejected with "CREATE BRANCH requires AS OF clause". A PRESENT but empty
    /// clause is still an error, and `parse_as_of_clause` judges what is in it.
    fn parse_create_branch_clauses(clauses: &str) -> Result<(Option<String>, String, Option<String>)> {
        fn skip_blanks(mut text: &str) -> &str {
            loop {
                text = text.trim_start();
                if let Some(comment) = text.strip_prefix("--") {
                    text = comment.find('\n').map_or("", |end| &comment[end..]);
                } else if let Some(comment) = text.strip_prefix("/*") {
                    text = comment.find("*/").map_or("", |end| &comment[end + 2..]);
                } else {
                    return text;
                }
            }
        }
        fn next_word(text: &str) -> (&str, &str) {
            let text = skip_blanks(text);
            let end = text.find(|c: char| c.is_whitespace() || c == '(').unwrap_or(text.len());
            text.split_at(end)
        }
        /// Where the AS OF point ends: at the next clause keyword outside a literal.
        fn end_of_as_of(text: &str) -> usize {
            let mut quote = None;
            let mut at_word_start = true;
            for (position, c) in text.char_indices() {
                match quote {
                    Some(open) => {
                        if c == open {
                            quote = None;
                        }
                    }
                    None if c == '\'' || c == '"' => quote = Some(c),
                    None if at_word_start => {
                        let (word, _) = next_word(&text[position..]);
                        if ["WITH", "FROM", "PARENT"].iter().any(|k| word.eq_ignore_ascii_case(k)) {
                            return position;
                        }
                    }
                    None => {}
                }
                at_word_start = c.is_whitespace();
            }
            text.len()
        }
        let twice = |clause: &str| Error::query_execution(format!("CREATE BRANCH: more than one {clause} clause"));

        let (mut parent_clause, mut as_of_clause, mut with_options) = (None, None, None);
        let mut rest = skip_blanks(clauses).trim_end();
        rest = rest.strip_suffix(';').unwrap_or(rest).trim_end();
        while !rest.is_empty() {
            let (word, after) = next_word(rest);
            let upper = word.to_ascii_uppercase();
            match upper.as_str() {
                "FROM" | "PARENT" => {
                    if parent_clause.is_some() {
                        return Err(twice("FROM/PARENT"));
                    }
                    let (name, after_name) = next_word(after);
                    if name.is_empty() {
                        return Err(Error::query_execution(format!(
                            "CREATE BRANCH: {upper} requires a branch name"
                        )));
                    }
                    parent_clause = Some(name.to_string());
                    rest = skip_blanks(after_name);
                }
                "AS" => {
                    let (of, after_of) = next_word(after);
                    if !of.eq_ignore_ascii_case("OF") {
                        return Err(Error::query_execution(format!(
                            "CREATE BRANCH: expected AS OF, found AS {of}"
                        )));
                    }
                    if as_of_clause.is_some() {
                        return Err(twice("AS OF"));
                    }
                    let after_of = skip_blanks(after_of);
                    let end = end_of_as_of(after_of);
                    let point = after_of[..end].trim();
                    if point.is_empty() {
                        return Err(Error::query_execution("CREATE BRANCH requires valid AS OF clause"));
                    }
                    as_of_clause = Some(point.to_string());
                    rest = skip_blanks(&after_of[end..]);
                }
                "WITH" => {
                    if with_options.is_some() {
                        return Err(twice("WITH"));
                    }
                    let options = skip_blanks(after);
                    // A parenthesised list ends at its parenthesis; what follows is
                    // still a clause. A bare `a = b` list runs to the end.
                    let end = if options.starts_with('(') {
                        Self::find_matching_paren(options)
                            .map(|close| close + 1)
                            .ok_or_else(|| Error::query_execution("CREATE BRANCH: unmatched parenthesis in WITH"))?
                    } else {
                        options.len()
                    };
                    let list = options[..end].trim();
                    if list.is_empty() {
                        return Err(Error::query_execution("CREATE BRANCH: WITH requires options"));
                    }
                    with_options = Some(list.to_string());
                    rest = skip_blanks(&options[end..]);
                }
                _ => {
                    return Err(Error::query_execution(format!(
                        "CREATE BRANCH: unexpected '{word}': expected FROM, PARENT, AS OF or WITH"
                    )));
                }
            }
        }
        let parent = parent_clause.filter(|name: &String| !name.eq_ignore_ascii_case("CURRENT"));
        Ok((parent, as_of_clause.unwrap_or_else(|| "NOW".to_string()), with_options))
    }

    /// Parse DROP DATABASE BRANCH statement
    ///
    /// Syntax variations:
    /// - DROP DATABASE BRANCH `<name>`
    /// - DROP BRANCH [IF EXISTS] `<name>`
    pub fn parse_drop_branch_sql(sql: &str) -> Result<(String, bool)> {
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Skip DROP [DATABASE] BRANCH
        let name_start = if upper.starts_with("DROP DATABASE BRANCH") {
            "DROP DATABASE BRANCH".len()
        } else {
            "DROP BRANCH".len()
        };

        let mut remaining = cleaned[name_start..].trim_start();

        // Check for IF EXISTS
        let if_exists = if remaining.to_uppercase().starts_with("IF EXISTS") {
            remaining = remaining[9..].trim_start(); // "IF EXISTS".len() = 9
            true
        } else {
            false
        };

        // Extract branch name
        let name_end = remaining
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(remaining.len());
        let branch_name = remaining[..name_end].trim().to_string();

        if branch_name.is_empty() {
            return Err(Error::query_execution("DROP BRANCH requires a branch name"));
        }

        // v10.1: nothing may follow the name but `;` and comments. `DROP BRANCH
        // b4 PLEASE` used to drop b4.
        Self::refuse_branch_statement_tail("DROP BRANCH", remaining.get(name_end..).unwrap_or(""))?;

        Ok((branch_name, if_exists))
    }

    /// Parse `RESET [DATABASE] BRANCH [<name>] [KEEP SNAPSHOT]` (`N-L08`).
    pub fn parse_reset_branch_sql(sql: &str) -> Result<(Option<String>, bool)> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let mut words = trimmed.split_ascii_whitespace();
        let _ = words.next(); // RESET
        if let Some(kw) = words.next() {
            if kw.eq_ignore_ascii_case("DATABASE") {
                let _ = words.next(); // BRANCH
            }
        }
        let rest: Vec<&str> = words.collect();
        let mut branch_name = None;
        let mut keep_snapshot = false;
        let mut idx = 0usize;
        while let Some(&tok) = rest.get(idx) {
            if tok.eq_ignore_ascii_case("KEEP") {
                let Some(&next) = rest.get(idx + 1) else {
                    return Err(Error::query_execution("RESET BRANCH: expected SNAPSHOT after KEEP"));
                };
                if !next.eq_ignore_ascii_case("SNAPSHOT") {
                    return Err(Error::query_execution(format!(
                        "RESET BRANCH: expected SNAPSHOT after KEEP, found '{next}'"
                    )));
                }
                keep_snapshot = true;
                idx += 2;
            } else if branch_name.is_none() {
                branch_name = Some(tok.trim_matches('"').to_string());
                idx += 1;
            } else {
                return Err(Error::query_execution(format!(
                    "RESET BRANCH: unexpected token '{tok}'"
                )));
            }
        }
        Ok((branch_name, keep_snapshot))
    }

    /// Parse MERGE DATABASE BRANCH statement
    ///
    /// Syntax:
    /// - MERGE DATABASE BRANCH `<source>` INTO `<target>` [WITH options]
    /// - MERGE BRANCH `<source>` INTO `<target>` [WITH options]
    pub fn parse_merge_branch_sql(sql: &str) -> Result<(String, String, Option<String>)> {
        // `MERGE BRANCH x ABORT` never gets here: the branch statement gate answers
        // it first (`EmbeddedDatabase::classify_branch_statement`).
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Skip MERGE [DATABASE] BRANCH
        let name_start = if upper.starts_with("MERGE DATABASE BRANCH") {
            "MERGE DATABASE BRANCH".len()
        } else {
            "MERGE BRANCH".len()
        };

        let after_merge = cleaned[name_start..].trim_start();

        // Extract source branch name
        let source_end = after_merge
            .find(|c: char| c.is_whitespace())
            .unwrap_or(after_merge.len());
        let source = after_merge[..source_end].to_string();

        if source.is_empty() {
            return Err(Error::query_execution("MERGE BRANCH requires source branch name"));
        }

        // Find INTO keyword
        let remaining = after_merge[source_end..].trim_start();
        let upper_remaining = remaining.to_uppercase();

        if !upper_remaining.starts_with("INTO") {
            return Err(Error::query_execution("MERGE BRANCH requires INTO keyword"));
        }

        let after_into = remaining[4..].trim_start(); // "INTO".len() = 4

        // Extract target branch name
        let target_end = after_into
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(after_into.len());
        let target = after_into[..target_end].to_string();

        if target.is_empty() {
            return Err(Error::query_execution("MERGE BRANCH requires target branch name"));
        }

        // v10.1: after the target only `WITH <options>`, `;` and comments.
        // This used to search the rest of the statement for the substring
        // WITH and ignore everything else, so `MERGE BRANCH dev INTO main
        // CHECK` and `... DRY RUN` performed the real merge.
        let tail = Self::skip_branch_blanks(after_into.get(target_end..).unwrap_or(""));
        let with_options = match tail.get(..4) {
            Some(word)
                if word.eq_ignore_ascii_case("WITH")
                    && tail
                        .get(4..)
                        .unwrap_or("")
                        .chars()
                        .next()
                        .is_none_or(|c| c.is_whitespace() || c == '(') =>
            {
                let options = Self::skip_branch_blanks(tail.get(4..).unwrap_or(""));
                let end = if options.starts_with('(') {
                    Self::find_matching_paren(options)
                        .map(|close| close + 1)
                        .ok_or_else(|| Error::sql_parse("MERGE BRANCH: unmatched parenthesis in WITH"))?
                } else {
                    // A bare `a = b` list runs to the end, less a `;`.
                    let trimmed = options.trim_end();
                    trimmed.strip_suffix(';').unwrap_or(trimmed).len()
                };
                let list = options.get(..end).unwrap_or("").trim();
                if list.is_empty() {
                    return Err(Error::sql_parse("MERGE BRANCH: WITH requires options"));
                }
                Self::refuse_branch_statement_tail("MERGE BRANCH", options.get(end..).unwrap_or(""))?;
                Some(list.to_string())
            }
            _ => {
                Self::refuse_branch_statement_tail("MERGE BRANCH", tail)?;
                None
            }
        };
        let _ = upper_remaining;

        Ok((source, target, with_options))
    }

    /// Skip whitespace and `--` / `/* */` comments.
    fn skip_branch_blanks(mut text: &str) -> &str {
        loop {
            text = text.trim_start();
            if let Some(comment) = text.strip_prefix("--") {
                text = comment.find('\n').map_or("", |end| &comment[end..]);
            } else if let Some(comment) = text.strip_prefix("/*") {
                text = comment.find("*/").map_or("", |end| &comment[end + 2..]);
            } else {
                return text;
            }
        }
    }

    /// v10.1: a branch statement's tail may hold only an optional `;` and
    /// comments; anything else is a 42601 syntax error, raised before the
    /// statement changes anything.
    fn refuse_branch_statement_tail(statement: &str, tail: &str) -> Result<()> {
        let rest = Self::skip_branch_blanks(tail);
        let rest = Self::skip_branch_blanks(rest.strip_prefix(';').unwrap_or(rest));
        if rest.is_empty() {
            return Ok(());
        }
        let word: String = rest.chars().take_while(|c| !c.is_whitespace()).take(40).collect();
        Err(Error::sql_parse(format!(
            "{statement}: syntax error at or near \"{word}\": unexpected words after the statement"
        )))
    }

    /// Parse USE BRANCH statement
    ///
    /// Syntax:
    /// - USE BRANCH `<name>`
    /// - USE DATABASE BRANCH `<name>`
    pub fn parse_use_branch_sql(sql: &str) -> Result<String> {
        // Word-based, like `is_use_branch` (sprinter 6bc4a4040eb7, B1 fix
        // pass): the old byte-offset slicing assumed exactly one space between
        // the keywords and could slice into the middle of a character. Comments go
        // first, as `parse` drops them: they are no words (B4 fix pass).
        let uncommented = Self::strip_sql_comments(sql);
        let trimmed = uncommented.trim();
        let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed);
        let mut words = trimmed.split_whitespace();
        let _use = words.next();
        let mut keyword = words.next();
        if keyword.is_some_and(|word| word.eq_ignore_ascii_case("DATABASE")) {
            keyword = words.next();
        }
        if !keyword.is_some_and(|word| word.eq_ignore_ascii_case("BRANCH")) {
            return Err(Error::query_execution("USE BRANCH requires a branch name"));
        }
        let branch_name = words
            .next()
            .map(|word| word.trim_end_matches(';').to_string())
            .unwrap_or_default();

        if branch_name.is_empty() {
            return Err(Error::query_execution("USE BRANCH requires a branch name"));
        }
        // Sprinter 6bc4a4040eb7 (B4 fix pass): it used to answer success and ignore them.
        if let Some(extra) = words.next() {
            return Err(Error::sql_parse(format!(
                "syntax error at or near \"{extra}\": USE BRANCH takes one branch name"
            )));
        }

        Ok(branch_name)
    }

    // === HA Switchover SQL Detection and Parsing (ha-tier1 feature) ===

    /// Check if SQL is a SWITCHOVER TO statement
    #[cfg(feature = "ha-tier1")]
    pub fn is_switchover(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SWITCHOVER TO") || upper.starts_with("HA SWITCHOVER TO")
    }

    /// Check if SQL is a SWITCHOVER CHECK statement
    #[cfg(feature = "ha-tier1")]
    pub fn is_switchover_check(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SWITCHOVER CHECK") || upper.starts_with("HA SWITCHOVER CHECK")
    }

    /// Check if SQL is a SHOW CLUSTER STATUS statement
    #[cfg(feature = "ha-tier1")]
    pub fn is_cluster_status(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SHOW CLUSTER STATUS")
            || upper.starts_with("SHOW HA STATUS")
            || upper.starts_with("SHOW REPLICATION STATUS")
    }

    /// Parse SWITCHOVER TO statement to extract target node ID
    ///
    /// Syntax:
    /// - SWITCHOVER TO '<node-uuid>'
    /// - SWITCHOVER TO node_alias
    /// - HA SWITCHOVER TO '<node-uuid>'
    #[cfg(feature = "ha-tier1")]
    pub fn parse_switchover_sql(sql: &str) -> Result<String> {
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Find position after SWITCHOVER TO
        let to_pos = upper
            .find("TO ")
            .ok_or_else(|| Error::query_execution("SWITCHOVER statement requires TO clause"))?;

        let after_to = cleaned[to_pos + 3..].trim_start();

        // Extract node identifier - may be quoted or unquoted
        let node_id = if after_to.starts_with('\'') || after_to.starts_with('"') {
            // Quoted identifier
            let quote_char = if after_to.starts_with('\'') { '\'' } else { '"' };
            let end_quote = after_to[1..]
                .find(quote_char)
                .ok_or_else(|| Error::query_execution("Unterminated quote in node identifier"))?;
            after_to[1..=end_quote].to_string()
        } else {
            // Unquoted identifier
            let end_pos = after_to
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(after_to.len());
            after_to[..end_pos].to_string()
        };

        if node_id.is_empty() {
            return Err(Error::query_execution(
                "SWITCHOVER TO requires a target node identifier",
            ));
        }

        Ok(node_id)
    }

    /// Parse SWITCHOVER CHECK statement to extract target node ID
    ///
    /// Syntax:
    /// - SWITCHOVER CHECK '<node-uuid>'
    /// - SWITCHOVER CHECK node_alias
    /// - HA SWITCHOVER CHECK '<node-uuid>'
    #[cfg(feature = "ha-tier1")]
    pub fn parse_switchover_check_sql(sql: &str) -> Result<String> {
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Find position after SWITCHOVER CHECK
        let check_pos = upper
            .find("CHECK ")
            .ok_or_else(|| Error::query_execution("SWITCHOVER CHECK statement malformed"))?;

        let after_check = cleaned[check_pos + 6..].trim_start();
        // Spec R3b: `SWITCHOVER CHECK TO '<target>'` names the target as
        // `SWITCHOVER TO` does; the `TO` is optional.
        let after_check = match after_check.get(..3) {
            Some(word) if word.eq_ignore_ascii_case("TO ") => after_check.get(3..).unwrap_or_default().trim_start(),
            _ => after_check,
        };

        // Extract node identifier - may be quoted or unquoted
        let node_id = if after_check.starts_with('\'') || after_check.starts_with('"') {
            // Quoted identifier
            let quote_char = if after_check.starts_with('\'') { '\'' } else { '"' };
            let end_quote = after_check[1..]
                .find(quote_char)
                .ok_or_else(|| Error::query_execution("Unterminated quote in node identifier"))?;
            after_check[1..=end_quote].to_string()
        } else {
            // Unquoted identifier
            let end_pos = after_check
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(after_check.len());
            after_check[..end_pos].to_string()
        };

        if node_id.is_empty() {
            return Err(Error::query_execution(
                "SWITCHOVER CHECK requires a target node identifier",
            ));
        }

        Ok(node_id)
    }

    /// Check if SQL is a SET NODE ALIAS statement
    #[cfg(feature = "ha-tier1")]
    pub fn is_set_node_alias(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SET NODE ALIAS")
    }

    /// Check if SQL is a SHOW TOPOLOGY statement
    #[cfg(feature = "ha-tier1")]
    pub fn is_show_topology(sql: &str) -> bool {
        let upper = sql.trim().to_uppercase();
        upper.starts_with("SHOW TOPOLOGY") || upper.starts_with("DESCRIBE CLUSTER")
    }

    /// Parse SET NODE ALIAS statement
    ///
    /// Syntax:
    /// - SET NODE ALIAS 'my-alias' FOR 'node-uuid'
    /// - SET NODE ALIAS 'my-alias' FOR node_alias
    /// - SET NODE ALIAS NULL FOR 'node-uuid' (removes alias)
    #[cfg(feature = "ha-tier1")]
    pub fn parse_set_node_alias_sql(sql: &str) -> Result<(String, Option<String>)> {
        let cleaned = sql.trim().to_string();
        let upper = cleaned.to_uppercase();

        // Verify structure: SET NODE ALIAS <alias> FOR <node-id>
        if !upper.starts_with("SET NODE ALIAS") {
            return Err(Error::query_execution("Invalid SET NODE ALIAS syntax"));
        }

        // Find positions
        let alias_start = "SET NODE ALIAS".len();
        let for_pos = upper
            .find(" FOR ")
            .ok_or_else(|| Error::query_execution("SET NODE ALIAS requires FOR clause"))?;

        // Extract alias (between SET NODE ALIAS and FOR)
        let alias_part = cleaned[alias_start..for_pos].trim();
        let alias = if alias_part.to_uppercase() == "NULL" {
            None
        } else if alias_part.starts_with('\'') || alias_part.starts_with('"') {
            let quote_char = if alias_part.starts_with('\'') { '\'' } else { '"' };
            let end_quote = alias_part[1..]
                .find(quote_char)
                .ok_or_else(|| Error::query_execution("Unterminated quote in alias"))?;
            Some(alias_part[1..=end_quote].to_string())
        } else {
            Some(alias_part.to_string())
        };

        // Extract node identifier (after FOR)
        let after_for = cleaned[for_pos + 5..].trim();
        let node_id = if after_for.starts_with('\'') || after_for.starts_with('"') {
            let quote_char = if after_for.starts_with('\'') { '\'' } else { '"' };
            let end_quote = after_for[1..]
                .find(quote_char)
                .ok_or_else(|| Error::query_execution("Unterminated quote in node identifier"))?;
            after_for[1..=end_quote].to_string()
        } else {
            let end_pos = after_for
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(after_for.len());
            after_for[..end_pos].to_string()
        };

        if node_id.is_empty() {
            return Err(Error::query_execution(
                "SET NODE ALIAS requires a node identifier after FOR",
            ));
        }

        Ok((node_id, alias))
    }

    fn contains_kw_icase(sql: &str, kw: &[u8]) -> bool {
        if kw.is_empty() || sql.len() < kw.len() {
            return false;
        }
        sql.as_bytes().windows(kw.len()).any(|w| w.eq_ignore_ascii_case(kw))
    }

    /// Rewrite `CONNECTION LIMIT [=] -1` on `CREATE`/`ALTER` `ROLE`/`USER` to
    /// `CONNECTION LIMIT 99999999999999999999` because `sqlparser 0.53` requires
    /// an unsigned numeric literal token on `CONNECTION LIMIT`.
    #[allow(clippy::indexing_slicing)]
    fn preprocess_role_connection_limit(sql: &str) -> std::borrow::Cow<'_, str> {
        if !sql.contains('-')
            || !(Self::contains_kw_icase(sql, b"ROLE") || Self::contains_kw_icase(sql, b"USER"))
            || !Self::contains_kw_phrase(sql, b"CONNECTION LIMIT")
        {
            return std::borrow::Cow::Borrowed(sql);
        }
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let skip_ws = |mut k: usize| {
            while k < n && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            k
        };
        let is_ident = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80;
        let mut out = String::with_capacity(n + 16);
        let mut copied = 0usize;
        let mut i = 0usize;
        while i < n {
            let b = bytes[i];
            if b == b'\'' || b == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if b == b'$' {
                if let Some(after) = Self::skip_dollar_quoted(bytes, i) {
                    i = after;
                    continue;
                }
            }
            if Self::kw_at(bytes, i, b"CONNECTION") {
                let k1 = skip_ws(i + b"CONNECTION".len());
                if Self::kw_at(bytes, k1, b"LIMIT") {
                    let mut k2 = skip_ws(k1 + b"LIMIT".len());
                    if k2 < n && bytes[k2] == b'=' {
                        k2 = skip_ws(k2 + 1);
                    }
                    if k2 + 1 < n
                        && bytes[k2] == b'-'
                        && bytes[k2 + 1] == b'1'
                        && (k2 + 2 >= n || !is_ident(bytes[k2 + 2]))
                    {
                        out.push_str(&sql[copied..i]);
                        out.push_str("CONNECTION LIMIT 99999999999999999999");
                        copied = k2 + 2;
                        i = copied;
                        continue;
                    }
                }
            }
            i += 1;
        }
        if copied == 0 {
            return std::borrow::Cow::Borrowed(sql);
        }
        out.push_str(&sql[copied..]);
        std::borrow::Cow::Owned(out)
    }

    /// Map PostgreSQL `DROP ROUTINE [IF EXISTS] ...` to `DROP FUNCTION ...`.
    #[allow(clippy::indexing_slicing)]
    fn preprocess_drop_routine(sql: &str) -> std::borrow::Cow<'_, str> {
        if !Self::contains_kw_phrase(sql, b"DROP ROUTINE") {
            return std::borrow::Cow::Borrowed(sql);
        }
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let mut out = String::with_capacity(n);
        let mut copied = 0usize;
        let mut i = 0usize;
        while i < n {
            let b = bytes[i];
            if b == b'\'' || b == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if b == b'$' {
                if let Some(after) = Self::skip_dollar_quoted(bytes, i) {
                    i = after;
                    continue;
                }
            }
            if Self::kw_at(bytes, i, b"DROP") {
                let mut k = i + b"DROP".len();
                while k < n && bytes[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k > i + b"DROP".len() && Self::kw_at(bytes, k, b"ROUTINE") {
                    out.push_str(&sql[copied..k]);
                    out.push_str("FUNCTION");
                    copied = k + b"ROUTINE".len();
                    i = copied;
                    continue;
                }
            }
            i += 1;
        }
        if copied == 0 {
            return std::borrow::Cow::Borrowed(sql);
        }
        out.push_str(&sql[copied..]);
        std::borrow::Cow::Owned(out)
    }

    /// Strip PostgreSQL FK `MATCH FULL | MATCH SIMPLE | MATCH PARTIAL` after
    /// `REFERENCES <table>[(cols)]` in `CREATE TABLE` / `ALTER TABLE`.
    #[allow(clippy::indexing_slicing)]
    fn preprocess_fk_match_clause(sql: &str) -> std::borrow::Cow<'_, str> {
        if !Self::contains_kw_icase(sql, b"REFERENCES") || !Self::contains_kw_icase(sql, b"MATCH") {
            return std::borrow::Cow::Borrowed(sql);
        }
        if !(Self::contains_kw_icase(sql, b"CREATE") || Self::contains_kw_icase(sql, b"ALTER")) {
            return std::borrow::Cow::Borrowed(sql);
        }
        let bytes = sql.as_bytes();
        let n = bytes.len();
        let skip_ws = |mut k: usize| {
            while k < n && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            k
        };
        let mut out = String::with_capacity(n);
        let mut copied = 0usize;
        let mut i = 0usize;
        while i < n {
            let b = bytes[i];
            if b == b'\'' || b == b'"' {
                i = Self::skip_quoted_span(bytes, i);
                continue;
            }
            if b == b'$' {
                if let Some(after) = Self::skip_dollar_quoted(bytes, i) {
                    i = after;
                    continue;
                }
            }
            if Self::kw_at(bytes, i, b"REFERENCES") {
                let name_start = skip_ws(i + b"REFERENCES".len());
                if name_start > i + b"REFERENCES".len() {
                    if let Some(name_end) = Self::object_name_end(bytes, name_start) {
                        let mut after_ref = skip_ws(name_end);
                        if after_ref < n && bytes[after_ref] == b'(' {
                            if let Some(close) = Self::matching_paren_bytes(bytes, after_ref) {
                                after_ref = skip_ws(close + 1);
                            }
                        }
                        if Self::kw_at(bytes, after_ref, b"MATCH") {
                            let mode_start = skip_ws(after_ref + b"MATCH".len());
                            let mode_len = if Self::kw_at(bytes, mode_start, b"FULL") {
                                Some(4)
                            } else if Self::kw_at(bytes, mode_start, b"SIMPLE") {
                                Some(6)
                            } else if Self::kw_at(bytes, mode_start, b"PARTIAL") {
                                Some(7)
                            } else {
                                None
                            };
                            if let Some(mlen) = mode_len {
                                out.push_str(&sql[copied..after_ref]);
                                // Ensure whitespace separation if MATCH wasn't preceded by whitespace.
                                if !sql[..after_ref].ends_with(char::is_whitespace) {
                                    out.push(' ');
                                }
                                copied = mode_start + mlen;
                                i = copied;
                                continue;
                            }
                        }
                    }
                }
            }
            i += 1;
        }
        if copied == 0 {
            return std::borrow::Cow::Borrowed(sql);
        }
        out.push_str(&sql[copied..]);
        std::borrow::Cow::Owned(out)
    }

    /// Normalize PostgreSQL `CREATE DATABASE <name> WITH OWNER ... ENCODING ...
    /// TABLESPACE ... CONNECTION LIMIT ...` into `CREATE DATABASE <name>` when all
    /// trailing clauses are recognized PostgreSQL CREATE DATABASE options.
    #[allow(clippy::indexing_slicing)]
    fn preprocess_create_database_with(sql: &str) -> std::borrow::Cow<'_, str> {
        if !Self::contains_kw_phrase(sql, b"CREATE DATABASE") {
            return std::borrow::Cow::Borrowed(sql);
        }
        let toks = crate::sql::sql_scan::tokens(sql);
        let mut stmts = Vec::new();
        let mut start = 0usize;
        for tok in &toks {
            if tok.depth == 0 && tok.is_punct(sql, ';') {
                if let Some(piece) = sql.get(start..tok.start) {
                    let trimmed = piece.trim();
                    if !trimmed.is_empty() {
                        stmts.push(trimmed);
                    }
                }
                start = tok.end;
            }
        }
        if let Some(tail) = sql.get(start..) {
            let trimmed = tail.trim();
            if !trimmed.is_empty() {
                stmts.push(trimmed);
            }
        }
        if stmts.is_empty() {
            return std::borrow::Cow::Borrowed(sql);
        }
        let mut changed = false;
        let mut rebuilt = Vec::with_capacity(stmts.len());
        for stmt in stmts {
            if let Some(simplified) = Self::simplify_create_database_stmt(stmt) {
                changed = true;
                rebuilt.push(simplified);
            } else {
                rebuilt.push(stmt.to_string());
            }
        }
        if changed {
            std::borrow::Cow::Owned(rebuilt.join("; "))
        } else {
            std::borrow::Cow::Borrowed(sql)
        }
    }

    #[allow(clippy::indexing_slicing)]
    fn simplify_create_database_stmt(stmt: &str) -> Option<String> {
        let trimmed = stmt.trim();
        let bytes = trimmed.as_bytes();
        let n = bytes.len();
        let skip_ws = |mut k: usize| {
            while k < n && bytes[k].is_ascii_whitespace() {
                k += 1;
            }
            k
        };
        if !Self::kw_at(bytes, 0, b"CREATE") {
            return None;
        }
        let mut k = skip_ws(b"CREATE".len());
        if !Self::kw_at(bytes, k, b"DATABASE") {
            return None;
        }
        k = skip_ws(k + b"DATABASE".len());
        if Self::kw_at(bytes, k, b"BRANCH") {
            return None;
        }
        let mut prefix = String::from("CREATE DATABASE ");
        if Self::kw_at(bytes, k, b"IF") {
            let k_not = skip_ws(k + 2);
            if Self::kw_at(bytes, k_not, b"NOT") {
                let k_ex = skip_ws(k_not + 3);
                if Self::kw_at(bytes, k_ex, b"EXISTS") {
                    prefix.push_str("IF NOT EXISTS ");
                    k = skip_ws(k_ex + 6);
                }
            }
        }
        let name_end = Self::object_name_end(bytes, k)?;
        let db_name = &trimmed[k..name_end];
        if db_name.eq_ignore_ascii_case("BRANCH") {
            return None;
        }
        let tail = trimmed[name_end..].trim();
        if tail.is_empty() {
            return None;
        }
        // Validate every trailing option is a legitimate PG CREATE DATABASE clause.
        let mut pos = skip_ws(name_end);
        if Self::kw_at(bytes, pos, b"WITH") {
            pos = skip_ws(pos + 4);
        }
        const VALID_DB_OPTS: &[&[u8]] = &[
            b"OWNER",
            b"TEMPLATE",
            b"ENCODING",
            b"STRATEGY",
            b"LC_COLLATE",
            b"LC_CTYPE",
            b"BUILTIN_LOCALE",
            b"ICU_LOCALE",
            b"ICU_RULES",
            b"LOCALE_PROVIDER",
            b"LOCALE",
            b"TABLESPACE",
            b"ALLOW_CONNECTIONS",
            b"IS_TEMPLATE",
            b"OID",
        ];
        while pos < n {
            if Self::kw_at(bytes, pos, b"CONNECTION") {
                pos = skip_ws(pos + b"CONNECTION".len());
                if !Self::kw_at(bytes, pos, b"LIMIT") {
                    return None;
                }
                pos = skip_ws(pos + b"LIMIT".len());
            } else {
                let kw = VALID_DB_OPTS.iter().find(|kw| Self::kw_at(bytes, pos, kw))?;
                pos = skip_ws(pos + kw.len());
            }
            if pos < n && bytes[pos] == b'=' {
                pos = skip_ws(pos + 1);
            }
            if pos >= n {
                return None;
            }
            if bytes[pos] == b'\'' || bytes[pos] == b'"' {
                pos = Self::skip_quoted_span(bytes, pos);
            } else {
                if bytes[pos] == b'-' {
                    pos += 1;
                }
                let start_v = pos;
                while pos < n && !bytes[pos].is_ascii_whitespace() {
                    pos += 1;
                }
                if pos == start_v {
                    return None;
                }
            }
            pos = skip_ws(pos);
        }
        prefix.push_str(db_name);
        Some(prefix)
    }

    /// Skip a `$tag$...$tag$` literal starting at `bytes[start] == b'$'`.
    #[allow(clippy::indexing_slicing)]
    fn skip_dollar_quoted(bytes: &[u8], start: usize) -> Option<usize> {
        let n = bytes.len();
        if start >= n || bytes[start] != b'$' {
            return None;
        }
        let mut k = start + 1;
        if k < n && bytes[k].is_ascii_digit() {
            return None; // positional parameter like $1
        }
        while k < n && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_') {
            k += 1;
        }
        if k >= n || bytes[k] != b'$' {
            return None;
        }
        let tag = &bytes[start..=k];
        let mut scan = k + 1;
        while scan + tag.len() <= n {
            if &bytes[scan..scan + tag.len()] == tag {
                return Some(scan + tag.len());
            }
            scan += 1;
        }
        Some(n)
    }
}

/// Which ALTER SEQUENCE clause a regex match represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeqClauseKind {
    Restart,
    Increment,
    MinValue,
    MaxValue,
    Cache,
    Cycle,
    Start,
    As,
    OwnedBy,
}

/// Parsed `ALTER SEQUENCE [IF EXISTS] <name> <actions...>`.
///
/// Each `Option` is `None` when the corresponding clause was absent. The
/// doubly-wrapped fields encode a tri-state:
/// * `restart`: `None` = no RESTART; `Some(None)` = `RESTART` (to start);
///   `Some(Some(n))` = `RESTART WITH n`.
/// * `min_value`/`max_value`: `Some(Some(n))` = explicit value; `Some(None)`
///   = `NO MINVALUE`/`NO MAXVALUE` (reset to the type/sign default).
/// * `owned_by`: `Some(Some((t, c)))` = `OWNED BY t.c`; `Some(None)` =
///   `OWNED BY NONE`.
///
/// The executor applies only the present actions to the persisted definition.
#[derive(Debug, Clone, PartialEq, Default, serde::Serialize, serde::Deserialize)]
pub struct AlterSequenceAction {
    pub name: String,
    pub if_exists: bool,
    pub restart: Option<Option<i64>>,
    pub increment: Option<i64>,
    pub min_value: Option<Option<i64>>,
    pub max_value: Option<Option<i64>>,
    pub cache: Option<i64>,
    pub cycle: Option<bool>,
    pub start_value: Option<i64>,
    pub owned_by: Option<Option<(String, String)>>,
    pub data_type: Option<String>,
}

impl Default for Parser {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    /// sprinter 6bc4a4040eb7 (B1 fix pass): `USE [DATABASE] BRANCH <name>` is
    /// recognised by WORDS. MySQL's `USE branchoffice` is a database, not
    /// `USE BRANCH office`; `USE branches` and a bare `USE branch` are plain
    /// `USE <db>` statements.
    #[test]
    fn use_branch_is_recognised_by_words() {
        for sql in [
            "USE BRANCH b",
            "use branch b;",
            "USE DATABASE BRANCH b",
            "USE   BRANCH\tb",
        ] {
            assert!(Parser::is_use_branch(sql), "{sql:?}");
            assert_eq!(Parser::parse_use_branch_sql(sql).unwrap(), "b", "{sql:?}");
        }
        let not_branch = [
            "USE branchoffice",
            "USE branches",
            "USE branch",
            "USE branch;",
            "USE mydb",
            "UPDATE t",
        ];
        for sql in not_branch {
            assert!(!Parser::is_use_branch(sql), "{sql:?} must not be a branch statement");
        }
    }

    /// The method of `CREATE INDEX … USING …` is taken out of its own statement
    /// only, and no other clause goes with it.
    #[test]
    fn create_index_using_leaves_the_rest_of_the_text() {
        for (sql, text, method) in [
            (
                "CREATE INDEX i ON t(a) USING btree WHERE a > 0",
                "CREATE INDEX i ON t(a) WHERE a > 0;",
                "btree",
            ),
            (
                "CREATE INDEX i ON t(a) USING btree; SELECT 1",
                "CREATE INDEX i ON t(a); SELECT 1",
                "btree",
            ),
            (
                "CREATE INDEX i ON t(a) USING btree COMMENT 'x'",
                "CREATE INDEX i ON t(a);",
                "btree",
            ),
            (
                "CREATE INDEX i ON t(a) USING btree TABLESPACE fast; SELECT 1",
                "CREATE INDEX i ON t(a); SELECT 1",
                "btree",
            ),
            (
                "CREATE INDEX i ON t(a) USING btree TABLESPACE fast WHERE a > 0",
                "CREATE INDEX i ON t(a) WHERE a > 0;",
                "btree",
            ),
            (
                "CREATE INDEX i ON t(a) USING hnsw WITH (m = 8)",
                "CREATE INDEX i ON t(a) WITH (m = 8);",
                "hnsw",
            ),
            (
                "CREATE TABLE t (v INT); CREATE INDEX using_i ON t USING hnsw (v)",
                "CREATE TABLE t (v INT); CREATE INDEX using_i ON t (v);",
                "hnsw",
            ),
        ] {
            assert!(Parser::is_create_index_using(sql), "{sql}");
            assert_eq!(
                Parser::preprocess_create_index_using(sql),
                (text.to_string(), Some(method.to_string())),
                "{sql}"
            );
        }
        assert!(!Parser::is_create_index_using(
            "CREATE INDEX i ON t(a); SELECT 1 FROM t JOIN u USING (a)"
        ));
    }

    #[test]
    fn test_parse_select() {
        let parser = Parser::new();
        let result = parser.parse_one("SELECT id, name FROM users WHERE id = 1");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_create_table() {
        let parser = Parser::new();
        let result = parser.parse_one("CREATE TABLE users (id SERIAL PRIMARY KEY, name TEXT NOT NULL)");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_insert() {
        let parser = Parser::new();
        let result = parser.parse_one("INSERT INTO users (name, email) VALUES ('Alice', 'alice@example.com')");
        assert!(result.is_ok());
    }

    #[test]
    fn test_parse_error() {
        let parser = Parser::new();
        let result = parser.parse_one("SELECT FROM");
        assert!(result.is_err());
    }

    /// `preprocess_mv_with_options` — the trailing-`WITH` canonicalization that makes
    /// the documented `CREATE MATERIALIZED VIEW … AS <query> WITH (auto_refresh = true)`
    /// spelling actually reach the option list instead of being swallowed as an MSSQL
    /// table hint.
    #[allow(clippy::panic)]
    mod mv_with_options {
        use super::*;

        /// Options reached the planner as a non-empty `CreateTableOptions`.
        fn parsed_options(sql: &str) -> Vec<String> {
            let parser = Parser::new();
            match parser.parse_one(sql).expect("statement must parse") {
                Statement::CreateView { options, .. } => match options {
                    sqlparser::ast::CreateTableOptions::With(opts)
                    | sqlparser::ast::CreateTableOptions::Options(opts) => opts
                        .iter()
                        .map(|o| match o {
                            sqlparser::ast::SqlOption::KeyValue { key, value } => format!("{key}={value}"),
                            other => format!("{other:?}"),
                        })
                        .collect(),
                    sqlparser::ast::CreateTableOptions::None => vec![],
                },
                other => panic!("expected CreateView, got {other:?}"),
            }
        }

        #[test]
        fn trailing_with_is_moved_before_as() {
            let out = Parser::preprocess_mv_with_options(
                "CREATE MATERIALIZED VIEW mv_sum AS SELECT SUM(amount) AS total FROM base WITH (auto_refresh = true)",
            );
            assert_eq!(
                out,
                "CREATE MATERIALIZED VIEW mv_sum WITH (auto_refresh = true) AS SELECT SUM(amount) AS total FROM base"
            );
        }

        #[test]
        fn trailing_with_keeps_the_statement_terminator() {
            let out = Parser::preprocess_mv_with_options(
                "CREATE MATERIALIZED VIEW v AS SELECT a FROM t WITH (auto_refresh = true, max_cpu_percent = 15);",
            );
            assert_eq!(
                out,
                "CREATE MATERIALIZED VIEW v WITH (auto_refresh = true, max_cpu_percent = 15) AS SELECT a FROM t;"
            );
        }

        /// Regression pin for the defect: WITHOUT the rewrite sqlparser reports an
        /// EMPTY option list for the documented spelling. WITH it, the options arrive.
        #[test]
        fn trailing_with_options_reach_the_parser() {
            assert_eq!(
                parsed_options(
                    "CREATE MATERIALIZED VIEW mv_sum AS SELECT SUM(amount) AS total FROM base WITH (auto_refresh = true)"
                ),
                vec!["auto_refresh=true".to_string()]
            );
        }

        #[test]
        fn pre_as_form_is_already_canonical_and_untouched() {
            let sql = "CREATE MATERIALIZED VIEW v WITH (auto_refresh = true) AS SELECT a FROM t";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
            assert_eq!(parsed_options(sql), vec!["auto_refresh=true".to_string()]);
        }

        #[test]
        fn does_not_fire_on_a_plain_select_with_a_cte() {
            let sql = "WITH c AS (SELECT 1) SELECT * FROM c";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
        }

        #[test]
        fn does_not_fire_when_the_view_query_contains_a_cte() {
            let sql = "CREATE MATERIALIZED VIEW v AS WITH c AS (SELECT a FROM t) SELECT * FROM c";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
        }

        #[test]
        fn does_not_fire_on_a_with_inside_a_string_literal() {
            let sql = "CREATE MATERIALIZED VIEW v AS SELECT a FROM t WHERE note = 'WITH (auto_refresh = true)'";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
        }

        /// A genuine MSSQL table hint has no `=`, so it must keep parsing exactly as
        /// it does today rather than becoming an (invalid) option list.
        #[test]
        fn does_not_fire_on_a_table_hint() {
            let sql = "CREATE MATERIALIZED VIEW v AS SELECT a FROM t WITH (NOLOCK)";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
            assert_eq!(parsed_options(sql), Vec::<String>::new());
        }

        #[test]
        fn does_not_fire_on_non_mv_statements() {
            let sql = "CREATE VIEW v AS SELECT a FROM t WITH (auto_refresh = true)";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
        }

        #[test]
        fn does_not_fire_on_if_not_exists_which_is_pre_parsed_elsewhere() {
            let sql = "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT a FROM t WITH (auto_refresh = true)";
            assert_eq!(Parser::preprocess_mv_with_options(sql), sql);
        }

        // ---- parse_create_materialized_view_sql (the IF NOT EXISTS pre-parse) ----

        #[test]
        fn if_not_exists_extracts_trailing_options() {
            let (name, query, if_not_exists, options) = Parser::parse_create_materialized_view_sql(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_sum AS SELECT SUM(amount) FROM base WITH (auto_refresh = true)",
            )
            .expect("must parse");
            assert_eq!(name, "mv_sum");
            assert_eq!(query, "SELECT SUM(amount) FROM base");
            assert!(if_not_exists);
            assert_eq!(options.as_deref(), Some("auto_refresh = true"));
        }

        /// §1.3: a pre-`AS` option list used to be glued onto the view NAME.
        #[test]
        fn if_not_exists_extracts_pre_as_options_without_corrupting_the_name() {
            let (name, query, if_not_exists, options) = Parser::parse_create_materialized_view_sql(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS mv_sum WITH (auto_refresh = true) AS SELECT SUM(amount) FROM base",
            )
            .expect("must parse");
            assert_eq!(name, "mv_sum");
            assert_eq!(query, "SELECT SUM(amount) FROM base");
            assert!(if_not_exists);
            assert_eq!(options.as_deref(), Some("auto_refresh = true"));
        }

        #[test]
        fn if_not_exists_without_options_is_unchanged() {
            let (name, query, if_not_exists, options) = Parser::parse_create_materialized_view_sql(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT a FROM t",
            )
            .expect("must parse");
            assert_eq!(name, "v");
            assert_eq!(query, "SELECT a FROM t");
            assert!(if_not_exists);
            assert_eq!(options, None);
        }

        #[test]
        fn if_not_exists_leaves_a_table_hint_in_the_query() {
            let (_name, query, _ine, options) = Parser::parse_create_materialized_view_sql(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS SELECT a FROM t WITH (NOLOCK)",
            )
            .expect("must parse");
            assert_eq!(query, "SELECT a FROM t WITH (NOLOCK)");
            assert_eq!(options, None);
        }

        // ---- ALTER MATERIALIZED VIEW option validation ----

        #[test]
        fn alter_validates_auto_refresh_as_boolean() {
            let (name, opts) =
                Parser::parse_alter_materialized_view_sql("ALTER MATERIALIZED VIEW v SET (auto_refresh = true)")
                    .expect("must parse");
            assert_eq!(name, "v");
            assert_eq!(opts.get("auto_refresh").map(String::as_str), Some("true"));

            assert!(
                Parser::parse_alter_materialized_view_sql("ALTER MATERIALIZED VIEW v SET (auto_refresh = yes)")
                    .is_err(),
                "auto_refresh must reject a non-boolean value"
            );
        }
    }

    // Stage-0 PARTITION BY / PARTITION OF / ATTACH-DETACH pre-parse rewrites.
    mod partition_stage0 {
        use super::*;

        // ---- preprocess_strip_partition_by (parent, whole-clause strip) ----

        #[test]
        fn strips_single_column_range_key() {
            assert_eq!(
                Parser::preprocess_strip_partition_by("CREATE TABLE t (a int) PARTITION BY RANGE (a)"),
                "CREATE TABLE t (a int)"
            );
        }

        #[test]
        fn strips_multi_column_and_expression_keys() {
            assert_eq!(
                Parser::preprocess_strip_partition_by("CREATE TABLE t (a int, b int) PARTITION BY RANGE (a, b)"),
                "CREATE TABLE t (a int, b int)"
            );
            // Nested/expression key must balance correctly.
            assert_eq!(
                Parser::preprocess_strip_partition_by("CREATE TABLE t (a int, b int) PARTITION BY RANGE (a, (b+0))"),
                "CREATE TABLE t (a int, b int)"
            );
            assert_eq!(
                Parser::preprocess_strip_partition_by("CREATE TABLE t (a text) PARTITION BY LIST (lower(a))"),
                "CREATE TABLE t (a text)"
            );
        }

        #[test]
        fn strips_opclass_token_in_hash_key() {
            assert_eq!(
                Parser::preprocess_strip_partition_by(
                    "CREATE TABLE t (a int) PARTITION BY HASH (a part_test_int4_ops)"
                ),
                "CREATE TABLE t (a int)"
            );
        }

        #[test]
        fn preserves_trailing_with_and_tablespace_and_semicolon() {
            assert_eq!(
                Parser::preprocess_strip_partition_by(
                    "CREATE TABLE t (a int) PARTITION BY LIST (a) WITH (fillfactor = 70);"
                ),
                "CREATE TABLE t (a int) WITH (fillfactor = 70);"
            );
            assert_eq!(
                Parser::preprocess_strip_partition_by("CREATE TABLE t (a int) PARTITION BY RANGE (a) TABLESPACE ts1"),
                "CREATE TABLE t (a int) TABLESPACE ts1"
            );
        }

        #[test]
        fn tolerates_newlines_and_case() {
            assert_eq!(
                Parser::preprocess_strip_partition_by("create table t (a int)\n  partition by range (a)"),
                "create table t (a int)"
            );
        }

        #[test]
        fn does_not_touch_window_over_partition_by_in_ctas() {
            // The window PARTITION BY lives inside OVER(...) at paren depth ≥ 1
            // and must be left byte-identical.
            let sql = "CREATE TABLE t AS SELECT rank() OVER (PARTITION BY a ORDER BY b) FROM s";
            assert_eq!(Parser::preprocess_strip_partition_by(sql), sql);
        }

        #[test]
        fn passthrough_without_partition_syntax() {
            let a = "CREATE TABLE t (a int, b text)";
            assert_eq!(Parser::preprocess_strip_partition_by(a), a);
            let b = "SELECT * FROM t WHERE a = 1";
            assert_eq!(Parser::preprocess_strip_partition_by(b), b);
        }

        // ---- preprocess_partition_of (child rewrite to empty-column CREATE) ----

        #[test]
        fn rewrites_for_values_forms() {
            assert_eq!(
                Parser::preprocess_partition_of(
                    "CREATE TABLE parted_si_p_even PARTITION OF parted_si FOR VALUES IN (0)"
                ),
                "CREATE TABLE parted_si_p_even ()"
            );
            assert_eq!(
                Parser::preprocess_partition_of(
                    "CREATE TABLE c PARTITION OF p FOR VALUES FROM (0) TO (10) WITH (autovacuum_enabled = false)"
                ),
                "CREATE TABLE c ()"
            );
            assert_eq!(
                Parser::preprocess_partition_of(
                    "create table part_aa_bb partition of list_parted FOR VALUES IN ('aa', 'bb')"
                ),
                "CREATE TABLE part_aa_bb ()"
            );
        }

        #[test]
        fn rewrites_multi_column_bounds() {
            assert_eq!(
                Parser::preprocess_partition_of(
                    "create table part1 partition of range_parted for values from ('a', 1) to ('a', 10)"
                ),
                "CREATE TABLE part1 ()"
            );
        }

        #[test]
        fn rewrites_default_and_default_subpartitioned() {
            assert_eq!(
                Parser::preprocess_partition_of("create table part_default partition of list_parted default"),
                "CREATE TABLE part_default ()"
            );
            // A DEFAULT child that is itself sub-partitioned: its own
            // PARTITION BY tail is dropped by the rewrite too.
            assert_eq!(
                Parser::preprocess_partition_of(
                    "create table part_default partition of list_parted default partition by range(b)"
                ),
                "CREATE TABLE part_default ()"
            );
        }

        #[test]
        fn rewrites_schema_qualified_and_if_not_exists_and_newlines() {
            assert_eq!(
                Parser::preprocess_partition_of(
                    "CREATE TABLE stats_import.part_child_1\n  PARTITION OF stats_import.part_parent\n  FOR VALUES FROM (0) TO (10)\n  WITH (autovacuum_enabled = false);"
                ),
                "CREATE TABLE stats_import.part_child_1 ();"
            );
            assert_eq!(
                Parser::preprocess_partition_of("CREATE TABLE IF NOT EXISTS c PARTITION OF p FOR VALUES IN (1)"),
                "CREATE TABLE IF NOT EXISTS c ()"
            );
        }

        #[test]
        fn does_not_touch_inherits_empty_columns() {
            // `CREATE TABLE fail () INHERITS (partitioned2)` has empty columns
            // but no PARTITION OF — it must be returned unchanged so the
            // planner's empty-column disambiguation stays correct.
            let sql = "CREATE TABLE fail () INHERITS (partitioned2)";
            assert_eq!(Parser::preprocess_partition_of(sql), sql);
            assert!(Parser::extract_partition_of(sql).is_none());
        }

        #[test]
        fn partition_of_passthrough_without_syntax() {
            let a = "CREATE TABLE t (a int)";
            assert_eq!(Parser::preprocess_partition_of(a), a);
            let b = "INSERT INTO t VALUES (1)";
            assert_eq!(Parser::preprocess_partition_of(b), b);
        }

        // ---- extract_partition_of (captured (child, parent, bound) spec) ----

        #[test]
        fn extract_captures_names_and_verbatim_bound() {
            let spec = Parser::extract_partition_of(
                "CREATE TABLE stats_import.part_child_1 PARTITION OF stats_import.part_parent FOR VALUES FROM (0) TO (10) WITH (autovacuum_enabled = false)"
            )
            .expect("spec");
            assert!(!spec.if_not_exists);
            assert_eq!(spec.child, "stats_import.part_child_1");
            assert_eq!(spec.parent, "stats_import.part_parent");
            // Verbatim bound keeps a trailing storage `WITH (…)` (never a cut
            // point, so HASH `FOR VALUES WITH (MODULUS …)` survives intact).
            assert_eq!(
                spec.bound,
                "FOR VALUES FROM (0) TO (10) WITH (autovacuum_enabled = false)"
            );

            let def =
                Parser::extract_partition_of("create table part_def partition of range_parted default").expect("spec");
            assert_eq!(def.parent, "range_parted");
            assert_eq!(def.bound, "default");
        }

        // ---- is_partition_attach_detach_statement (accept-as-no-op) ----

        #[test]
        fn detects_attach_detach_partition() {
            assert!(Parser::is_partition_attach_detach_statement(
                "alter table parted_copytest attach partition parted_copytest_a1 for values in(1)"
            ));
            assert!(Parser::is_partition_attach_detach_statement(
                "ALTER TABLE mlparted ATTACH PARTITION mlparted1 FOR VALUES FROM (1, 2) TO (1, 10)"
            ));
            assert!(Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t DETACH PARTITION c"
            ));
            assert!(Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t DETACH PARTITION c CONCURRENTLY"
            ));
            assert!(Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t DETACH PARTITION c FINALIZE"
            ));
            assert!(Parser::is_partition_attach_detach_statement(
                "ALTER INDEX idx ATTACH PARTITION idx_child"
            ));
        }

        #[test]
        fn ignores_non_attach_detach_alters_and_other_statements() {
            assert!(!Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t ADD COLUMN c int"
            ));
            assert!(!Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t RENAME TO t2"
            ));
            assert!(!Parser::is_partition_attach_detach_statement("SELECT * FROM t"));
            assert!(!Parser::is_partition_attach_detach_statement(
                "CREATE TABLE c PARTITION OF p DEFAULT"
            ));
        }

        // Strict-additive safety: the phrase inside a string literal or quoted
        // identifier must NOT trigger the no-op — a currently-passing ALTER
        // that stores the words as data (audit/DDL-logging schemas) mutates the
        // schema and must reach the real ALTER path, not be swallowed as 0 rows.
        #[test]
        fn phrase_inside_quotes_is_not_treated_as_partition_alter() {
            assert!(!Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t ADD COLUMN c int DEFAULT 'attach partition'"
            ));
            assert!(!Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t ADD CONSTRAINT ck CHECK (op <> 'DETACH PARTITION')"
            ));
            assert!(!Parser::is_partition_attach_detach_statement(
                "ALTER TABLE t RENAME COLUMN \"attach partition\" TO c"
            ));
        }

        // ---- parse() strip-and-reparse: only fires on failing SQL ----

        #[test]
        fn parse_accepts_child_partition_of_as_empty_columns() {
            let parser = Parser::new();
            let stmt = parser
                .parse_one("CREATE TABLE c PARTITION OF p FOR VALUES IN (1)")
                .expect("child parses");
            match stmt {
                sqlparser::ast::Statement::CreateTable(ct) => {
                    assert_eq!(ct.name.to_string(), "c");
                    assert!(
                        ct.columns.is_empty(),
                        "child rewrite yields empty columns for planner copy"
                    );
                }
                other => panic!("expected CreateTable, got {other:?}"),
            }
        }

        #[test]
        fn parse_accepts_multi_column_parent_key() {
            let parser = Parser::new();
            assert!(parser
                .parse_one("CREATE TABLE t (a int, b int) PARTITION BY RANGE (a, b)")
                .is_ok());
            // Single-column parent already parsed pre-change; still parses.
            assert!(parser
                .parse_one("CREATE TABLE t (a int) PARTITION BY RANGE (a)")
                .is_ok());
        }
    }

    // HA Switchover SQL tests (ha-tier1 feature)
    #[cfg(feature = "ha-tier1")]
    mod ha_tests {
        use super::*;

        #[test]
        fn test_is_switchover() {
            assert!(Parser::is_switchover("SWITCHOVER TO 'node-123'"));
            assert!(Parser::is_switchover("switchover to node-abc"));
            assert!(Parser::is_switchover("HA SWITCHOVER TO 'uuid-here'"));
            assert!(!Parser::is_switchover("SELECT * FROM nodes"));
            assert!(!Parser::is_switchover("SWITCHOVER CHECK 'node'"));
        }

        #[test]
        fn test_is_switchover_check() {
            assert!(Parser::is_switchover_check("SWITCHOVER CHECK 'node-123'"));
            assert!(Parser::is_switchover_check("switchover check node-abc"));
            assert!(Parser::is_switchover_check("HA SWITCHOVER CHECK 'uuid-here'"));
            assert!(!Parser::is_switchover_check("SWITCHOVER TO 'node'"));
        }

        #[test]
        fn test_is_cluster_status() {
            assert!(Parser::is_cluster_status("SHOW CLUSTER STATUS"));
            assert!(Parser::is_cluster_status("show cluster status"));
            assert!(Parser::is_cluster_status("SHOW HA STATUS"));
            assert!(Parser::is_cluster_status("SHOW REPLICATION STATUS"));
            assert!(!Parser::is_cluster_status("SELECT * FROM status"));
        }

        #[test]
        fn test_parse_switchover_quoted() {
            let result = Parser::parse_switchover_sql("SWITCHOVER TO 'node-uuid-123'");
            assert!(result.is_ok());
            assert_eq!(result.unwrap(), "node-uuid-123");
        }

        #[test]
        fn test_parse_switchover_unquoted() {
            let result = Parser::parse_switchover_sql("SWITCHOVER TO node_alias");
            assert!(result.is_ok());
            assert_eq!(result.unwrap(), "node_alias");
        }

        #[test]
        fn test_parse_switchover_check_quoted() {
            let result = Parser::parse_switchover_check_sql("SWITCHOVER CHECK 'target-node'");
            assert!(result.is_ok());
            assert_eq!(result.unwrap(), "target-node");
        }

        #[test]
        fn test_parse_switchover_check_to() {
            // Spec R3b: `SWITCHOVER CHECK TO '<target>'`.
            assert_eq!(
                Parser::parse_switchover_check_sql("SWITCHOVER CHECK TO 'target-node'").unwrap(),
                "target-node"
            );
            assert_eq!(
                Parser::parse_switchover_check_sql("switchover check to node_b").unwrap(),
                "node_b"
            );
        }

        #[test]
        fn test_parse_switchover_check_unquoted() {
            let result = Parser::parse_switchover_check_sql("SWITCHOVER CHECK my_standby");
            assert!(result.is_ok());
            assert_eq!(result.unwrap(), "my_standby");
        }
    }

    // ---- SEQ-3: ALTER SEQUENCE custom pre-parse path ---------------------
    mod alter_sequence {
        use super::*;

        #[test]
        fn detects_alter_sequence() {
            assert!(Parser::is_alter_sequence("ALTER SEQUENCE s RESTART"));
            assert!(Parser::is_alter_sequence("  alter sequence s INCREMENT BY 2"));
            assert!(!Parser::is_alter_sequence("ALTER TABLE t ADD COLUMN c INT"));
            assert!(!Parser::is_alter_sequence("CREATE SEQUENCE s"));
        }

        #[test]
        fn restart_bare_and_with_value() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s RESTART").unwrap();
            assert_eq!(a.name, "s");
            assert_eq!(a.restart, Some(None));

            let b = Parser::parse_alter_sequence("ALTER SEQUENCE s RESTART WITH 100").unwrap();
            assert_eq!(b.restart, Some(Some(100)));

            let c = Parser::parse_alter_sequence("ALTER SEQUENCE s RESTART 250").unwrap();
            assert_eq!(c.restart, Some(Some(250)));
        }

        #[test]
        fn if_exists_and_set_options_any_order() {
            // Options in an arbitrary order all parse (mirrors the
            // sqlparser-strictness the CREATE preprocess works around).
            let a = Parser::parse_alter_sequence(
                "ALTER SEQUENCE IF EXISTS s CYCLE CACHE 50 MAXVALUE 999 INCREMENT BY 7 MINVALUE 3 START WITH 3",
            )
            .unwrap();
            assert_eq!(a.name, "s");
            assert!(a.if_exists);
            assert_eq!(a.increment, Some(7));
            assert_eq!(a.min_value, Some(Some(3)));
            assert_eq!(a.max_value, Some(Some(999)));
            assert_eq!(a.cache, Some(50));
            assert_eq!(a.cycle, Some(true));
            assert_eq!(a.start_value, Some(3));
        }

        #[test]
        fn no_minvalue_no_maxvalue_no_cycle() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s NO MINVALUE NO MAXVALUE NO CYCLE").unwrap();
            assert_eq!(a.min_value, Some(None));
            assert_eq!(a.max_value, Some(None));
            assert_eq!(a.cycle, Some(false));
        }

        #[test]
        fn negative_values_and_increment_by_omitted_keyword() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s INCREMENT -1 MINVALUE -100 MAXVALUE -1").unwrap();
            assert_eq!(a.increment, Some(-1));
            assert_eq!(a.min_value, Some(Some(-100)));
            assert_eq!(a.max_value, Some(Some(-1)));
        }

        #[test]
        fn owned_by_table_col_and_none() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s OWNED BY orders.id").unwrap();
            assert_eq!(a.owned_by, Some(Some(("orders".to_string(), "id".to_string()))));

            let b = Parser::parse_alter_sequence("ALTER SEQUENCE s OWNED BY NONE").unwrap();
            assert_eq!(b.owned_by, Some(None));

            // Schema-qualified owner collapses public. and keeps the last two parts.
            let c = Parser::parse_alter_sequence("ALTER SEQUENCE s OWNED BY public.orders.id").unwrap();
            assert_eq!(c.owned_by, Some(Some(("orders".to_string(), "id".to_string()))));
        }

        #[test]
        fn as_type_clause() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s AS bigint").unwrap();
            assert_eq!(a.data_type, Some("bigint".to_string()));
            let b = Parser::parse_alter_sequence("ALTER SEQUENCE s AS smallint").unwrap();
            assert_eq!(b.data_type, Some("smallint".to_string()));
        }

        #[test]
        fn quoted_sequence_name() {
            let a = Parser::parse_alter_sequence(r#"ALTER SEQUENCE "MySeq" RESTART WITH 5"#).unwrap();
            // Quoted name keeps its case (matches normalize_ident).
            assert_eq!(a.name, "MySeq");
            assert_eq!(a.restart, Some(Some(5)));
        }

        #[test]
        fn trailing_semicolon_ok() {
            let a = Parser::parse_alter_sequence("ALTER SEQUENCE s RESTART WITH 9;").unwrap();
            assert_eq!(a.restart, Some(Some(9)));
        }

        #[test]
        fn unsupported_clause_errors() {
            // A clause we do not model must produce a clear error, never a
            // silently-accepted no-op.
            let err = Parser::parse_alter_sequence("ALTER SEQUENCE s FROBNICATE 3").unwrap_err();
            assert!(
                err.to_string().to_lowercase().contains("unsupported")
                    || err.to_string().to_lowercase().contains("malformed"),
                "{err}"
            );
        }

        #[test]
        fn missing_name_errors() {
            assert!(Parser::parse_alter_sequence("ALTER SEQUENCE").is_err());
            assert!(Parser::parse_alter_sequence("ALTER SEQUENCE IF EXISTS").is_err());
        }
    }

    /// Unit-level coverage of the `DELETE … RETURNING` parse-failure fallback.
    /// End-to-end row-level behaviour lives in `tests/delete_returning_tests.rs`;
    /// what is pinned here is the *decision* — exactly which texts the rewrite
    /// claims, and (more importantly) which it declines, since a decline is what
    /// preserves the original diagnostic.
    mod delete_returning_rewrite {
        use super::*;

        // ---- fires: the shapes the defect made unreachable ----

        #[test]
        fn bare_table() {
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t RETURNING id").unwrap(),
                "DELETE FROM t WHERE TRUE RETURNING id"
            );
        }

        #[test]
        fn star_and_column_lists_are_carried_verbatim() {
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t RETURNING *").unwrap(),
                "DELETE FROM t WHERE TRUE RETURNING *"
            );
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t RETURNING id, amount").unwrap(),
                "DELETE FROM t WHERE TRUE RETURNING id, amount"
            );
        }

        #[test]
        fn schema_qualified_and_quoted_names() {
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM public.t RETURNING id").unwrap(),
                "DELETE FROM public.t WHERE TRUE RETURNING id"
            );
            assert_eq!(
                Parser::rewrite_delete_returning(r#"DELETE FROM "my table" RETURNING id"#).unwrap(),
                r#"DELETE FROM "my table" WHERE TRUE RETURNING id"#
            );
            assert_eq!(
                Parser::rewrite_delete_returning(r#"DELETE FROM "s"."my table" RETURNING *"#).unwrap(),
                r#"DELETE FROM "s"."my table" WHERE TRUE RETURNING *"#
            );
            // A quoted identifier that IS the word: the name is read as one
            // double-quoted token, so the following bare word is still the clause.
            assert_eq!(
                Parser::rewrite_delete_returning(r#"DELETE FROM "RETURNING" RETURNING id"#).unwrap(),
                r#"DELETE FROM "RETURNING" WHERE TRUE RETURNING id"#
            );
        }

        #[test]
        fn mixed_case_whitespace_newlines_and_trailing_semicolon() {
            assert_eq!(
                Parser::rewrite_delete_returning("delete from t returning id").unwrap(),
                "DELETE FROM t WHERE TRUE returning id"
            );
            assert_eq!(
                Parser::rewrite_delete_returning("Delete From t Returning id;").unwrap(),
                "DELETE FROM t WHERE TRUE Returning id;"
            );
            assert_eq!(
                Parser::rewrite_delete_returning("  DELETE   FROM\n\tt\n RETURNING  id ;").unwrap(),
                "DELETE FROM t WHERE TRUE RETURNING  id ;"
            );
        }

        // ---- declines: everything that must keep its own diagnostic ----

        #[test]
        fn declines_when_the_alias_slot_is_already_filled() {
            // These parse today; the rewrite must not claim them even if it were
            // ever reached.
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t AS x RETURNING id"),
                None
            );
            assert_eq!(Parser::rewrite_delete_returning("DELETE FROM t x RETURNING id"), None);
        }

        #[test]
        fn declines_when_a_where_clause_is_present() {
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t WHERE amount > 0 RETURNING id"),
                None
            );
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t WHERE TRUE RETURNING id"),
                None
            );
        }

        #[test]
        fn declines_for_non_delete_and_malformed_delete() {
            assert_eq!(
                Parser::rewrite_delete_returning("UPDATE t SET a = 1 RETURNING id"),
                None
            );
            assert_eq!(
                Parser::rewrite_delete_returning("INSERT INTO t VALUES (1) RETURNING id"),
                None
            );
            assert_eq!(Parser::rewrite_delete_returning("DELETE FROM t"), None);
            assert_eq!(Parser::rewrite_delete_returning("DELETE FROM"), None);
            assert_eq!(Parser::rewrite_delete_returning("DELETE t RETURNING id"), None);
            assert_eq!(Parser::rewrite_delete_returning("DELETEFROM t RETURNING id"), None);
            // A genuinely malformed tail is not this rewrite's business.
            assert_eq!(Parser::rewrite_delete_returning("DELETE FROM t WHERE RETURNING"), None);
        }

        #[test]
        fn never_matches_a_returning_inside_a_literal_or_comment() {
            // The rewrite never SEARCHES for the word, so a literal that
            // contains it cannot pull the clause across a quote boundary.
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t WHERE note = 'RETURNING x'"),
                None
            );
            // `read_object_name` stops at whitespace outside DOUBLE quotes, so
            // it hands back the fragment `'abc` here — `is_plain_object_name`
            // is what refuses to treat that as a table reference.
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM 'abc RETURNING def'"),
                None
            );
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t -- RETURNING id\n"),
                None
            );
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t /* RETURNING id */"),
                None
            );
            assert_eq!(
                Parser::rewrite_delete_returning("DELETE FROM t $q$ RETURNING id $q$"),
                None
            );
        }

        #[test]
        fn declines_a_multi_table_delete_list() {
            // `t,u` is one whitespace-delimited token but not a plain name.
            assert_eq!(Parser::rewrite_delete_returning("DELETE FROM t,u RETURNING id"), None);
        }

        // ---- is_plain_object_name ----

        #[test]
        fn plain_object_names_accepted_and_everything_else_rejected() {
            for ok in [
                "t",
                "_t",
                "t1",
                "t$1",
                "public.t",
                "a.b.c",
                r#""t""#,
                r#""my table""#,
                r#""s"."my table""#,
                r#"s."my table""#,
                r#""a""b""#,
                "café",
            ] {
                assert!(Parser::is_plain_object_name(ok), "{ok:?} should be a plain name");
            }
            for bad in [
                "", "'abc", "abc'", "t,u", "t(", "t)", "1t", ".t", "t.", "t..u", "\"t", "t\"", "t-1", "t;", "$q$",
            ] {
                assert!(!Parser::is_plain_object_name(bad), "{bad:?} should be rejected");
            }
        }

        // ---- integration with the fallback in `Parser::parse` ----

        #[test]
        fn parse_now_accepts_bare_delete_returning() {
            let parser = Parser::new();
            for sql in [
                "DELETE FROM t RETURNING id",
                "DELETE FROM t RETURNING *",
                "DELETE FROM t RETURNING id, amount",
                "DELETE FROM public.t RETURNING id",
                r#"DELETE FROM "my table" RETURNING *"#,
                "delete from t returning id;",
                "DELETE\nFROM\n  t\nRETURNING id",
            ] {
                let statements = parser
                    .parse(sql)
                    .unwrap_or_else(|e| panic!("{sql:?} failed to parse: {e}"));
                assert_eq!(statements.len(), 1, "{sql:?}");
                let stmt = statements.into_iter().next().unwrap();
                match stmt {
                    Statement::Delete(delete) => {
                        assert!(delete.returning.is_some(), "RETURNING was dropped for {sql:?}");
                        assert!(
                            delete.selection.is_some(),
                            "the injected WHERE TRUE is missing for {sql:?}"
                        );
                    }
                    other => panic!("{sql:?} parsed as {other:?}"),
                }
            }
        }

        #[test]
        fn the_injected_predicate_is_the_constant_true_and_no_alias_is_planted() {
            let parser = Parser::new();
            let stmt = parser.parse_one("DELETE FROM t RETURNING id").unwrap();
            let Statement::Delete(delete) = stmt else {
                panic!("not a DELETE");
            };
            // `WHERE TRUE`, not `WHERE <something>` — a constant-true literal,
            // which every DELETE arm folds into the same "match every row" that
            // `selection: None` produces.
            assert_eq!(
                delete.selection,
                Some(sqlparser::ast::Expr::Value(sqlparser::ast::Value::Boolean(true)))
            );
            // And the alias slot stays EMPTY — the reason `WHERE TRUE` was
            // chosen over filling the alias.
            let table = match &delete.from {
                sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => {
                    t.first().unwrap()
                }
            };
            match &table.relation {
                sqlparser::ast::TableFactor::Table { alias, .. } => assert!(alias.is_none(), "{alias:?}"),
                other => panic!("unexpected table factor {other:?}"),
            }
        }

        /// The strictly-additive guarantee, both halves: a DELETE the rewrite
        /// DECLINES and a DELETE it CLAIMS but whose rewrite still won't parse
        /// must both surface sqlparser's verbatim complaint about the ORIGINAL
        /// text — never a diagnostic whose offsets refer to the injected
        /// `WHERE TRUE`.
        #[test]
        fn a_delete_that_still_fails_reports_the_original_diagnostic() {
            let parser = Parser::new();
            for sql in [
                // Declined (a WHERE is present), malformed for its own reason.
                "DELETE FROM t WHERE amount >",
                // Claimed, rewritten, and STILL unparseable — the trailing FROM
                // is rejected at a different offset in the rewritten text.
                "DELETE FROM t RETURNING id FROM",
            ] {
                let direct = SqlParser::parse_sql(&PgDialect, sql)
                    .expect_err("fixture must be unparseable")
                    .to_string();
                let err = parser.parse(sql).unwrap_err().to_string();
                assert!(
                    err.contains(&direct),
                    "diagnostic was masked for {sql:?}: got {err:?}, want it to contain {direct:?}"
                );
                assert!(!err.contains("TRUE"), "the injected predicate leaked into {err:?}");
            }
        }

        #[test]
        fn parse_fixes_bare_delete_returning_column_named_returning_and_parens() {
            let parser = Parser::new();
            for (sql, expect_where_true, expect_only) in [
                ("DELETE FROM t RETURNING returning + 1", true, false),
                ("DELETE FROM t RETURNING returning - 1", true, false),
                ("DELETE FROM t RETURNING returning + 1 * 2", true, false),
                ("DELETE FROM t RETURNING returning + 1 AS r", true, false),
                ("DELETE FROM t RETURNING (returning)", true, false),
                ("DELETE FROM t RETURNING (id)", true, false),
                ("DELETE FROM t RETURNING (a, b)", true, false),
                ("DELETE FROM t RETURNING returning", true, false),
                ("DELETE FROM t RETURNING returning AS r", true, false),
                ("DELETE FROM public.t RETURNING returning + 1", true, false),
                ("DELETE FROM ONLY t RETURNING returning + 1", true, true),
                ("DELETE FROM t WHERE id = 1 RETURNING returning + 1", false, false),
            ] {
                if expect_only {
                    assert!(Parser::has_dml_only(sql), "expected ONLY flag on {sql:?}");
                }
                let stmt = parser
                    .parse_one(sql)
                    .unwrap_or_else(|e| panic!("{sql:?} failed to parse: {e}"));
                let Statement::Delete(delete) = stmt else {
                    panic!("{sql:?} did not parse as DELETE");
                };
                let table = match &delete.from {
                    sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => {
                        t.first().unwrap()
                    }
                };
                match &table.relation {
                    sqlparser::ast::TableFactor::Table { alias, .. } => {
                        assert!(alias.is_none(), "misbound alias for {sql:?}: {alias:?}");
                    }
                    other => panic!("unexpected relation for {sql:?}: {other:?}"),
                }
                if expect_where_true {
                    assert_eq!(
                        delete.selection,
                        Some(sqlparser::ast::Expr::Value(sqlparser::ast::Value::Boolean(true))),
                        "missing WHERE TRUE for {sql:?}"
                    );
                }
                let ret = delete.returning.expect("missing RETURNING items");
                assert!(!ret.is_empty(), "{sql:?}");
                if sql.ends_with("RETURNING returning + 1") {
                    match &ret[0] {
                        sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::BinaryOp {
                            left,
                            op: sqlparser::ast::BinaryOperator::Plus,
                            ..
                        }) => match left.as_ref() {
                            sqlparser::ast::Expr::Identifier(ident) => {
                                assert_eq!(ident.value, "returning", "{sql:?}");
                            }
                            other => panic!("expected Identifier(returning) on LHS for {sql:?}, got {other:?}"),
                        },
                        other => panic!("expected BinaryOp(returning + 1) for {sql:?}, got {other:?}"),
                    }
                }
            }
        }

        #[test]
        fn parse_preserves_bare_table_alias_returning() {
            let parser = Parser::new();
            for (sql, expect_returning, expect_selection) in [
                ("DELETE FROM t returning RETURNING *", true, false),
                ("DELETE FROM t AS returning RETURNING *", true, false),
                ("DELETE FROM t AS returning RETURNING -1", true, false),
                ("DELETE FROM t \"returning\" RETURNING -1", true, false),
                ("DELETE FROM t returning RETURNING |/ 9", true, false),
                ("DELETE FROM t returning RETURNING returning", true, false),
                ("DELETE FROM t returning RETURNING returning + 1", true, false),
                ("DELETE FROM t returning RETURNING returning - 1", true, false),
                ("DELETE FROM t returning RETURNING returning AS r", true, false),
                ("DELETE FROM t returning RETURNING (id)", true, false),
                ("DELETE FROM t returning WHERE id = 1", false, true),
                ("DELETE FROM t returning", false, false),
            ] {
                let stmt = parser
                    .parse_one(sql)
                    .unwrap_or_else(|e| panic!("{sql:?} failed to parse: {e}"));
                let Statement::Delete(delete) = stmt else {
                    panic!("{sql:?} did not parse as DELETE");
                };
                let table = match &delete.from {
                    sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => {
                        t.first().unwrap()
                    }
                };
                match &table.relation {
                    sqlparser::ast::TableFactor::Table { alias: Some(alias), .. } => {
                        assert_eq!(alias.name.value, "returning", "{sql:?}");
                        assert!(alias.columns.is_empty(), "{sql:?}");
                    }
                    other => panic!("expected alias `returning` for {sql:?}, got {other:?}"),
                }
                assert_eq!(delete.returning.is_some(), expect_returning, "{sql:?}");
                assert_eq!(delete.selection.is_some(), expect_selection, "{sql:?}");

                if let Some(ret) = &delete.returning {
                    match sql {
                        "DELETE FROM t AS returning RETURNING -1" | "DELETE FROM t \"returning\" RETURNING -1" => {
                            assert!(
                                matches!(
                                    ret.as_slice(),
                                    [sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::UnaryOp {
                                        op: sqlparser::ast::UnaryOperator::Minus,
                                        ..
                                    })]
                                ),
                                "expected UnaryOp(-, 1) for {sql:?}, got {ret:?}"
                            );
                        }
                        "DELETE FROM t returning RETURNING |/ 9" => {
                            assert!(
                                matches!(
                                    ret.as_slice(),
                                    [sqlparser::ast::SelectItem::UnnamedExpr(sqlparser::ast::Expr::UnaryOp {
                                        op: sqlparser::ast::UnaryOperator::PGSquareRoot,
                                        ..
                                    })]
                                ),
                                "expected UnaryOp(PGSquareRoot, 9) for {sql:?}, got {ret:?}"
                            );
                        }
                        "DELETE FROM t returning RETURNING returning - 1" => {
                            assert!(
                                matches!(
                                    ret.as_slice(),
                                    [sqlparser::ast::SelectItem::UnnamedExpr(
                                        sqlparser::ast::Expr::BinaryOp {
                                            op: sqlparser::ast::BinaryOperator::Minus,
                                            ..
                                        }
                                    )]
                                ),
                                "expected BinaryOp(returning - 1) for {sql:?}, got {ret:?}"
                            );
                        }
                        "DELETE FROM t returning RETURNING returning AS r" => {
                            assert!(
                                matches!(
                                    ret.as_slice(),
                                    [sqlparser::ast::SelectItem::ExprWithAlias { alias, .. }] if alias.value == "r"
                                ),
                                "expected ExprWithAlias(returning AS r) for {sql:?}, got {ret:?}"
                            );
                        }
                        _ => {}
                    }
                }
            }
        }

        #[test]
        fn parse_pins_delete_returning_precedence_over_bare_alias() {
            let parser = Parser::new();
            let stmt = parser
                .parse_one("DELETE FROM t returning RETURNING -1")
                .expect("documented precedence form parses");
            let Statement::Delete(delete) = stmt else {
                panic!("expected DELETE");
            };
            let table = match &delete.from {
                sqlparser::ast::FromTable::WithFromKeyword(t) | sqlparser::ast::FromTable::WithoutKeyword(t) => {
                    t.first().unwrap()
                }
            };
            match &table.relation {
                sqlparser::ast::TableFactor::Table { alias, .. } => {
                    assert!(alias.is_none(), "expected alias = None, got {alias:?}");
                }
                other => panic!("unexpected relation: {other:?}"),
            }
            assert_eq!(
                delete.selection,
                Some(sqlparser::ast::Expr::Value(sqlparser::ast::Value::Boolean(true)))
            );
            let ret = delete.returning.expect("missing RETURNING items");
            assert!(
                matches!(
                    ret.as_slice(),
                    [sqlparser::ast::SelectItem::UnnamedExpr(
                        sqlparser::ast::Expr::BinaryOp {
                            left,
                            op: sqlparser::ast::BinaryOperator::Minus,
                            ..
                        }
                    )] if matches!(
                        left.as_ref(),
                        sqlparser::ast::Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("returning")
                    )
                ),
                "expected BinaryOp(Ident(RETURNING), Minus, 1), got {ret:?}"
            );
        }
    }

    /// GH#27 (residual): the omitted referenced-column list on a TABLE-level
    /// foreign key — `[CONSTRAINT n] FOREIGN KEY (c) REFERENCES p` — parses,
    /// binds to an EMPTY `referred_columns` (the shape the column-level
    /// `REFERENCES p` already produces), and never lets the placeholder out.
    mod gh27_fk_default_referenced_columns {
        use super::*;
        use sqlparser::ast::{AlterTableOperation, TableConstraint};

        fn fk_referred_columns(stmt: &Statement) -> Vec<(Option<String>, Vec<String>)> {
            let read = |tc: &TableConstraint| match tc {
                TableConstraint::ForeignKey {
                    name, referred_columns, ..
                } => Some((
                    name.as_ref().map(|n| n.value.clone()),
                    referred_columns.iter().map(|i| i.value.clone()).collect(),
                )),
                _ => None,
            };
            match stmt {
                Statement::CreateTable(ct) => ct.constraints.iter().filter_map(read).collect(),
                Statement::AlterTable { operations, .. } => operations
                    .iter()
                    .filter_map(|op| match op {
                        AlterTableOperation::AddConstraint(tc) => read(tc),
                        _ => None,
                    })
                    .collect(),
                other => panic!("unexpected statement {other:?}"),
            }
        }

        #[test]
        fn list_less_table_level_foreign_key_parses_with_an_empty_referred_list() {
            let parser = Parser::new();
            for (sql, want_name) in [
                ("ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par", None),
                (
                    "ALTER TABLE c ADD CONSTRAINT c_p_fkey FOREIGN KEY (p) REFERENCES par",
                    Some("c_p_fkey"),
                ),
                ("ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par;", None),
                (
                    "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par ON DELETE CASCADE",
                    None,
                ),
                (
                    "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par DEFERRABLE INITIALLY DEFERRED",
                    None,
                ),
                ("ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES \"Sch\".\"Par\"", None),
                (
                    "CREATE TABLE c (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES par)",
                    None,
                ),
                (
                    "CREATE TABLE c (id INT PRIMARY KEY, p INT, CONSTRAINT c_p FOREIGN KEY (p) REFERENCES par, q INT)",
                    Some("c_p"),
                ),
            ] {
                // The rewrite must be the reason it parses: sqlparser alone rejects it.
                assert!(
                    SqlParser::parse_sql(&PgDialect, sql).is_err(),
                    "fixture must need the rewrite: {sql}"
                );
                let stmt = parser
                    .parse_one(sql)
                    .unwrap_or_else(|e| panic!("`{sql}` must parse after GH#27: {e}"));
                let fks = fk_referred_columns(&stmt);
                assert_eq!(fks.len(), 1, "{sql}: {fks:?}");
                let first_fk = fks.first();
                assert_eq!(
                    first_fk.and_then(|f| f.0.as_deref()),
                    want_name,
                    "{sql}: constraint name must survive"
                );
                assert!(
                    first_fk.is_some_and(|f| f.1.is_empty()),
                    "{sql}: referred_columns must be EMPTY, got {:?}",
                    first_fk.map(|f| &f.1)
                );
                assert!(
                    !stmt.to_string().to_ascii_lowercase().contains(FK_DEFAULT_PK_SENTINEL),
                    "the placeholder leaked into the AST: {stmt}"
                );
            }
        }

        #[test]
        fn several_list_less_foreign_keys_in_one_statement_are_all_rewritten() {
            let parser = Parser::new();
            let stmt = parser
                .parse_one(
                    "CREATE TABLE c (a INT, b INT, FOREIGN KEY (a) REFERENCES pa, \
                     FOREIGN KEY (b) REFERENCES pb ON UPDATE CASCADE)",
                )
                .expect("both list-less FKs must parse");
            let fks = fk_referred_columns(&stmt);
            assert_eq!(fks.len(), 2, "{fks:?}");
            assert!(fks.iter().all(|(_, cols)| cols.is_empty()), "{fks:?}");
        }

        #[test]
        fn a_present_column_list_is_untouched_and_parses_first_time() {
            let parser = Parser::new();
            for sql in [
                "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par (id)",
                "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par(id) ON DELETE SET NULL",
                "CREATE TABLE c (p INT REFERENCES par)",
            ] {
                assert!(SqlParser::parse_sql(&PgDialect, sql).is_ok(), "{sql}");
                assert!(
                    Parser::rewrite_fk_default_referenced_columns(sql).is_none(),
                    "rewrite must decline `{sql}`"
                );
                parser.parse_one(sql).expect(sql);
            }
        }

        #[test]
        fn the_rewrite_never_fires_inside_a_literal_or_on_other_statements() {
            for sql in [
                // Phrase inside a string literal.
                "CREATE TABLE t (id INT, note TEXT DEFAULT 'FOREIGN KEY (x) REFERENCES y' NOT NULL, p INT REFERENCES q(id)",
                // Phrase inside a quoted identifier.
                "ALTER TABLE t ADD COLUMN \"FOREIGN KEY (x) REFERENCES y\" INT",
                // Not a TABLE statement.
                "GRANT REFERENCES ON t TO r FOREIGN KEY (x) REFERENCES y",
                "CREATE FUNCTION f() RETURNS void AS $$ FOREIGN KEY (x) REFERENCES y $$ LANGUAGE sql",
                // Column-level spelling: already legal, must not be touched.
                "CREATE TABLE t (p INT REFERENCES q, r INT REFERENCES s ON DELETE CASCADE)",
                // Unbalanced parenthesis: decline outright.
                "ALTER TABLE t ADD FOREIGN KEY (p REFERENCES q",
                // Already contains the placeholder text: decline.
                "ALTER TABLE t ADD FOREIGN KEY (p) REFERENCES q (__hdb_fk_ref_default_pk)",
                "ALTER TABLE t ADD FOREIGN KEY (p) REFERENCES __hdb_fk_ref_default_pk",
            ] {
                assert!(
                    Parser::rewrite_fk_default_referenced_columns(sql).is_none(),
                    "the rewrite must decline `{sql}`"
                );
            }
        }

        /// The strictly-additive guarantee: a statement the rewrite claims but
        /// which still fails must surface sqlparser's diagnostic for the
        /// ORIGINAL text, and never the placeholder.
        #[test]
        fn a_statement_that_still_fails_reports_the_original_diagnostic() {
            let parser = Parser::new();
            for sql in [
                "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES par ON DELETE",
                "CREATE TABLE c (p INT, FOREIGN KEY (p) REFERENCES par, PRIMARY KEY)",
            ] {
                let direct = SqlParser::parse_sql(&PgDialect, sql)
                    .expect_err("fixture must be unparseable")
                    .to_string();
                let err = parser.parse(sql).unwrap_err().to_string();
                assert!(
                    err.contains(&direct),
                    "diagnostic was masked for {sql:?}: got {err:?}, want it to contain {direct:?}"
                );
                assert!(
                    !err.to_ascii_lowercase().contains(FK_DEFAULT_PK_SENTINEL),
                    "the placeholder leaked into {err:?}"
                );
            }
        }
    }

    /// v01.5: comment stripping leaves literals alone.
    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    fn v015_comment_stripping_keeps_dollar_and_escape_strings() {
        let strip = |s: &str| Parser::strip_sql_comments(s).into_owned();
        assert_eq!(strip("SELECT $$a /* b */ c$$"), "SELECT $$a /* b */ c$$");
        assert_eq!(strip("SELECT $$a -- b$$ AS x -- c"), "SELECT $$a -- b$$ AS x ");
        assert_eq!(strip("SELECT $t$ -- $t$, 1"), "SELECT $t$ -- $t$, 1");
        assert_eq!(strip("SELECT $t$ a $$ -- b $t$ /* c */"), "SELECT $t$ a $$ -- b $t$  ");
        assert_eq!(strip("SELECT E'it\\'s -- here' AS x"), "SELECT E'it\\'s -- here' AS x");
        assert_eq!(strip("SELECT 'x -- y'"), "SELECT 'x -- y'");
        assert_eq!(strip("SELECT 'it''s -- y' -- c"), "SELECT 'it''s -- y' ");
        assert_eq!(strip("SELECT \"a--b\" FROM t"), "SELECT \"a--b\" FROM t");
        assert_eq!(strip("SELECT 1 -- c"), "SELECT 1 ");
        assert_eq!(strip("SELECT 1 -- c\nFROM t"), "SELECT 1 \nFROM t");
        assert_eq!(strip("SELECT a$$ FROM t -- c"), "SELECT a$$ FROM t ");
        assert_eq!(strip("SELECT $1 -- c"), "SELECT $1 ");
        assert_eq!(strip("SELECT 1 /* c */ + 2"), "SELECT 1   + 2");
        assert_eq!(strip("SELECT 1 /* a /* b */ ; c */ AS z"), "SELECT 1   AS z");
        // An ordinary string: the backslash does not escape (standard strings).
        assert_eq!(strip("SELECT 'a\\' -- c"), "SELECT 'a\\' ");
        // Nothing to strip: borrowed, unchanged.
        assert!(matches!(
            Parser::strip_sql_comments("SELECT 'a' FROM t"),
            std::borrow::Cow::Borrowed(_)
        ));
        // Multi-byte text around comments survives.
        assert_eq!(strip("SELECT 'é' /* ü */ -- ß"), "SELECT 'é'   ");
    }

    /// v01.5: the reproductions, through the parser.
    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
    fn v015_dollar_and_escape_strings_with_comment_markers_parse() {
        let parser = Parser::new();
        for sql in [
            "SELECT $$a /* b */ c$$ AS dq2",
            "SELECT $$a -- b$$ AS dq",
            "SELECT E'it\\'s -- here' AS esc",
            "SELECT $t$ -- $t$, 1",
        ] {
            let stmts = parser.parse(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(stmts.len(), 1, "{sql}");
        }
        let stmts = parser.parse("SELECT $$a /* b */ c$$ AS dq2").expect("parse");
        assert!(stmts[0].to_string().contains("a /* b */ c"), "{}", stmts[0]);
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
    fn pipe_sql_parses_through_sql_parser_and_preserves_literals() {
        let parser = Parser::new();
        let stmts = parser
            .parse("FROM events |> WHERE status = 'ok' |> AGGREGATE COUNT(*) AS n GROUP BY region |> ORDER BY n DESC |> LIMIT 5")
            .expect("pipe sql parse");
        assert_eq!(stmts.len(), 1);
        assert!(matches!(stmts[0], Statement::Query(_)));

        let multi = parser
            .parse("CREATE TABLE t (id INT); FROM t |> WHERE id > 10 |> SELECT id;")
            .expect("multi-statement pipe sql");
        assert_eq!(multi.len(), 2);

        let literal_only = parser
            .parse("INSERT INTO t VALUES (1, 'a|>b')")
            .expect("string literal with pipe token");
        assert_eq!(literal_only.len(), 1);
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    fn deep_expression_rejected_with_54001_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let parser = Parser::new();
                let sql_600 = format!("SELECT 1{}", " + 1".repeat(600));
                let err_600 = parser.parse(&sql_600).expect_err("depth 600 must reject with 54001");
                assert!(err_600.to_string().contains("54001") || err_600.to_string().contains("nesting depth"));

                let sql_5000 = format!("SELECT 1{}", " + 1".repeat(5000));
                let err_5000 = parser.parse(&sql_5000).expect_err("depth 5000 must reject lexically");
                assert!(err_5000.to_string().contains("54001") || err_5000.to_string().contains("nesting depth"));

                // Safe expressions up to depth 68 (e.g. wordpress_core_queries) must still pass.
                let sql_80 = format!("SELECT 1{}", " + 1".repeat(80));
                assert!(parser.parse(&sql_80).is_ok());

                // Multi-row INSERT VALUES must NOT trip the expression operator counter.
                let rows = vec!["(1, 2)".to_string(); 1500].join(", ");
                let insert_sql = format!("INSERT INTO t VALUES {rows}");
                assert!(parser.parse(&insert_sql).is_ok());

                // Multi-column SELECT list must NOT trip the expression operator counter.
                let cols = vec!["a + 1".to_string(); 1500].join(", ");
                let select_cols_sql = format!("SELECT {cols} FROM t");
                assert!(parser.parse(&select_cols_sql).is_ok());

                // Bypass payloads must all reject lexically with SQLSTATE 54001 before AST construction.
                for bypass in [
                    format!("SELECT 1{}", " + (1)".repeat(50_000)),
                    format!("SELECT 1{}", " + (1)".repeat(200_000)),
                    format!("SELECT coalesce(1,1){}", " + coalesce(1,1)".repeat(50_000)),
                    format!("SELECT 1{}", " + CASE WHEN 1=1 THEN 1 ELSE 0 END".repeat(50_000)),
                ] {
                    let lex_err = check_sql_lexical_depth(&bypass).expect_err("bypass must fail lexically");
                    assert_eq!(lex_err.raised_sqlstate(), Some("54001"));
                    let parse_err = parser.parse(&bypass).expect_err("bypass must fail parse");
                    assert_eq!(parse_err.raised_sqlstate(), Some("54001"));
                }

                // Deep parentheses must return SQLSTATE 54001 (never 42601 recursion limit exceeded),
                // while normal nesting (32 parens) still parses cleanly.
                let parens_32 = format!("SELECT {}1{}", "(".repeat(32), ")".repeat(32));
                assert!(parser.parse(&parens_32).is_ok());
                for depth in [45usize, 300usize] {
                    let parens = format!("SELECT {}1{}", "(".repeat(depth), ")".repeat(depth));
                    let parens_err = parser.parse(&parens).expect_err("deep parens must reject with 54001");
                    assert_eq!(parens_err.raised_sqlstate(), Some("54001"));
                }

                // Identifier ending in `e`/`E` followed by `'...'` must NOT enable E'...' backslash escapes.
                let ident_quote_bypass = format!("SELECT name'foo\\'{}", " + (1)".repeat(2000));
                let iq_err = check_sql_lexical_depth(&ident_quote_bypass)
                    .expect_err("name'foo\\' + (1)... must not treat \\' as escaped");
                assert_eq!(iq_err.raised_sqlstate(), Some("54001"));
                // Genuine standalone E'...' DOES escape \' so operators inside the string are ignored.
                let real_escape_str = format!("SELECT E'foo\\'{}'", " + (1)".repeat(2000));
                assert!(check_sql_lexical_depth(&real_escape_str).is_ok());

                // UPDATE.from derived subquery expression depth must be checked by check_statements_expr_depth.
                let upd_from = format!(
                    "UPDATE t SET a = 1 FROM (SELECT 1{} AS x) s WHERE t.a = s.x",
                    " + 1".repeat(300)
                );
                let upd_err = parser.parse(&upd_from).expect_err("UPDATE.from deep expr must reject");
                assert_eq!(upd_err.raised_sqlstate(), Some("54001"));

                // Iteration 3 adversarial matrix (A1-A16 + set ops + INTERVAL + ::int[] + PIVOT + DDL + error-unwind).
                let adversarial_54001 = [
                    format!("SELECT 1{}", " + t.on".repeat(50_000)),
                    format!("SELECT 1{}", " + t.on".repeat(200_000)),
                    format!("SELECT 1{}", " + t.from".repeat(200_000)),
                    format!("SELECT 1{}", " + t.set".repeat(200_000)),
                    format!("SELECT 1{}", " + t . on".repeat(50_000)),
                    format!("SELECT 1{}", " + t . /*c*/ from".repeat(50_000)),
                    format!("SELECT 1{}", " + on".repeat(50_000)),
                    format!("SELECT 1{}", " + begin".repeat(50_000)),
                    format!("SELECT ARRAY[1]{}", "[1]".repeat(50_000)),
                    format!("SELECT ARRAY[1]{}", "[1]".repeat(200_000)),
                    format!("SELECT '{{}}'{}", " ? 'a'".repeat(200_000)),
                    format!("SELECT 1{}", " IN (1)".repeat(200_000)),
                    format!("SELECT 'a'{}", " LIKE 'a'".repeat(200_000)),
                    format!("SELECT 'a'{}", " ILIKE 'a'".repeat(200_000)),
                    format!("SELECT true{}", " IS TRUE".repeat(200_000)),
                    format!("SELECT 1{}", " IS NULL".repeat(200_000)),
                    format!("SELECT TIMESTAMP '2025-01-01 00:00:00'{}", " AT TIME ZONE 'UTC'".repeat(200_000)),
                    format!("SELECT 1{}", " XOR 1".repeat(200_000)),
                    format!("SELECT 'a'{}", " REGEXP 'a'".repeat(200_000)),
                    format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(50_000)),
                    format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(150_000)),
                    format!("SELECT 1, 2{}", " UNION ALL SELECT 1, 2".repeat(50_000)),
                    format!("SELECT 1{}", " EXCEPT SELECT 1".repeat(50_000)),
                    format!("SELECT 1{}", " INTERSECT SELECT 1".repeat(50_000)),
                    format!("SELECT {} '1'", "INTERVAL ".repeat(200_000)),
                    format!("SELECT 1::int{}", "[]".repeat(200_000)),
                    format!("SELECT * FROM t{}", " PIVOT(SUM(a) FOR b IN (1))".repeat(5_000)),
                    format!("SELECT 1{} + (", " + t.on".repeat(200_000)),
                    format!("CREATE TABLE tc3 (a INT DEFAULT 1{})", " + t.on".repeat(50_000)),
                    format!("CREATE TABLE tc3_chk (a INT CHECK (1{} > 0))", " + t.on".repeat(200_000)),
                    format!("CREATE TABLE tc4 (a INT CHECK (1{} > 0))", " + 1".repeat(300)),
                    format!("CREATE TABLE tc4_tbl (a INT, CHECK (1{} > 0))", " + 1".repeat(300)),
                    format!("ALTER TABLE tc4 ADD CONSTRAINT chk CHECK (1{} > 0)", " + 1".repeat(300)),
                    format!("CREATE INDEX idx_deep ON tc4 ((1{}))", " + 1".repeat(300)),
                ];
                for payload in &adversarial_54001 {
                    let err = parser.parse(payload).expect_err("adversarial payload must reject with 54001");
                    assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
                }

                // Positive controls P1-P10 + UNION ALL x 20..255 on 2 MiB stack.
                let arr_1500 = (1..=1500).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
                assert!(parser.parse(&format!("SELECT ARRAY[{arr_1500}]")).is_ok());
                assert!(parser.parse(&format!("SELECT 1 WHERE 1 IN ({arr_1500})")).is_ok());
                let q_1500 = vec!["?"; 1500].join(", ");
                assert!(check_sql_lexical_depth(&format!("INSERT INTO t VALUES ({q_1500})")).is_ok());
                assert!(parser.parse(&format!("INSERT INTO t VALUES ({q_1500})")).is_ok());
                let cols_200 = (1..=200).map(|i| format!("a + {i}")).collect::<Vec<_>>().join(", ");
                assert!(parser.parse(&format!("SELECT {cols_200} FROM t")).is_ok());
                let rows_300 = vec!["(1, 2)"; 300].join(", ");
                assert!(parser.parse(&format!("INSERT INTO t VALUES {rows_300}")).is_ok());
                assert!(parser.parse("SELECT t.on, t.from, t.set FROM t").is_ok());
                assert!(parser.parse("SELECT 1 BETWEEN 0 AND 2").is_ok());
                assert!(parser.parse("SELECT 1 WHERE 1 BETWEEN 0 AND 2").is_ok());
                assert!(parser.parse(&format!("SELECT '{}'", " + t.on".repeat(50_000))).is_ok());
                assert!(parser.parse(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(20))).is_ok());
                assert!(parser.parse(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(64))).is_ok());
                for n in [65, 200, 255] {
                    let err = parser
                        .parse(&format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(n)))
                        .expect_err("deep UNION ALL must reject 54001");
                    assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error for {n}: {err}");
                }
            })
            .expect("spawn 2MiB parser thread");
        handle.join().expect("2MiB parser thread completed without stack overflow");
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    fn iterative_ast_dropper_handles_200k_nodes_on_512kib_and_2mib_stacks() {
        use sqlparser::ast::{
            ArrayElemTypeDef, BinaryOperator, CastFormat, CastKind, DataType, Expr, Ident, ObjectName, PivotValueSource,
            Query, Select, SelectItem, SetExpr, SetOperator, SetQuantifier, Statement, Subscript, TableFactor,
            TableWithJoins, Value,
        };

        fn make_deep_ast_variants() -> Vec<Statement> {
            let leaf = || Expr::Value(Value::Number("1".into(), false));

            let mut bin_expr = leaf();
            for _ in 0..200_000 {
                bin_expr = Expr::BinaryOp {
                    left: Box::new(bin_expr),
                    op: BinaryOperator::Plus,
                    right: Box::new(leaf()),
                };
            }

            let mut sub_expr = leaf();
            for _ in 0..200_000 {
                sub_expr = Expr::Subscript {
                    expr: Box::new(sub_expr),
                    subscript: Box::new(Subscript::Index { index: leaf() }),
                };
            }

            let mut dt = DataType::Int(None);
            for _ in 0..200_000 {
                dt = DataType::Array(ArrayElemTypeDef::SquareBracket(Box::new(dt), None));
            }
            let cast_expr = Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: Box::new(leaf()),
                data_type: dt,
                format: Option::<CastFormat>::None,
            };

            let wrap_expr = |e: Expr| {
                Statement::Query(Box::new(Query {
                    with: None,
                    body: Box::new(SetExpr::Select(Box::new(Select {
                        select_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
                        distinct: None,
                        top: None,
                        top_before_distinct: false,
                        projection: vec![SelectItem::UnnamedExpr(e)],
                        into: None,
                        from: vec![],
                        lateral_views: vec![],
                        prewhere: None,
                        selection: None,
                        group_by: sqlparser::ast::GroupByExpr::Expressions(vec![], vec![]),
                        cluster_by: vec![],
                        distribute_by: vec![],
                        sort_by: vec![],
                        having: None,
                        named_window: vec![],
                        qualify: None,
                        window_before_qualify: false,
                        value_table_mode: None,
                        connect_by: None,
                    }))),
                    order_by: None,
                    limit: None,
                    limit_by: vec![],
                    offset: None,
                    fetch: None,
                    locks: vec![],
                    for_clause: None,
                    settings: None,
                    format_clause: None,
                }))
            };

            let make_sel = || {
                SetExpr::Select(Box::new(Select {
                    select_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
                    distinct: None,
                    top: None,
                    top_before_distinct: false,
                    projection: vec![SelectItem::UnnamedExpr(leaf())],
                    into: None,
                    from: vec![],
                    lateral_views: vec![],
                    prewhere: None,
                    selection: None,
                    group_by: sqlparser::ast::GroupByExpr::Expressions(vec![], vec![]),
                    cluster_by: vec![],
                    distribute_by: vec![],
                    sort_by: vec![],
                    having: None,
                    named_window: vec![],
                    qualify: None,
                    window_before_qualify: false,
                    value_table_mode: None,
                    connect_by: None,
                }))
            };
            let mut set_op = make_sel();
            for _ in 0..200_000 {
                set_op = SetExpr::SetOperation {
                    op: SetOperator::Union,
                    set_quantifier: SetQuantifier::All,
                    left: Box::new(set_op),
                    right: Box::new(make_sel()),
                };
            }
            let set_stmt = Statement::Query(Box::new(Query {
                with: None,
                body: Box::new(set_op),
                order_by: None,
                limit: None,
                limit_by: vec![],
                offset: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
                settings: None,
                format_clause: None,
            }));

            let mut tf = TableFactor::Table {
                name: ObjectName(vec![Ident::new("t")]),
                alias: None,
                args: None,
                with_hints: vec![],
                version: None,
                with_ordinality: false,
                partitions: vec![],
                json_path: None,
            };
            for _ in 0..5_000 {
                tf = TableFactor::Pivot {
                    table: Box::new(tf),
                    aggregate_functions: vec![],
                    value_column: vec![Ident::new("b")],
                    value_source: PivotValueSource::List(vec![]),
                    default_on_null: None,
                    alias: None,
                };
            }
            let pivot_stmt = Statement::Query(Box::new(Query {
                with: None,
                body: Box::new(SetExpr::Select(Box::new(Select {
                    select_token: sqlparser::ast::helpers::attached_token::AttachedToken::empty(),
                    distinct: None,
                    top: None,
                    top_before_distinct: false,
                    projection: vec![SelectItem::UnnamedExpr(leaf())],
                    into: None,
                    from: vec![TableWithJoins {
                        relation: tf,
                        joins: vec![],
                    }],
                    lateral_views: vec![],
                    prewhere: None,
                    selection: None,
                    group_by: sqlparser::ast::GroupByExpr::Expressions(vec![], vec![]),
                    cluster_by: vec![],
                    distribute_by: vec![],
                    sort_by: vec![],
                    having: None,
                    named_window: vec![],
                    qualify: None,
                    window_before_qualify: false,
                    value_table_mode: None,
                    connect_by: None,
                }))),
                order_by: None,
                limit: None,
                limit_by: vec![],
                offset: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
                settings: None,
                format_clause: None,
            }));

            vec![
                wrap_expr(bin_expr),
                wrap_expr(sub_expr),
                wrap_expr(cast_expr),
                set_stmt,
                pivot_stmt,
            ]
        }

        for stack_bytes in [512 * 1024, 2 * 1024 * 1024] {
            let handle = std::thread::Builder::new()
                .stack_size(stack_bytes)
                .spawn(|| {
                    iterative_drop_statements(make_deep_ast_variants());
                    for stmt in make_deep_ast_variants() {
                        let err = check_and_guard_statements(vec![stmt]).expect_err("deep AST must reject 54001");
                        assert_eq!(err.raised_sqlstate(), Some("54001"));
                    }
                })
                .expect("spawn stack-bounded thread");
            handle.join().expect("thread must complete without stack overflow");
        }
    }

    #[test]
    #[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    fn trailing_dot_and_deep_join_chains_reject_54001_on_2mib_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let parser = Parser::new();
                for payload in [
                    format!("SELECT 1.{} + (", " + 1.".repeat(200_000)),
                    format!("SELECT 1.{} UNION ALL SELECT (", " UNION ALL SELECT 1.".repeat(150_000)),
                    format!("SELECT 1 FROM dos_t{}", " CROSS JOIN dos_t".repeat(2_000)),
                    format!("SELECT 1 FROM dos_t{}", ", dos_t".repeat(2_000)),
                    format!("SELECT 1 FROM dos_t{}", " NATURAL JOIN dos_t".repeat(2_000)),
                ] {
                    let err = parser.parse(&payload).expect_err("payload must reject with 54001");
                    assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
                }

                // Positive controls: qualified wildcards, 10-way join, 200 cols, 300 rows, IN(20000).
                assert!(parser.parse("SELECT t.*, u.* FROM t, u").is_ok());
                assert!(parser.parse("SELECT t.*, u.* FROM t JOIN u ON t.id = u.id").is_ok());
                let mut join_10 = String::from("SELECT 1 FROM t0");
                for i in 1..=10 {
                    use std::fmt::Write;
                    let _ = write!(join_10, " JOIN t{i} ON t0.id = t{i}.id");
                }
                assert!(parser.parse(&join_10).is_ok());
                let in_20k = (1..=20_000).map(|i| i.to_string()).collect::<Vec<_>>().join(", ");
                assert!(parser.parse(&format!("SELECT 1 WHERE 1 IN ({in_20k})")).is_ok());
            })
            .expect("spawn 2MiB parser thread");
        handle.join().expect("2MiB parser thread completed without stack overflow");
    }
}
