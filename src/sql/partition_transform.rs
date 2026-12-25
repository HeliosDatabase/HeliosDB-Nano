//! Hidden transforms in a partition key: `PARTITION BY RANGE (day(ts), bucket(k, 16))`.
//!
//! A transform is a function from one column to one value of the key.
//! [`KeyTransform::apply`] is its only implementation: the rows that are stored, the checks
//! of bounds and the limits that a condition on the column sets all go through it, so a row
//! and a condition it satisfies cannot disagree about the partition.

use super::partition::{partition_hash, unsupported, KeyDatum};
use super::LogicalExpr;
use crate::storage::dump::sql_text::quote_ident;
use crate::{DataType, Error, Result, Schema, Value};
use sqlparser::ast::{self, Expr};

const MICROS_PER_HOUR: i64 = 3_600_000_000;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;
/// 1970-01-01 as [`KeyDatum::Date`] counts days.
const UNIX_EPOCH_DAY: i64 = 719_163;
/// The most partitions `bucket(c, N)` divides a column into.
const MAX_BUCKETS: i64 = 65_536;
/// How the stored key expression names a transform. A partition key in a statement may not
/// use such a name.
const STORED_PREFIX: &str = "__partition_";

/// The function of a transform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransformFunc {
    /// `day(c)`: the UTC day.
    Day,
    /// `month(c)`: the first day of the UTC month.
    Month,
    /// `year(c)`: the UTC year.
    Year,
    /// `hour(c)`: the start of the UTC hour.
    Hour,
    /// `truncate(c, N)`: an integer rounded down to a multiple of N, or the first N
    /// characters of a text.
    Truncate(i64),
    /// `bucket(c, N)`: one of N buckets, by the hash of the value.
    Bucket(u32),
}

impl TransformFunc {
    /// Its name in a partition key.
    pub fn name(self) -> &'static str {
        match self {
            Self::Day => "day",
            Self::Month => "month",
            Self::Year => "year",
            Self::Hour => "hour",
            Self::Truncate(_) => "truncate",
            Self::Bucket(_) => "bucket",
        }
    }

    /// Its second argument.
    fn width(self) -> Option<i64> {
        match self {
            Self::Truncate(width) => Some(width),
            Self::Bucket(count) => Some(i64::from(count)),
            _ => None,
        }
    }

    fn named(name: &str, width: Option<i64>) -> Option<Self> {
        Some(match (name, width) {
            ("day", None) => Self::Day,
            ("month", None) => Self::Month,
            ("year", None) => Self::Year,
            ("hour", None) => Self::Hour,
            ("truncate", Some(width)) if width >= 1 => Self::Truncate(width),
            ("bucket", Some(count)) if (1..=MAX_BUCKETS).contains(&count) => Self::Bucket(u32::try_from(count).ok()?),
            _ => return None,
        })
    }

    fn takes(self, raw: &DataType) -> bool {
        use DataType as T;
        match self {
            Self::Day | Self::Month | Self::Year => matches!(raw, T::Date | T::Timestamp | T::Timestamptz),
            Self::Hour => matches!(raw, T::Timestamp | T::Timestamptz),
            Self::Truncate(_) => matches!(raw, T::Int2 | T::Int4 | T::Int8 | T::Text | T::Varchar(_)),
            // Not REAL and DOUBLE PRECISION: a comparison takes NaN for equal to any number,
            // which its hash is not.
            Self::Bucket(_) => matches!(
                raw,
                T::Int2
                    | T::Int4
                    | T::Int8
                    | T::Numeric
                    | T::Text
                    | T::Varchar(_)
                    | T::Bytea
                    | T::Date
                    | T::Time
                    | T::Timestamp
                    | T::Timestamptz
                    | T::Uuid
            ),
        }
    }

    fn types_taken(self) -> &'static str {
        match self {
            Self::Day | Self::Month | Self::Year => "DATE, TIMESTAMP or TIMESTAMPTZ",
            Self::Hour => "TIMESTAMP or TIMESTAMPTZ",
            Self::Truncate(_) => "SMALLINT, INT, BIGINT, TEXT or VARCHAR",
            Self::Bucket(_) => {
                "SMALLINT, INT, BIGINT, NUMERIC, TEXT, VARCHAR, BYTEA, DATE, TIME, TIMESTAMP, TIMESTAMPTZ or UUID"
            }
        }
    }
}

/// Is the stored key expression `expr` a transform?
pub fn is_stored_transform(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::ScalarFunction { fun, .. } if is_stored_name(fun))
}

/// Is the stored key expression `expr` a transform that gives no time?
pub fn is_stored_timeless(expr: &LogicalExpr) -> bool {
    matches!(expr, LogicalExpr::ScalarFunction { fun, .. } if fun
        .strip_prefix(STORED_PREFIX)
        .is_some_and(|name| matches!(name, "year" | "truncate" | "bucket")))
}

/// Is `fun` how the stored key expression names a transform?
pub fn is_stored_name(fun: &str) -> bool {
    fun.starts_with(STORED_PREFIX)
}

/// An item of a partition key that is a transform of a column.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyTransform {
    /// The function.
    pub func: TransformFunc,
    /// The column, as the table spells it.
    pub column: String,
    /// The type of the column.
    pub raw_type: DataType,
}

/// One call of a function with the name of a transform.
struct Call {
    name: String,
    /// Written with quotes or a schema: a function of the user, not the transform.
    of_the_user: bool,
    /// `None`: with something in it that is not a plain argument.
    args: Option<Vec<Expr>>,
}

/// `item` as a call of one of the six names, if it is exactly that.
fn call_of(item: &str) -> Option<Call> {
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let mut parser = sqlparser::parser::Parser::new(&dialect).try_with_sql(item).ok()?;
    let mut expr = parser.parse_expr().ok()?;
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return None;
    }
    while let Expr::Nested(inner) = expr {
        expr = *inner;
    }
    let Expr::Function(function) = expr else {
        return None;
    };
    let last = function.name.0.last()?;
    let name = last.value.to_lowercase();
    let of_the_engine = name.starts_with(STORED_PREFIX);
    if !of_the_engine && !matches!(name.as_str(), "day" | "month" | "year" | "hour" | "truncate" | "bucket") {
        return None;
    }
    let of_the_user = of_the_engine || last.quote_style.is_some() || function.name.0.len() > 1;
    let plain = function.over.is_none()
        && function.filter.is_none()
        && function.null_treatment.is_none()
        && function.within_group.is_empty()
        && matches!(function.parameters, ast::FunctionArguments::None);
    let args = match function.args {
        ast::FunctionArguments::List(list)
            if plain && list.duplicate_treatment.is_none() && list.clauses.is_empty() =>
        {
            list.args
                .into_iter()
                .map(|arg| match arg {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Some(expr),
                    _ => None,
                })
                .collect()
        }
        _ => None,
    };
    Some(Call {
        name,
        of_the_user,
        args,
    })
}

/// The integer that `expr` writes out, `Err` when it is another thing.
fn integer_literal(expr: &Expr) -> std::result::Result<i128, ()> {
    match expr {
        Expr::Value(ast::Value::Number(digits, _)) if digits.bytes().all(|b| b.is_ascii_digit()) => {
            Ok(digits.parse().unwrap_or(i128::MAX))
        }
        Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => integer_literal(expr).map(|n| -n),
        _ => Err(()),
    }
}

/// `item` of a partition key in the MySQL form, where `DAY(ts)`, `MONTH(ts)` and `HOUR(ts)`
/// are numbers: in words that mean the same everywhere the item can be read again. `None`
/// when it already does.
pub fn mysql_item(item: &str) -> Result<Option<String>> {
    let Some(call) = call_of(item).filter(|call| !call.of_the_user) else {
        return Ok(None);
    };
    let field = match (call.name.as_str(), call.args.as_deref()) {
        ("truncate", _) => {
            return Err(unsupported(format!(
                "TRUNCATE() in a MySQL partition key (\"{item}\"); PARTITION BY RANGE | LIST | HASH without a MySQL \
                 partition list has the transform truncate(column, N)"
            )))
        }
        // A year of a column is the same number in both.
        ("year", Some([Expr::Identifier(_)])) => return Ok(None),
        (field @ ("day" | "month" | "hour" | "year"), Some([_])) => field,
        _ => return Ok(None),
    };
    let argument = call
        .args
        .iter()
        .flatten()
        .next()
        .map(ToString::to_string)
        .unwrap_or_default();
    Ok(Some(format!("extract({field} FROM {argument})")))
}

impl KeyTransform {
    /// The transform that `item`, an item of a partition key over `schema`, is. `None` for
    /// any other expression; an error for one that has the name of a transform and is none.
    pub fn recognise(item: &str, schema: &Schema) -> Result<Option<Self>> {
        let Some(call) = call_of(item) else {
            return Ok(None);
        };
        let name = call.name.as_str();
        if call.of_the_user {
            return Err(Error::sql_state(
                "42P17",
                format!("cannot use user-defined function {name} in partition key expression (\"{item}\")"),
            ));
        }
        let has_width = matches!(name, "truncate" | "bucket");
        let usage = || {
            let form = if has_width {
                format!("a column and an integer literal: {name}(column, N)")
            } else {
                format!("one column: {name}(column)")
            };
            Error::sql_state(
                "42P17",
                format!("{name}() in a partition key takes {form}, not \"{item}\""),
            )
        };
        let (column, width) = match call.args.as_deref() {
            Some([column]) if !has_width => (column, None),
            Some([column, width]) if has_width => (column, Some(width)),
            _ => return Err(usage()),
        };
        let Expr::Identifier(ident) = column else {
            return Err(unsupported(format!(
                "a transform of an expression in a partition key (\"{item}\"); the argument of {name}() is a column"
            )));
        };
        let width = match width {
            None => None,
            Some(width) => {
                let width = integer_literal(width).map_err(|()| usage())?;
                let most = if name == "bucket" {
                    MAX_BUCKETS
                } else {
                    i64::from(i32::MAX)
                };
                let fits = i64::try_from(width).ok().filter(|n| (1..=most).contains(n));
                Some(fits.ok_or_else(|| {
                    Error::sql_state(
                        "22023",
                        format!("the second argument of {name}() in a partition key must be between 1 and {most}"),
                    )
                })?)
            }
        };
        let wanted = if ident.quote_style.is_some() {
            ident.value.clone()
        } else {
            ident.value.to_lowercase()
        };
        let columns = &schema.columns;
        let column = columns
            .iter()
            .find(|c| c.name == wanted)
            .or_else(|| columns.iter().find(|c| c.name.eq_ignore_ascii_case(&wanted)))
            .ok_or_else(|| Error::sql_state("42703", format!("column \"{wanted}\" does not exist")))?;
        let func = TransformFunc::named(name, width).ok_or_else(usage)?;
        if !func.takes(&column.data_type) {
            return Err(unsupported(format!(
                "{name}() of a column of type {} in a partition key (column \"{}\"); it takes {}",
                column.data_type,
                column.name,
                func.types_taken()
            )));
        }
        Ok(Some(Self {
            func,
            column: column.name.clone(),
            raw_type: column.data_type.clone(),
        }))
    }

    /// The transform that the stored key expression `expr` of a table with `schema` is.
    pub fn of(expr: &LogicalExpr, schema: &Schema) -> Option<Self> {
        match expr {
            LogicalExpr::ScalarFunction { fun, args } => Self::of_call(fun, args, schema),
            _ => None,
        }
    }

    /// The same for the function and the arguments of the expression.
    pub fn of_call(fun: &str, args: &[LogicalExpr], schema: &Schema) -> Option<Self> {
        let name = fun.strip_prefix(STORED_PREFIX)?;
        let (column, width) = match args {
            [column] => (column, None),
            [column, LogicalExpr::Literal(Value::Int4(width))] => (column, Some(i64::from(*width))),
            _ => return None,
        };
        let (LogicalExpr::Column { name: column, .. } | LogicalExpr::BoundColumn { name: column, .. }) = column else {
            return None;
        };
        let column = schema
            .columns
            .iter()
            .find(|c| c.name == *column)
            .or_else(|| schema.columns.iter().find(|c| c.name.eq_ignore_ascii_case(column)))?;
        let func = TransformFunc::named(name, width).filter(|func| func.takes(&column.data_type))?;
        Some(Self {
            func,
            column: column.name.clone(),
            raw_type: column.data_type.clone(),
        })
    }

    /// The expression that is stored for it.
    pub fn to_expr(&self) -> LogicalExpr {
        let mut args = vec![LogicalExpr::Column {
            table: None,
            name: self.column.clone(),
        }];
        if let Some(width) = self.func.width() {
            args.push(LogicalExpr::Literal(Value::Int4(
                i32::try_from(width).unwrap_or(i32::MAX),
            )));
        }
        LogicalExpr::ScalarFunction {
            fun: format!("{STORED_PREFIX}{}", self.func.name()),
            args,
        }
    }

    /// The type of the key values it gives, which is that of the bounds.
    pub fn key_type(&self) -> DataType {
        match self.func {
            TransformFunc::Day | TransformFunc::Month => DataType::Date,
            TransformFunc::Year | TransformFunc::Bucket(_) => DataType::Int4,
            TransformFunc::Hour => DataType::Timestamp,
            TransformFunc::Truncate(_) => match &self.raw_type {
                DataType::Varchar(_) => DataType::Text,
                other => other.clone(),
            },
        }
    }

    /// The key value of a row whose column holds `raw`. NULL gives NULL.
    pub fn apply(&self, raw: &KeyDatum) -> KeyDatum {
        match (self.func, raw) {
            (_, KeyDatum::Null) => KeyDatum::Null,
            (TransformFunc::Bucket(count), raw) => {
                let bucket = partition_hash(std::slice::from_ref(raw)) % u64::from(count.max(1));
                KeyDatum::Int(i64::try_from(bucket).unwrap_or_default())
            }
            (TransformFunc::Day, KeyDatum::Timestamp(micros)) => KeyDatum::Date(day_of(*micros)),
            (TransformFunc::Month, KeyDatum::Timestamp(micros)) => KeyDatum::Date(month_of(day_of(*micros))),
            (TransformFunc::Month, KeyDatum::Date(day)) => KeyDatum::Date(month_of(*day)),
            (TransformFunc::Year, KeyDatum::Timestamp(micros)) => KeyDatum::Int(year_of(day_of(*micros))),
            (TransformFunc::Year, KeyDatum::Date(day)) => KeyDatum::Int(year_of(*day)),
            (TransformFunc::Hour, KeyDatum::Timestamp(micros)) => {
                KeyDatum::Timestamp(round_down(*micros, MICROS_PER_HOUR, i64::MIN))
            }
            (TransformFunc::Truncate(width), KeyDatum::Int(n)) => {
                let least = match self.raw_type {
                    DataType::Int2 => i64::from(i16::MIN),
                    DataType::Int4 => i64::from(i32::MIN),
                    _ => i64::MIN,
                };
                KeyDatum::Int(round_down(*n, width, least))
            }
            (TransformFunc::Truncate(width), KeyDatum::Text(text)) => {
                let end = usize::try_from(width).ok().and_then(|n| text.char_indices().nth(n));
                KeyDatum::Text(match end {
                    Some((at, _)) => text.get(..at).unwrap_or(text).to_string(),
                    None => text.clone(),
                })
            }
            // A day is its own day, and a column has no value of another type.
            _ => raw.clone(),
        }
    }

    /// Does a greater value never give a smaller key? Only then does a range of values give
    /// a range of keys.
    pub fn is_monotone(&self) -> bool {
        !matches!(self.func, TransformFunc::Bucket(_))
    }

    /// Under a range that ends before the key value `upper` lie the rows of whole units:
    /// where the last of them ends. `TO ('2026-01-15')` over `month(ts)` takes all of
    /// January. `with_its_unit`: rows of the unit of `upper` itself may be there too, as a
    /// later column of the key decides.
    pub fn end_of(&self, upper: &KeyDatum, with_its_unit: bool) -> KeyDatum {
        let start = self.apply(upper);
        if start == *upper && !with_its_unit {
            return start;
        }
        match (self.func, start) {
            (TransformFunc::Day, KeyDatum::Date(day)) => KeyDatum::Date(day.saturating_add(1)),
            (TransformFunc::Month, KeyDatum::Date(day)) => {
                // Day 32 of a month that starts at `day` is in the next one.
                KeyDatum::Date(month_of(day.saturating_add(31)))
            }
            (TransformFunc::Hour, KeyDatum::Timestamp(micros)) => {
                KeyDatum::Timestamp(micros.saturating_add(MICROS_PER_HOUR))
            }
            (_, start) => start,
        }
    }

    /// The expression that gives PostgreSQL the same key, `None` when it has none.
    pub fn postgres_sql(&self) -> Option<String> {
        let column = quote_ident(&self.column);
        // Of a TIMESTAMPTZ, and of a DATE that becomes one, these functions depend on the
        // session's time zone there, which a partition key may not.
        let time = match (&self.raw_type, self.func) {
            (DataType::Timestamptz, _) => format!("({column} AT TIME ZONE 'UTC')"),
            (DataType::Date, TransformFunc::Month) => format!("{column}::timestamp"),
            _ => column.clone(),
        };
        Some(match self.func {
            TransformFunc::Day => format!("{time}::date"),
            TransformFunc::Month => format!("date_trunc('month', {time})::date"),
            TransformFunc::Year => format!("extract(year FROM {time})::int"),
            TransformFunc::Hour => format!("date_trunc('hour', {time})"),
            TransformFunc::Truncate(width) if matches!(self.raw_type, DataType::Text | DataType::Varchar(_)) => {
                format!("\"left\"({column}, {width})")
            }
            TransformFunc::Truncate(width) => {
                // The sum below may exceed an INT.
                let column = if width > i64::from(i32::MAX / 2) && self.raw_type != DataType::Int8 {
                    format!("{column}::bigint")
                } else {
                    column
                };
                format!("{column} - (({column} % {width}) + {width}) % {width}")
            }
            TransformFunc::Bucket(_) => return None,
        })
    }

    /// The value of the stored expression, a call of `fun` with `args`, for a row of a
    /// table with `schema` whose column holds `raw`.
    pub fn evaluate(fun: &str, args: &[LogicalExpr], schema: &Schema, raw: Option<&Value>) -> Result<Value> {
        let transform = Self::of_call(fun, args, schema)
            .ok_or_else(|| Error::query_execution(format!("function {fun} exists only in a partition key")))?;
        let raw = KeyDatum::from_value(raw.unwrap_or(&Value::Null), &transform.raw_type)?;
        transform.key_value(&transform.apply(&raw))
    }

    /// `key`, a value this transform gave, as a value of [`Self::key_type`].
    fn key_value(&self, key: &KeyDatum) -> Result<Value> {
        let out_of_range = || Error::query_execution(format!("{}() is out of range", self.func.name()));
        Ok(match (key, self.key_type()) {
            (KeyDatum::Null, _) => Value::Null,
            (KeyDatum::Int(n), DataType::Int2) => Value::Int2(i16::try_from(*n).map_err(|_| out_of_range())?),
            (KeyDatum::Int(n), DataType::Int4) => Value::Int4(i32::try_from(*n).map_err(|_| out_of_range())?),
            (KeyDatum::Int(n), _) => Value::Int8(*n),
            (KeyDatum::Text(text), _) => Value::String(text.clone()),
            (KeyDatum::Date(day), _) => {
                Value::Date(chrono::NaiveDate::from_num_days_from_ce_opt(*day).ok_or_else(out_of_range)?)
            }
            (KeyDatum::Timestamp(micros), _) => Value::Timestamp(
                chrono::DateTime::<chrono::Utc>::from_timestamp_micros(*micros).ok_or_else(out_of_range)?,
            ),
            _ => return Err(out_of_range()),
        })
    }
}

/// `n` rounded down to a multiple of `width`, but not below `least`.
fn round_down(n: i64, width: i64, least: i64) -> i64 {
    let width = width.max(1);
    n.div_euclid(width).checked_mul(width).unwrap_or(i64::MIN).max(least)
}

fn day_of(micros: i64) -> i32 {
    // At most 107 million days either way.
    i32::try_from(micros.div_euclid(MICROS_PER_DAY) + UNIX_EPOCH_DAY).unwrap_or(i32::MAX)
}

/// The date `day`, or the first or last one there is.
fn date_of(day: i32) -> chrono::NaiveDate {
    chrono::NaiveDate::from_num_days_from_ce_opt(day).unwrap_or(if day < 0 {
        chrono::NaiveDate::MIN
    } else {
        chrono::NaiveDate::MAX
    })
}

fn month_of(day: i32) -> i32 {
    use chrono::Datelike;
    let date = date_of(day);
    date.with_day(1).unwrap_or(date).num_days_from_ce()
}

fn year_of(day: i32) -> i64 {
    use chrono::Datelike;
    i64::from(date_of(day).year())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::protocol::postgres::handler::sqlstate_for_error;
    use crate::Column;

    fn schema() -> Schema {
        let column = |name: &str, data_type: DataType| Column::new(name, data_type);
        Schema::new(vec![
            column("ts", DataType::Timestamp),
            column("tz", DataType::Timestamptz),
            column("d", DataType::Date),
            column("t", DataType::Time),
            column("i2", DataType::Int2),
            column("i4", DataType::Int4),
            column("i8", DataType::Int8),
            column("s", DataType::Text),
            column("v", DataType::Varchar(Some(20))),
            column("c", DataType::Char(4)),
            column("n", DataType::Numeric),
            column("f4", DataType::Float4),
            column("f8", DataType::Float8),
            column("b", DataType::Boolean),
            column("bin", DataType::Bytea),
            column("u", DataType::Uuid),
            column("j", DataType::Jsonb),
            column("Odd Name", DataType::Int4),
        ])
    }

    fn transform(item: &str) -> KeyTransform {
        KeyTransform::recognise(item, &schema())
            .unwrap()
            .unwrap_or_else(|| panic!("{item}"))
    }

    fn datum(text: &str, data_type: &DataType) -> KeyDatum {
        KeyDatum::from_value(&Value::String(text.to_string()), data_type).unwrap()
    }

    fn ts(text: &str) -> KeyDatum {
        datum(text, &DataType::Timestamp)
    }

    fn date(text: &str) -> KeyDatum {
        datum(text, &DataType::Date)
    }

    fn text(text: &str) -> KeyDatum {
        KeyDatum::Text(text.to_string())
    }

    fn state(item: &str) -> String {
        match KeyTransform::recognise(item, &schema()) {
            Ok(found) => panic!("{item} gave {found:?}"),
            Err(e) => sqlstate_for_error(&e).to_string(),
        }
    }

    #[test]
    fn units_of_time_round_down_on_both_sides_of_1970() {
        for (item, raw, key) in [
            ("day(ts)", "2026-05-17 10:45:00", date("2026-05-17")),
            ("day(ts)", "2026-05-17 00:00:00", date("2026-05-17")),
            ("day(ts)", "2026-05-17 23:59:59.999999", date("2026-05-17")),
            ("day(ts)", "1970-01-01 00:00:00", date("1970-01-01")),
            ("day(ts)", "1969-12-31 23:59:59.999999", date("1969-12-31")),
            ("day(ts)", "9999-12-31 23:59:59", date("9999-12-31")),
            ("day(ts)", "0001-01-01 00:00:01", date("0001-01-01")),
            ("month(ts)", "2026-02-28 23:59:59.999999", date("2026-02-01")),
            ("month(ts)", "1969-12-31 23:59:59.999999", date("1969-12-01")),
            ("month(ts)", "9999-12-31 23:59:59", date("9999-12-01")),
            ("year(ts)", "1969-12-31 23:59:59.999999", KeyDatum::Int(1969)),
            ("year(ts)", "1970-01-01 00:00:00", KeyDatum::Int(1970)),
            ("year(ts)", "9999-12-31 23:59:59", KeyDatum::Int(9999)),
            ("hour(ts)", "2026-05-17 10:45:00", ts("2026-05-17 10:00:00")),
            ("hour(ts)", "2026-05-17 10:00:00", ts("2026-05-17 10:00:00")),
            ("hour(ts)", "1969-12-31 23:59:59.999999", ts("1969-12-31 23:00:00")),
        ] {
            assert_eq!(transform(item).apply(&ts(raw)), key, "{item} of {raw}");
        }
        for (item, key) in [
            ("day(d)", date("2024-02-29")),
            ("month(d)", date("2024-02-01")),
            ("year(d)", KeyDatum::Int(2024)),
        ] {
            assert_eq!(transform(item).apply(&date("2024-02-29")), key, "{item}");
        }
    }

    #[test]
    fn no_time_is_out_of_range() {
        for micros in [i64::MIN, i64::MIN + 1, i64::MAX] {
            for item in ["day(ts)", "month(ts)", "year(ts)", "hour(ts)"] {
                let key = transform(item).apply(&KeyDatum::Timestamp(micros));
                assert_ne!(key, KeyDatum::Null, "{item} of {micros}");
            }
        }
        for day in [i32::MIN, i32::MAX] {
            for item in ["day(d)", "month(d)", "year(d)"] {
                let key = transform(item).apply(&KeyDatum::Date(day));
                assert_ne!(key, KeyDatum::Null, "{item} of {day}");
            }
        }
    }

    #[test]
    fn integers_are_truncated_toward_minus_infinity() {
        let ten = transform("truncate(i8, 10)");
        for (raw, key) in [
            (0, 0),
            (9, 0),
            (10, 10),
            (-1, -10),
            (-10, -10),
            (-11, -20),
            (i64::MAX, i64::MAX - 7),
            (i64::MIN, i64::MIN),
            (i64::MIN + 7, i64::MIN),
            (i64::MIN + 8, i64::MIN + 8),
        ] {
            assert_eq!(ten.apply(&KeyDatum::Int(raw)), KeyDatum::Int(key), "{raw}");
        }
        for (item, least) in [
            ("truncate(i2, 10)", i64::from(i16::MIN)),
            ("truncate(i4, 10)", i64::from(i32::MIN)),
            ("truncate(i2, 100000)", i64::from(i16::MIN)),
            ("truncate(i4, 2147483647)", i64::from(i32::MIN)),
        ] {
            let transform = transform(item);
            let key = transform.apply(&KeyDatum::Int(least));
            assert_eq!(key, KeyDatum::Int(least), "{item}");
            assert!(transform.key_value(&key).is_ok(), "{item}");
        }
    }

    #[test]
    fn texts_are_truncated_by_characters() {
        let three = transform("truncate(s, 3)");
        for (raw, key) in [
            ("", ""),
            ("ab", "ab"),
            ("abc", "abc"),
            ("abcd", "abc"),
            ("ab\u{1F600}", "ab\u{1F600}"),
            ("ab\u{1F600}d", "ab\u{1F600}"),
            ("\u{e9}\u{e9}\u{e9}\u{e9}", "\u{e9}\u{e9}\u{e9}"),
        ] {
            assert_eq!(three.apply(&text(raw)), text(key), "{raw}");
        }
        assert_eq!(transform("truncate(v, 2147483647)").apply(&text("abc")), text("abc"));
    }

    #[test]
    fn buckets_are_the_hash_of_the_canonical_value() {
        let four = transform("bucket(i4, 4)");
        for n in [0i64, 1, -1, 7, i64::from(i32::MIN)] {
            let expected = partition_hash(&[KeyDatum::Int(n)]) % 4;
            assert_eq!(
                four.apply(&KeyDatum::Int(n)),
                KeyDatum::Int(i64::try_from(expected).unwrap())
            );
        }
        // One number has one bucket however it is written.
        let numeric = transform("bucket(n, 65536)");
        let of = |text: &str| numeric.apply(&datum(text, &DataType::Numeric));
        assert_eq!(of("1.50"), of("1.5"));
        assert_eq!(of("0"), of("-0.00"));
        assert_eq!(transform("bucket(s, 1)").apply(&text("")), KeyDatum::Int(0));
        // The values themselves are pinned: they are in the partitions of stored tables.
        assert_eq!(transform("bucket(i8, 16)").apply(&KeyDatum::Int(42)), KeyDatum::Int(7));
        assert_eq!(transform("bucket(s, 16)").apply(&text("acme")), KeyDatum::Int(12));
    }

    #[test]
    fn null_stays_null() {
        for item in [
            "day(ts)",
            "month(d)",
            "year(tz)",
            "hour(ts)",
            "truncate(i2, 5)",
            "truncate(s, 5)",
            "bucket(u, 9)",
        ] {
            assert_eq!(transform(item).apply(&KeyDatum::Null), KeyDatum::Null, "{item}");
        }
    }

    #[test]
    fn all_but_bucket_keep_the_order() {
        let times: Vec<KeyDatum> = [
            "0001-01-01 00:00:00",
            "1969-11-30 23:59:59.999999",
            "1969-12-31 22:59:59.999999",
            "1969-12-31 23:59:59.999999",
            "1970-01-01 00:00:00",
            "1970-01-01 00:00:00.000001",
            "2024-02-29 12:00:00",
            "2024-03-01 00:00:00",
            "9999-12-31 23:59:59.999999",
        ]
        .iter()
        .map(|text| ts(text))
        .collect();
        let ints: Vec<KeyDatum> = [i64::MIN, i64::MIN + 9, -21, -20, -1, 0, 1, 19, 20, i64::MAX]
            .iter()
            .map(|n| KeyDatum::Int(*n))
            .collect();
        let texts: Vec<KeyDatum> = [
            "",
            "a",
            "ab",
            "aba",
            "abb",
            "ac",
            "z",
            "\u{e9}",
            "\u{ffff}",
            "\u{1F600}",
        ]
        .iter()
        .map(|s| text(s))
        .collect();
        for (item, ordered) in [
            ("day(ts)", &times),
            ("month(ts)", &times),
            ("year(ts)", &times),
            ("hour(ts)", &times),
            ("truncate(i8, 10)", &ints),
            ("truncate(s, 2)", &texts),
        ] {
            let transform = transform(item);
            assert!(transform.is_monotone(), "{item}");
            for pair in ordered.windows(2) {
                assert!(pair[0].total_cmp(&pair[1]).is_lt(), "{pair:?}");
                let keys = (transform.apply(&pair[0]), transform.apply(&pair[1]));
                assert!(keys.0.total_cmp(&keys.1).is_le(), "{item}: {pair:?} gave {keys:?}");
            }
        }
        assert!(!transform("bucket(i4, 4)").is_monotone());
    }

    #[test]
    fn a_range_ends_with_the_whole_unit() {
        let month = transform("month(ts)");
        for (upper, end) in [
            ("2026-01-01", "2026-01-01"),
            ("2026-01-15", "2026-02-01"),
            ("2026-01-31", "2026-02-01"),
            ("2026-02-02", "2026-03-01"),
            ("2026-12-31", "2027-01-01"),
            ("2024-02-29", "2024-03-01"),
        ] {
            assert_eq!(month.end_of(&date(upper), false), date(end), "{upper}");
        }
        assert_eq!(month.end_of(&date("2026-01-01"), true), date("2026-02-01"));
        assert_eq!(month.end_of(&date("2026-01-15"), true), date("2026-02-01"));
        let day = transform("day(ts)");
        assert_eq!(day.end_of(&date("2026-01-15"), false), date("2026-01-15"));
        assert_eq!(day.end_of(&date("2026-12-31"), true), date("2027-01-01"));
        let hour = transform("hour(ts)");
        assert_eq!(
            hour.end_of(&ts("2026-01-15 10:00:00"), false),
            ts("2026-01-15 10:00:00")
        );
        assert_eq!(
            hour.end_of(&ts("2026-01-15 10:00:00.000001"), false),
            ts("2026-01-15 11:00:00")
        );
        assert_eq!(hour.end_of(&ts("2026-01-15 23:00:00"), true), ts("2026-01-16 00:00:00"));
        assert_eq!(day.end_of(&KeyDatum::Date(i32::MAX), true), KeyDatum::Date(i32::MAX));
        assert_eq!(
            hour.end_of(&KeyDatum::Timestamp(i64::MAX), true)
                .total_cmp(&ts("9999-01-01")),
            std::cmp::Ordering::Greater
        );
    }

    #[test]
    fn a_call_with_exactly_the_name_and_a_column_is_a_transform() {
        for item in [
            "day(ts)",
            " DAY ( ts ) ",
            "(day(ts))",
            "day(TS)",
            "Day(\"ts\")",
            "day(/* when */ ts)",
        ] {
            let found = transform(item);
            assert_eq!(
                (found.func, found.column.as_str()),
                (TransformFunc::Day, "ts"),
                "{item}"
            );
        }
        assert_eq!(
            transform("bucket(\"Odd Name\", 65536)").func,
            TransformFunc::Bucket(65_536)
        );
        assert_eq!(
            transform("truncate(i4, 2147483647)").func,
            TransformFunc::Truncate(2_147_483_647)
        );
        for item in [
            "ts",
            "lower(s)",
            "date_trunc('day', ts)",
            "trunc(n, 1)",
            "extract(day FROM ts)",
            "day(ts) + 1",
            "day(ts)::text",
            "dayofmonth(ts)",
            "not sql at all (",
        ] {
            assert_eq!(KeyTransform::recognise(item, &schema()).unwrap(), None, "{item}");
        }
    }

    #[test]
    fn what_looks_like_a_transform_and_is_none_is_refused() {
        for (item, code) in [
            ("bucket(lower(s), 4)", "0A000"),
            ("day(ts + '1h')", "0A000"),
            ("day('2026-01-01')", "0A000"),
            ("day()", "42P17"),
            ("day(ts, 1)", "42P17"),
            ("day(*)", "42P17"),
            ("day(DISTINCT ts)", "42P17"),
            ("day(ts) OVER ()", "42P17"),
            ("bucket(i4)", "42P17"),
            ("bucket(i4, 4, 4)", "42P17"),
            ("bucket(i4, 4.5)", "42P17"),
            ("bucket(i4, '4')", "42P17"),
            ("bucket(i4, 2 + 2)", "42P17"),
            ("bucket(i4, i2)", "42P17"),
            ("bucket(i4, 0)", "22023"),
            ("bucket(i4, -1)", "22023"),
            ("bucket(i4, 65537)", "22023"),
            ("truncate(i4, 0)", "22023"),
            ("truncate(i4, 2147483648)", "22023"),
            ("truncate(i4, 99999999999999999999999999999999999999999999)", "22023"),
            ("public.bucket(i4, 4)", "42P17"),
            ("\"bucket\"(i4, 4)", "42P17"),
            ("pg_catalog.day(ts)", "42P17"),
            ("__partition_day(ts)", "42P17"),
            ("day(nowhere)", "42703"),
            ("hour(d)", "0A000"),
            ("day(t)", "0A000"),
            ("day(s)", "0A000"),
            ("truncate(n, 2)", "0A000"),
            ("truncate(ts, 2)", "0A000"),
            ("truncate(c, 2)", "0A000"),
            ("bucket(f4, 4)", "0A000"),
            ("bucket(f8, 4)", "0A000"),
            ("bucket(b, 4)", "0A000"),
            ("bucket(c, 4)", "0A000"),
            ("bucket(j, 4)", "0A000"),
        ] {
            assert_eq!(state(item), code, "{item}");
        }
    }

    #[test]
    fn the_stored_expression_gives_the_transform_back() {
        for item in [
            "day(ts)",
            "month(tz)",
            "year(d)",
            "hour(tz)",
            "truncate(i2, 7)",
            "truncate(v, 7)",
            "bucket(bin, 7)",
            "bucket(t, 7)",
            "bucket(u, 7)",
            "bucket(\"Odd Name\", 7)",
        ] {
            let found = transform(item);
            assert_eq!(KeyTransform::of(&found.to_expr(), &schema()), Some(found), "{item}");
        }
        let of_the_query = LogicalExpr::ScalarFunction {
            fun: "day".to_string(),
            args: vec![LogicalExpr::Column {
                table: None,
                name: "ts".to_string(),
            }],
        };
        assert_eq!(KeyTransform::of(&of_the_query, &schema()), None);
    }

    #[test]
    fn key_values_have_the_key_type() {
        let sample = |raw_type: &DataType| match raw_type {
            DataType::Date => date("2026-05-17"),
            DataType::Timestamp | DataType::Timestamptz => ts("2026-05-17 10:45:00"),
            DataType::Text | DataType::Varchar(_) => text("abcdef"),
            _ => KeyDatum::Int(17),
        };
        for (item, key_type) in [
            ("day(ts)", DataType::Date),
            ("month(tz)", DataType::Date),
            ("year(d)", DataType::Int4),
            ("hour(tz)", DataType::Timestamp),
            ("truncate(i2, 7)", DataType::Int2),
            ("truncate(i4, 7)", DataType::Int4),
            ("truncate(i8, 7)", DataType::Int8),
            ("truncate(v, 7)", DataType::Text),
            ("bucket(i8, 7)", DataType::Int4),
        ] {
            let transform = transform(item);
            assert_eq!(transform.key_type(), key_type, "{item}");
            let key = transform.apply(&sample(&transform.raw_type));
            let value = transform.key_value(&key).unwrap();
            // The value is of the key's type already: reading it back changes nothing.
            assert_eq!(KeyDatum::from_value(&value, &key_type).unwrap(), key, "{item}");
        }
    }

    #[test]
    fn postgres_gets_an_immutable_expression() {
        for (item, sql) in [
            ("day(ts)", Some(r#""ts"::date"#)),
            ("day(d)", Some(r#""d"::date"#)),
            ("day(tz)", Some(r#"("tz" AT TIME ZONE 'UTC')::date"#)),
            ("month(ts)", Some(r#"date_trunc('month', "ts")::date"#)),
            ("month(d)", Some(r#"date_trunc('month', "d"::timestamp)::date"#)),
            ("year(d)", Some(r#"extract(year FROM "d")::int"#)),
            ("year(tz)", Some(r#"extract(year FROM ("tz" AT TIME ZONE 'UTC'))::int"#)),
            ("hour(ts)", Some(r#"date_trunc('hour', "ts")"#)),
            ("truncate(i4, 10)", Some(r#""i4" - (("i4" % 10) + 10) % 10"#)),
            (
                "truncate(i4, 2000000000)",
                Some(r#""i4"::bigint - (("i4"::bigint % 2000000000) + 2000000000) % 2000000000"#),
            ),
            (
                "truncate(\"Odd Name\", 2)",
                Some(r#""Odd Name" - (("Odd Name" % 2) + 2) % 2"#),
            ),
            ("truncate(v, 3)", Some(r#""left"("v", 3)"#)),
            ("bucket(i4, 4)", None),
        ] {
            assert_eq!(transform(item).postgres_sql().as_deref(), sql, "{item}");
        }
    }

    #[test]
    fn mysql_names_stay_numbers() {
        for (item, kept) in [
            ("DAY(ts)", Some("extract(day FROM ts)")),
            ("month(ts)", Some("extract(month FROM ts)")),
            ("Hour(\"Odd Name\")", Some("extract(hour FROM \"Odd Name\")")),
            ("day(date(ts))", Some("extract(day FROM date(ts))")),
            ("year(date(ts))", Some("extract(year FROM date(ts))")),
            ("YEAR(ts)", None),
            ("bucket(i4, 4)", None),
            ("month(ts) + 1", None),
            ("ts", None),
        ] {
            assert_eq!(mysql_item(item).unwrap().as_deref(), kept, "{item}");
        }
        assert_eq!(sqlstate_for_error(&mysql_item("TRUNCATE(i4, 2)").unwrap_err()), "0A000");
    }
}
