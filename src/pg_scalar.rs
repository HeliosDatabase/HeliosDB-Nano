#![forbid(unsafe_code)]
//! Pure-Rust PostgreSQL 18 extended scalar types backed by `Value::PgScalar(SharedPgScalar)`.
//!
//! Covers:
//! - SQL/JSON Path (`jsonpath`)
//! - Ranges & Multiranges (`int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange`, and `*multirange`)
//! - Network addresses (`inet`, `cidr`, `macaddr`, `macaddr8`)
//! - 2-D Geometry (`point`, `line`, `lseg`, `box`, `path`, `polygon`, `circle`)
//! - System OID & financial/LSN scalars (`oid`, `regclass`, `regtype`, `regproc`, `money`, `pg_lsn`)

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{DataType, Error, Result, Value};

/// Arc-wrapped [`PgScalar`] serialized as `(type_tag, pg_text)` so `Value` remains
/// 40 bytes and bincode / `prefix_decode` stay compact and backward-compatible.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SharedPgScalar(pub Arc<PgScalar>);

impl SharedPgScalar {
    /// Wrap a [`PgScalar`] in `Arc`.
    pub fn new(scalar: PgScalar) -> Self {
        Self(Arc::new(scalar))
    }

    /// Reconstruct from persisted `(tag, text)` pair.
    pub fn from_tag_and_text(tag: u8, text: &str) -> Result<Self> {
        PgScalar::from_tag_and_text(tag, text).map(Self::new)
    }
}

impl fmt::Display for SharedPgScalar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.to_pg_text())
    }
}

impl Serialize for SharedPgScalar {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        (self.0.type_tag(), self.0.to_pg_text()).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SharedPgScalar {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let (tag, text): (u8, String) = Deserialize::deserialize(deserializer)?;
        Self::from_tag_and_text(tag, &text).map_err(serde::de::Error::custom)
    }
}

/// Ordered wrapper around `f64` (normalizing `-0.0` -> `+0.0` for `Eq`/`Hash`).
#[derive(Debug, Clone, Copy)]
pub struct OrdF64(pub f64);

impl OrdF64 {
    /// Normalize signed zero.
    pub fn norm(self) -> f64 {
        if self.0 == 0.0 {
            0.0
        } else {
            self.0
        }
    }

    /// Canonical bit representation for hashing/equality.
    pub fn canonical_bits(self) -> u64 {
        if self.0.is_nan() {
            f64::NAN.to_bits()
        } else {
            self.norm().to_bits()
        }
    }
}

impl PartialEq for OrdF64 {
    fn eq(&self, other: &Self) -> bool {
        self.canonical_bits() == other.canonical_bits()
    }
}

impl Eq for OrdF64 {}

impl Hash for OrdF64 {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical_bits().hash(state);
    }
}

/// Range bound.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RangeBound<T> {
    /// Unbounded endpoint (`(, ...)` or `(..., )`).
    Unbounded,
    /// Inclusive bound (`[x`).
    Inclusive(T),
    /// Exclusive bound (`(x`).
    Exclusive(T),
}

/// PostgreSQL range value (`empty` or canonical `[lo, hi)` / `[lo, hi]`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PgRange<T> {
    /// Empty range (`empty`).
    Empty,
    /// Non-empty range with canonicalized lower & upper bounds.
    Span {
        /// Lower bound.
        lower: RangeBound<T>,
        /// Upper bound.
        upper: RangeBound<T>,
    },
}

/// Canonical decimal value stored by normalized string + parsed `Decimal` comparison.
#[derive(Debug, Clone)]
pub struct PgNum(pub Decimal);

impl PartialEq for PgNum {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for PgNum {}

impl Hash for PgNum {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.normalize().to_string().hash(state);
    }
}

/// PostgreSQL `inet` / `cidr` value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PgInet {
    /// IPv4 or IPv6 address.
    pub addr: IpAddr,
    /// Prefix length (`0..=32` or `0..=128`).
    pub prefix: u8,
    /// `true` for `cidr`, `false` for `inet`.
    pub is_cidr: bool,
}

/// 2-D Cartesian point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgPoint {
    /// X coordinate.
    pub x: OrdF64,
    /// Y coordinate.
    pub y: OrdF64,
}

impl PgPoint {
    /// Construct from `(f64, f64)`.
    pub fn new(x: f64, y: f64) -> Self {
        Self {
            x: OrdF64(x),
            y: OrdF64(y),
        }
    }

    /// Euclidean distance between two points.
    pub fn dist(self, other: Self) -> f64 {
        let dx = self.x.0 - other.x.0;
        let dy = self.y.0 - other.y.0;
        dx.hypot(dy)
    }
}

/// Infinite line `Ax + By + C = 0` (`{A,B,C}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PgLine {
    /// Coefficient A.
    pub a: OrdF64,
    /// Coefficient B.
    pub b: OrdF64,
    /// Constant C.
    pub c: OrdF64,
}

/// Variant union of PG 18 extended scalar types.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PgScalar {
    /// `jsonpath` compiled/validated path text.
    Jsonpath(String),
    /// `int4range`.
    Int4Range(PgRange<i32>),
    /// `int8range`.
    Int8Range(PgRange<i64>),
    /// `numrange`.
    NumRange(PgRange<PgNum>),
    /// `tsrange` (naive UTC microseconds).
    TsRange(PgRange<i64>),
    /// `tstzrange` (UTC microseconds).
    TstzRange(PgRange<i64>),
    /// `daterange` (days since 1970-01-01).
    DateRange(PgRange<i32>),
    /// `int4multirange`.
    Int4Multirange(Vec<PgRange<i32>>),
    /// `int8multirange`.
    Int8Multirange(Vec<PgRange<i64>>),
    /// `nummultirange`.
    NumMultirange(Vec<PgRange<PgNum>>),
    /// `tsmultirange`.
    TsMultirange(Vec<PgRange<i64>>),
    /// `tstzmultirange`.
    TstzMultirange(Vec<PgRange<i64>>),
    /// `datemultirange`.
    DateMultirange(Vec<PgRange<i32>>),
    /// `inet`.
    Inet(PgInet),
    /// `cidr`.
    Cidr(PgInet),
    /// `macaddr`.
    Macaddr([u8; 6]),
    /// `macaddr8`.
    Macaddr8([u8; 8]),
    /// `point`.
    Point(PgPoint),
    /// `line`.
    Line(PgLine),
    /// `lseg`.
    Lseg(PgPoint, PgPoint),
    /// `box` normalized `((hi_x, hi_y), (lo_x, lo_y))`.
    Box2D(PgPoint, PgPoint),
    /// `path`.
    GeoPath {
        /// `true` for closed `((...))`, `false` for open `[(...)]`.
        closed: bool,
        /// Vertices in order.
        points: Vec<PgPoint>,
    },
    /// `polygon`.
    Polygon(Vec<PgPoint>),
    /// `circle`.
    Circle {
        /// Center point.
        center: PgPoint,
        /// Radius (`>= 0`).
        radius: OrdF64,
    },
    /// `oid`.
    Oid(u32),
    /// `regclass`.
    RegClass(String),
    /// `regtype`.
    RegType(String),
    /// `regproc`.
    RegProc(String),
    /// `money` (cents, 1/100 currency unit).
    Money(i64),
    /// `pg_lsn` (`X/Y` 64-bit log sequence number).
    PgLsn(u64),
}

impl PgScalar {
    /// Persistent `u8` tag stored inside `SharedPgScalar` serialization and `prefix_decode`.
    pub fn type_tag(&self) -> u8 {
        match self {
            PgScalar::Jsonpath(_) => 1,
            PgScalar::Int4Range(_) => 2,
            PgScalar::Int8Range(_) => 3,
            PgScalar::NumRange(_) => 4,
            PgScalar::TsRange(_) => 5,
            PgScalar::TstzRange(_) => 6,
            PgScalar::DateRange(_) => 7,
            PgScalar::Int4Multirange(_) => 8,
            PgScalar::Int8Multirange(_) => 9,
            PgScalar::NumMultirange(_) => 10,
            PgScalar::TsMultirange(_) => 11,
            PgScalar::TstzMultirange(_) => 12,
            PgScalar::DateMultirange(_) => 13,
            PgScalar::Inet(_) => 14,
            PgScalar::Cidr(_) => 15,
            PgScalar::Macaddr(_) => 16,
            PgScalar::Macaddr8(_) => 17,
            PgScalar::Point(_) => 18,
            PgScalar::Line(_) => 19,
            PgScalar::Lseg(_, _) => 20,
            PgScalar::Box2D(_, _) => 21,
            PgScalar::GeoPath { .. } => 22,
            PgScalar::Polygon(_) => 23,
            PgScalar::Circle { .. } => 24,
            PgScalar::Oid(_) => 25,
            PgScalar::RegClass(_) => 26,
            PgScalar::RegType(_) => 27,
            PgScalar::RegProc(_) => 28,
            PgScalar::Money(_) => 29,
            PgScalar::PgLsn(_) => 30,
        }
    }

    /// Corresponding [`DataType`].
    pub fn data_type(&self) -> DataType {
        match self {
            PgScalar::Jsonpath(_) => DataType::Jsonpath,
            PgScalar::Int4Range(_) => DataType::Int4Range,
            PgScalar::Int8Range(_) => DataType::Int8Range,
            PgScalar::NumRange(_) => DataType::NumRange,
            PgScalar::TsRange(_) => DataType::TsRange,
            PgScalar::TstzRange(_) => DataType::TstzRange,
            PgScalar::DateRange(_) => DataType::DateRange,
            PgScalar::Int4Multirange(_) => DataType::Int4Multirange,
            PgScalar::Int8Multirange(_) => DataType::Int8Multirange,
            PgScalar::NumMultirange(_) => DataType::NumMultirange,
            PgScalar::TsMultirange(_) => DataType::TsMultirange,
            PgScalar::TstzMultirange(_) => DataType::TstzMultirange,
            PgScalar::DateMultirange(_) => DataType::DateMultirange,
            PgScalar::Inet(_) => DataType::Inet,
            PgScalar::Cidr(_) => DataType::Cidr,
            PgScalar::Macaddr(_) => DataType::Macaddr,
            PgScalar::Macaddr8(_) => DataType::Macaddr8,
            PgScalar::Point(_) => DataType::Point,
            PgScalar::Line(_) => DataType::Line,
            PgScalar::Lseg(_, _) => DataType::Lseg,
            PgScalar::Box2D(_, _) => DataType::Box2D,
            PgScalar::GeoPath { .. } => DataType::GeoPath,
            PgScalar::Polygon(_) => DataType::Polygon,
            PgScalar::Circle { .. } => DataType::Circle,
            PgScalar::Oid(_) => DataType::Oid,
            PgScalar::RegClass(_) => DataType::RegClass,
            PgScalar::RegType(_) => DataType::RegType,
            PgScalar::RegProc(_) => DataType::RegProc,
            PgScalar::Money(_) => DataType::Money,
            PgScalar::PgLsn(_) => DataType::PgLsn,
        }
    }

    /// Canonical PostgreSQL text representation.
    pub fn to_pg_text(&self) -> String {
        match self {
            PgScalar::Jsonpath(s) => s.clone(),
            PgScalar::Int4Range(r) => fmt_range(r, |v| v.to_string()),
            PgScalar::Int8Range(r) => fmt_range(r, |v| v.to_string()),
            PgScalar::NumRange(r) => fmt_range(r, |v| v.0.normalize().to_string()),
            PgScalar::TsRange(r) => fmt_range(r, |v| fmt_ts(*v)),
            PgScalar::TstzRange(r) => fmt_range(r, |v| fmt_tstz(*v)),
            PgScalar::DateRange(r) => fmt_range(r, |v| fmt_date(*v)),
            PgScalar::Int4Multirange(rs) => fmt_multirange(rs, |v| v.to_string()),
            PgScalar::Int8Multirange(rs) => fmt_multirange(rs, |v| v.to_string()),
            PgScalar::NumMultirange(rs) => fmt_multirange(rs, |v| v.0.normalize().to_string()),
            PgScalar::TsMultirange(rs) => fmt_multirange(rs, |v| fmt_ts(*v)),
            PgScalar::TstzMultirange(rs) => fmt_multirange(rs, |v| fmt_tstz(*v)),
            PgScalar::DateMultirange(rs) => fmt_multirange(rs, |v| fmt_date(*v)),
            PgScalar::Inet(ip) => ip.format_pg(),
            PgScalar::Cidr(ip) => format!("{}/{}", ip.addr, ip.prefix),
            PgScalar::Macaddr(b) => format!(
                "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                b[0], b[1], b[2], b[3], b[4], b[5]
            ),
            PgScalar::Macaddr8(b) => format!(
                "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
                b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]
            ),
            PgScalar::Point(p) => format!("({},{})", fmt_f64(p.x.norm()), fmt_f64(p.y.norm())),
            PgScalar::Line(l) => format!(
                "{{{},{},{}}}",
                fmt_f64(l.a.norm()),
                fmt_f64(l.b.norm()),
                fmt_f64(l.c.norm())
            ),
            PgScalar::Lseg(a, b) => format!(
                "[({},{}),({},{})]",
                fmt_f64(a.x.norm()),
                fmt_f64(a.y.norm()),
                fmt_f64(b.x.norm()),
                fmt_f64(b.y.norm())
            ),
            PgScalar::Box2D(hi, lo) => format!(
                "({},{}),({},{})",
                fmt_f64(hi.x.norm()),
                fmt_f64(hi.y.norm()),
                fmt_f64(lo.x.norm()),
                fmt_f64(lo.y.norm())
            ),
            PgScalar::GeoPath { closed, points } => {
                let inner: Vec<String> = points
                    .iter()
                    .map(|p| format!("({},{})", fmt_f64(p.x.norm()), fmt_f64(p.y.norm())))
                    .collect();
                if *closed {
                    format!("({})", inner.join(","))
                } else {
                    format!("[{}]", inner.join(","))
                }
            }
            PgScalar::Polygon(pts) => {
                let inner: Vec<String> = pts
                    .iter()
                    .map(|p| format!("({},{})", fmt_f64(p.x.norm()), fmt_f64(p.y.norm())))
                    .collect();
                format!("({})", inner.join(","))
            }
            PgScalar::Circle { center, radius } => format!(
                "<({},{}),{}>",
                fmt_f64(center.x.norm()),
                fmt_f64(center.y.norm()),
                fmt_f64(radius.norm())
            ),
            PgScalar::Oid(n) => n.to_string(),
            PgScalar::RegClass(s) | PgScalar::RegType(s) | PgScalar::RegProc(s) => s.clone(),
            PgScalar::Money(cents) => fmt_money(*cents),
            PgScalar::PgLsn(lsn) => format!("{:X}/{:X}", (*lsn >> 32) as u32, (*lsn & 0xFFFF_FFFF) as u32),
        }
    }

    /// Reconstruct from persisted `u8` tag + canonical text.
    pub fn from_tag_and_text(tag: u8, text: &str) -> Result<Self> {
        let dt = match tag {
            1 => DataType::Jsonpath,
            2 => DataType::Int4Range,
            3 => DataType::Int8Range,
            4 => DataType::NumRange,
            5 => DataType::TsRange,
            6 => DataType::TstzRange,
            7 => DataType::DateRange,
            8 => DataType::Int4Multirange,
            9 => DataType::Int8Multirange,
            10 => DataType::NumMultirange,
            11 => DataType::TsMultirange,
            12 => DataType::TstzMultirange,
            13 => DataType::DateMultirange,
            14 => DataType::Inet,
            15 => DataType::Cidr,
            16 => DataType::Macaddr,
            17 => DataType::Macaddr8,
            18 => DataType::Point,
            19 => DataType::Line,
            20 => DataType::Lseg,
            21 => DataType::Box2D,
            22 => DataType::GeoPath,
            23 => DataType::Polygon,
            24 => DataType::Circle,
            25 => DataType::Oid,
            26 => DataType::RegClass,
            27 => DataType::RegType,
            28 => DataType::RegProc,
            29 => DataType::Money,
            30 => DataType::PgLsn,
            _ => {
                return Err(Error::storage(format!("Unknown PgScalar tag: {tag}")));
            }
        };
        Self::parse_for_data_type(&dt, text)
    }

    /// Parse text according to a target [`DataType`] (enforcing PG 22P02 syntax rules).
    pub fn parse_for_data_type(dt: &DataType, raw: &str) -> Result<Self> {
        let text = raw.trim();
        match dt {
            DataType::Jsonpath => {
                crate::sql::json_sql_std::validate_jsonpath_syntax(text)?;
                Ok(PgScalar::Jsonpath(text.to_string()))
            }
            DataType::Int4Range => {
                parse_discrete_range(text, parse_i32_str, |v| v.checked_add(1)).map(PgScalar::Int4Range)
            }
            DataType::Int8Range => {
                parse_discrete_range(text, parse_i64_str, |v| v.checked_add(1)).map(PgScalar::Int8Range)
            }
            DataType::NumRange => parse_continuous_range(text, |s| {
                s.parse::<Decimal>()
                    .map(PgNum)
                    .map_err(|e| Error::sql_state("22P02", format!("invalid input syntax for type numeric: {e}")))
            })
            .map(PgScalar::NumRange),
            DataType::TsRange => parse_continuous_range(text, parse_ts_micros).map(PgScalar::TsRange),
            DataType::TstzRange => parse_continuous_range(text, parse_tstz_micros).map(PgScalar::TstzRange),
            DataType::DateRange => {
                parse_discrete_range(text, parse_date_days, |d| d.checked_add(1)).map(PgScalar::DateRange)
            }
            DataType::Int4Multirange => parse_multirange(text, |item| {
                parse_discrete_range(item, parse_i32_str, |v| v.checked_add(1))
            })
            .map(PgScalar::Int4Multirange),
            DataType::Int8Multirange => parse_multirange(text, |item| {
                parse_discrete_range(item, parse_i64_str, |v| v.checked_add(1))
            })
            .map(PgScalar::Int8Multirange),
            DataType::NumMultirange => parse_multirange(text, |item| {
                parse_continuous_range(item, |s| {
                    s.parse::<Decimal>()
                        .map(PgNum)
                        .map_err(|e| Error::sql_state("22P02", format!("invalid input syntax for type numeric: {e}")))
                })
            })
            .map(PgScalar::NumMultirange),
            DataType::TsMultirange => {
                parse_multirange(text, |item| parse_continuous_range(item, parse_ts_micros)).map(PgScalar::TsMultirange)
            }
            DataType::TstzMultirange => parse_multirange(text, |item| parse_continuous_range(item, parse_tstz_micros))
                .map(PgScalar::TstzMultirange),
            DataType::DateMultirange => parse_multirange(text, |item| {
                parse_discrete_range(item, parse_date_days, |d| d.checked_add(1))
            })
            .map(PgScalar::DateMultirange),
            DataType::Inet => PgInet::parse(text, false).map(PgScalar::Inet),
            DataType::Cidr => PgInet::parse(text, true).map(PgScalar::Cidr),
            DataType::Macaddr => parse_macaddr(text).map(PgScalar::Macaddr),
            DataType::Macaddr8 => parse_macaddr8(text).map(PgScalar::Macaddr8),
            DataType::Point => parse_point(text).map(PgScalar::Point),
            DataType::Line => parse_line(text).map(PgScalar::Line),
            DataType::Lseg => {
                let (a, b) = parse_two_points(text, true)?;
                Ok(PgScalar::Lseg(a, b))
            }
            DataType::Box2D => {
                let (a, b) = parse_two_points(text, false)?;
                Ok(PgScalar::Box2D(
                    PgPoint::new(a.x.0.max(b.x.0), a.y.0.max(b.y.0)),
                    PgPoint::new(a.x.0.min(b.x.0), a.y.0.min(b.y.0)),
                ))
            }
            DataType::GeoPath => {
                let (closed, points) = parse_path(text)?;
                Ok(PgScalar::GeoPath { closed, points })
            }
            DataType::Polygon => {
                let pts = parse_point_list_paren(text, "polygon")?;
                if pts.is_empty() {
                    return Err(Error::sql_state("22P02", "invalid input syntax for type polygon"));
                }
                Ok(PgScalar::Polygon(pts))
            }
            DataType::Circle => parse_circle(text),
            DataType::Oid => parse_oid(text).map(PgScalar::Oid),
            DataType::RegClass => Ok(PgScalar::RegClass(text.to_string())),
            DataType::RegType => Ok(PgScalar::RegType(text.to_string())),
            DataType::RegProc => Ok(PgScalar::RegProc(text.to_string())),
            DataType::Money => parse_money(text).map(PgScalar::Money),
            DataType::PgLsn => parse_pg_lsn(text).map(PgScalar::PgLsn),
            _ => Err(Error::query_execution(format!("Type {dt} is not a PgScalar type"))),
        }
    }

    /// Lexical / logical comparison for two scalars of the same family.
    pub fn cmp_same(&self, other: &Self) -> Result<Ordering> {
        match (self, other) {
            (PgScalar::Oid(a), PgScalar::Oid(b)) => Ok(a.cmp(b)),
            (PgScalar::Money(a), PgScalar::Money(b)) => Ok(a.cmp(b)),
            (PgScalar::PgLsn(a), PgScalar::PgLsn(b)) => Ok(a.cmp(b)),
            (PgScalar::Inet(a), PgScalar::Inet(b))
            | (PgScalar::Cidr(a), PgScalar::Cidr(b))
            | (PgScalar::Inet(a), PgScalar::Cidr(b))
            | (PgScalar::Cidr(a), PgScalar::Inet(b)) => Ok(a.cmp_pg(b)),
            (PgScalar::Macaddr(a), PgScalar::Macaddr(b)) => Ok(a.cmp(b)),
            (PgScalar::Macaddr8(a), PgScalar::Macaddr8(b)) => Ok(a.cmp(b)),
            (PgScalar::Int4Range(a), PgScalar::Int4Range(b)) => Ok(cmp_range(a, b)),
            (PgScalar::Int8Range(a), PgScalar::Int8Range(b)) => Ok(cmp_range(a, b)),
            (PgScalar::NumRange(a), PgScalar::NumRange(b)) => Ok(cmp_range_with(a, b, |x, y| x.0.cmp(&y.0))),
            (PgScalar::TsRange(a), PgScalar::TsRange(b)) | (PgScalar::TstzRange(a), PgScalar::TstzRange(b)) => {
                Ok(cmp_range(a, b))
            }
            (PgScalar::DateRange(a), PgScalar::DateRange(b)) => Ok(cmp_range(a, b)),
            (PgScalar::Int4Multirange(a), PgScalar::Int4Multirange(b)) => Ok(cmp_slice_range(a, b, cmp_range)),
            (PgScalar::Int8Multirange(a), PgScalar::Int8Multirange(b)) => Ok(cmp_slice_range(a, b, cmp_range)),
            (PgScalar::NumMultirange(a), PgScalar::NumMultirange(b)) => {
                Ok(cmp_slice_range(a, b, |x, y| cmp_range_with(x, y, |u, v| u.0.cmp(&v.0))))
            }
            (PgScalar::TsMultirange(a), PgScalar::TsMultirange(b))
            | (PgScalar::TstzMultirange(a), PgScalar::TstzMultirange(b)) => Ok(cmp_slice_range(a, b, cmp_range)),
            (PgScalar::DateMultirange(a), PgScalar::DateMultirange(b)) => Ok(cmp_slice_range(a, b, cmp_range)),
            (PgScalar::Jsonpath(a), PgScalar::Jsonpath(b)) => Ok(a.cmp(b)),
            (PgScalar::RegClass(a), PgScalar::RegClass(b))
            | (PgScalar::RegType(a), PgScalar::RegType(b))
            | (PgScalar::RegProc(a), PgScalar::RegProc(b)) => Ok(a.cmp(b)),
            (PgScalar::Point(a), PgScalar::Point(b)) => Ok(cmp_point(*a, *b)),
            (PgScalar::Circle { center: ca, radius: ra }, PgScalar::Circle { center: cb, radius: rb }) => {
                Ok(area_circle(ra.0)
                    .partial_cmp(&area_circle(rb.0))
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| cmp_point(*ca, *cb)))
            }
            (PgScalar::Box2D(ha, la), PgScalar::Box2D(hb, lb)) => Ok(area_box(*ha, *la)
                .partial_cmp(&area_box(*hb, *lb))
                .unwrap_or(Ordering::Equal)
                .then_with(|| cmp_point(*ha, *hb))
                .then_with(|| cmp_point(*la, *lb))),
            _ => Ok(self.to_pg_text().cmp(&other.to_pg_text())),
        }
    }
}

/// Evaluate `CAST(val AS target_type)` when either input or target involves [`PgScalar`].
pub fn cast_pg_scalar(val: &Value, target: &DataType) -> Result<Option<Value>> {
    if !target.is_pg_scalar_type() && !matches!(val, Value::PgScalar(_)) {
        return Ok(None);
    }
    if matches!(val, Value::Null) {
        return Ok(Some(Value::Null));
    }

    if !target.is_pg_scalar_type() {
        let Value::PgScalar(sc) = val else {
            return Ok(None);
        };
        return match target {
            DataType::Text | DataType::Varchar(_) | DataType::Char(_) => Ok(Some(Value::String(sc.0.to_pg_text()))),
            DataType::Int4 => match sc.0.as_ref() {
                PgScalar::Oid(n) => i32::try_from(*n)
                    .map(|v| Some(Value::Int4(v)))
                    .map_err(|_| Error::sql_state("22003", "OID out of range for integer")),
                _ => Ok(None),
            },
            DataType::Int8 => match sc.0.as_ref() {
                PgScalar::Oid(n) => Ok(Some(Value::Int8(i64::from(*n)))),
                PgScalar::Money(c) => Ok(Some(Value::Int8(*c / 100))),
                _ => Ok(None),
            },
            DataType::Numeric => match sc.0.as_ref() {
                PgScalar::Oid(n) => Ok(Some(Value::Numeric(n.to_string()))),
                PgScalar::Money(c) => Ok(Some(Value::Numeric(format!("{:.2}", (*c as f64) / 100.0)))),
                PgScalar::PgLsn(lsn) => Ok(Some(Value::Numeric(lsn.to_string()))),
                _ => Ok(None),
            },
            DataType::Float8 => match sc.0.as_ref() {
                PgScalar::Money(c) => Ok(Some(Value::Float8((*c as f64) / 100.0))),
                _ => Ok(None),
            },
            DataType::Boolean => match sc.0.as_ref() {
                PgScalar::Oid(n) => Ok(Some(Value::Boolean(*n != 0))),
                _ => Ok(None),
            },
            _ => Ok(None),
        };
    }

    // Target is a PgScalar type:
    match val {
        Value::PgScalar(sc) if &sc.0.data_type() == target => Ok(Some(Value::PgScalar(sc.clone()))),
        Value::PgScalar(sc) => match (sc.0.as_ref(), target) {
            (PgScalar::Inet(ip), DataType::Cidr) => {
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Cidr(PgInet {
                    addr: ip.network_addr(),
                    prefix: ip.prefix,
                    is_cidr: true,
                })))))
            }
            (PgScalar::Cidr(ip), DataType::Inet) => {
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(PgInet {
                    addr: ip.addr,
                    prefix: ip.prefix,
                    is_cidr: false,
                })))))
            }
            (PgScalar::Macaddr(b), DataType::Macaddr8) => {
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Macaddr8([
                    b[0], b[1], b[2], 0xff, 0xfe, b[3], b[4], b[5],
                ])))))
            }
            (PgScalar::Int4Range(r), DataType::Int4Multirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Int4Multirange(
                    items,
                )))))
            }
            (PgScalar::Int8Range(r), DataType::Int8Multirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Int8Multirange(
                    items,
                )))))
            }
            (PgScalar::NumRange(r), DataType::NumMultirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::NumMultirange(
                    items,
                )))))
            }
            (PgScalar::DateRange(r), DataType::DateMultirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::DateMultirange(
                    items,
                )))))
            }
            (PgScalar::TsRange(r), DataType::TsMultirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::TsMultirange(
                    items,
                )))))
            }
            (PgScalar::TstzRange(r), DataType::TstzMultirange) => {
                let items = if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                };
                Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::TstzMultirange(
                    items,
                )))))
            }
            _ => PgScalar::parse_for_data_type(target, &sc.0.to_pg_text())
                .map(|parsed| Some(Value::PgScalar(SharedPgScalar::new(parsed)))),
        },
        Value::String(s) => {
            PgScalar::parse_for_data_type(target, s).map(|parsed| Some(Value::PgScalar(SharedPgScalar::new(parsed))))
        }
        Value::Int2(n) => cast_integer_to_pg_scalar(i64::from(*n), target),
        Value::Int4(n) => cast_integer_to_pg_scalar(i64::from(*n), target),
        Value::Int8(n) => cast_integer_to_pg_scalar(*n, target),
        Value::Float4(f) if *target == DataType::Money => Ok(Some(Value::PgScalar(SharedPgScalar::new(
            PgScalar::Money((f64::from(*f) * 100.0).round() as i64),
        )))),
        Value::Float8(f) if *target == DataType::Money => Ok(Some(Value::PgScalar(SharedPgScalar::new(
            PgScalar::Money((*f * 100.0).round() as i64),
        )))),
        Value::Numeric(s) => {
            PgScalar::parse_for_data_type(target, s).map(|parsed| Some(Value::PgScalar(SharedPgScalar::new(parsed))))
        }
        other => Err(Error::sql_state(
            "42846",
            format!("cannot cast type {} to {}", other.data_type(), target),
        )),
    }
}

fn cast_integer_to_pg_scalar(n: i64, target: &DataType) -> Result<Option<Value>> {
    match target {
        DataType::Oid => {
            let oid = u32::try_from(n).unwrap_or(n as u32);
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Oid(oid)))))
        }
        DataType::Money => n
            .checked_mul(100)
            .map(|c| Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Money(c)))))
            .ok_or_else(|| Error::sql_state("22003", "money value out of range")),
        DataType::PgLsn => u64::try_from(n)
            .map(|u| Some(Value::PgScalar(SharedPgScalar::new(PgScalar::PgLsn(u)))))
            .map_err(|_| Error::sql_state("22003", "pg_lsn out of range")),
        _ => Err(Error::sql_state("42846", format!("cannot cast integer to {}", target))),
    }
}

fn value_unquoted_text(v: &Value) -> String {
    match v {
        Value::String(s) | Value::Json(s) | Value::Numeric(s) => s.clone(),
        Value::PgScalar(sc) => sc.0.to_pg_text(),
        Value::Timestamp(ts) => ts.to_rfc3339(),
        Value::Date(d) => d.format("%Y-%m-%d").to_string(),
        Value::Time(t) => t.format("%H:%M:%S%.f").to_string(),
        Value::Uuid(u) => u.to_string(),
        Value::Boolean(b) => b.to_string(),
        Value::Int2(i) => i.to_string(),
        Value::Int4(i) => i.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Float4(f) => f.to_string(),
        Value::Float8(f) => f.to_string(),
        other => other.to_string(),
    }
}

/// Compare values when at least one is `Value::PgScalar`.
pub fn cmp_pg_scalar_values(lhs: &Value, rhs: &Value) -> Result<Ordering> {
    match (lhs, rhs) {
        (Value::PgScalar(a), Value::PgScalar(b)) => a.0.cmp_same(b.0.as_ref()),
        (Value::PgScalar(a), other) => match a.0.as_ref() {
            PgScalar::Oid(n) => cmp_oid_other(*n, other),
            _ => {
                let rhs_text = value_unquoted_text(other);
                let parsed = PgScalar::parse_for_data_type(&a.0.data_type(), &rhs_text)?;
                a.0.cmp_same(&parsed)
            }
        },
        (other, Value::PgScalar(b)) => cmp_pg_scalar_values(&Value::PgScalar(b.clone()), other).map(Ordering::reverse),
        _ => Err(Error::query_execution("expected PgScalar operand")),
    }
}

fn cmp_oid_other(oid: u32, other: &Value) -> Result<Ordering> {
    let oid64 = i64::from(oid);
    match other {
        Value::Int2(n) => Ok(oid64.cmp(&i64::from(*n))),
        Value::Int4(n) => Ok(oid64.cmp(&i64::from(*n))),
        Value::Int8(n) => Ok(oid64.cmp(n)),
        Value::String(s) => {
            let parsed = parse_oid(s.trim())?;
            Ok(oid.cmp(&parsed))
        }
        Value::Numeric(s) => {
            let d1 = Decimal::from(oid);
            let d2 = s
                .trim()
                .parse::<Decimal>()
                .map_err(|e| Error::sql_state("22P02", format!("invalid numeric: {e}")))?;
            Ok(d1.cmp(&d2))
        }
        _ => Err(Error::query_execution(format!("Cannot compare OID and {other:?}"))),
    }
}

/// Range/network/geometric `@>` (`contains`) and `<@` (`contained by`).
pub fn eval_contains(lhs: &Value, rhs: &Value) -> Result<Option<Value>> {
    if !matches!(lhs, Value::PgScalar(_)) && !matches!(rhs, Value::PgScalar(_)) {
        return Ok(None);
    }
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Some(Value::Null));
    }
    let Value::PgScalar(lsc) = lhs else {
        return Ok(None);
    };
    let contains = match lsc.0.as_ref() {
        PgScalar::Int4Range(r) => range_contains_i32(r, rhs)?,
        PgScalar::Int8Range(r) => range_contains_i64(r, rhs)?,
        PgScalar::NumRange(r) => range_contains_num(r, rhs)?,
        PgScalar::TsRange(r) => range_contains_ts(r, rhs, false)?,
        PgScalar::TstzRange(r) => range_contains_ts(r, rhs, true)?,
        PgScalar::DateRange(r) => range_contains_date(r, rhs)?,
        PgScalar::Int4Multirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_i32(r, v))?,
        PgScalar::Int8Multirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_i64(r, v))?,
        PgScalar::NumMultirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_num(r, v))?,
        PgScalar::TsMultirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_ts(r, v, false))?,
        PgScalar::TstzMultirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_ts(r, v, true))?,
        PgScalar::DateMultirange(rs) => multirange_contains(rs, rhs, |r, v| range_contains_date(r, v))?,
        PgScalar::Inet(a) | PgScalar::Cidr(a) => {
            let b = coerce_inet(rhs)?;
            a.supernet_or_eq(&b)
        }
        PgScalar::Box2D(hi, lo) => geo_box_contains(*hi, *lo, rhs)?,
        PgScalar::Circle { center, radius } => geo_circle_contains(*center, radius.0, rhs)?,
        PgScalar::Polygon(pts) => geo_poly_contains(pts, rhs)?,
        _ => {
            return Err(Error::sql_state(
                "42883",
                format!("operator does not exist: {} @> {}", lhs.data_type(), rhs.data_type()),
            ));
        }
    };
    Ok(Some(Value::Boolean(contains)))
}

/// Range/network/geometric `&&` (`overlaps`), `<<`, `<<=`, `>>`, `>>=`, `-|-`, `&<`, `&>`, `##`.
pub fn eval_custom_op(op: &str, lhs: &Value, rhs: &Value) -> Result<Option<Value>> {
    if !matches!(lhs, Value::PgScalar(_)) && !matches!(rhs, Value::PgScalar(_)) {
        return Ok(None);
    }
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Some(Value::Null));
    }
    match (op, lhs, rhs) {
        // Network subnet/supernet/bitwise ops
        ("<<" | "<<=" | ">>" | ">>=" | "&&" | "&" | "|", Value::PgScalar(lsc), _)
            if matches!(lsc.0.as_ref(), PgScalar::Inet(_) | PgScalar::Cidr(_)) =>
        {
            let a = coerce_inet(lhs)?;
            let b = coerce_inet(rhs)?;
            let res = match op {
                "<<" => Value::Boolean(a.strict_subnet_of(&b)),
                "<<=" => Value::Boolean(a.subnet_or_eq(&b)),
                ">>" => Value::Boolean(b.strict_subnet_of(&a)),
                ">>=" => Value::Boolean(b.subnet_or_eq(&a)),
                "&&" => Value::Boolean(a.overlaps(&b)),
                "&" => Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(a.bitwise_and(&b)?))),
                "|" => Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(a.bitwise_or(&b)?))),
                _ => unreachable!(),
            };
            Ok(Some(res))
        }
        // Range overlaps / ordering / adjacent
        ("&&" | "<<" | ">>" | "&<" | "&>" | "-|-", Value::PgScalar(lsc), _) if lsc.0.is_range_or_multirange() => {
            eval_range_rel_op(op, lsc.0.as_ref(), rhs).map(Some)
        }
        ("&&" | "<<" | ">>" | "&<" | "&>" | "-|-", _, Value::PgScalar(rsc)) if rsc.0.is_range_or_multirange() => {
            let lsc = PgScalar::parse_for_data_type(&rsc.0.data_type(), &value_unquoted_text(lhs))?;
            eval_range_rel_op(op, &lsc, rhs).map(Some)
        }
        // Geometric overlap, positioning, and distance/closest-point
        ("&&" | "<<" | ">>" | "&<" | "&>" | "<<|" | ">>|" | "<^" | ">^" | "##", Value::PgScalar(lsc), _)
            if lsc.0.is_geometric() =>
        {
            eval_geo_op(op, lsc.0.as_ref(), rhs).map(Some)
        }
        _ => Ok(None),
    }
}

/// Evaluate `<->` distance between geometric `PgScalar` operands.
pub fn eval_distance_op(lhs: &Value, rhs: &Value) -> Result<Option<Value>> {
    let (Value::PgScalar(a), Value::PgScalar(b)) = (lhs, rhs) else {
        return Ok(None);
    };
    let d = match (a.0.as_ref(), b.0.as_ref()) {
        (PgScalar::Point(pa), PgScalar::Point(pb)) => pa.dist(*pb),
        (PgScalar::Point(p), PgScalar::Circle { center, radius })
        | (PgScalar::Circle { center, radius }, PgScalar::Point(p)) => (p.dist(*center) - radius.0).max(0.0),
        (PgScalar::Circle { center: ca, radius: ra }, PgScalar::Circle { center: cb, radius: rb }) => {
            (ca.dist(*cb) - (ra.0 + rb.0)).max(0.0)
        }
        (PgScalar::Box2D(ha, la), PgScalar::Box2D(hb, lb)) => box_box_distance(*ha, *la, *hb, *lb),
        (PgScalar::Point(p), PgScalar::Box2D(hi, lo)) | (PgScalar::Box2D(hi, lo), PgScalar::Point(p)) => {
            point_box_distance(*p, *hi, *lo)
        }
        (PgScalar::Point(p), PgScalar::Lseg(a, b)) | (PgScalar::Lseg(a, b), PgScalar::Point(p)) => {
            point_lseg_distance(*p, *a, *b)
        }
        _ => return Ok(None),
    };
    Ok(Some(Value::Float8(d)))
}

/// Unary PG operators (`@-@` length/perimeter, `~` inet/cidr NOT).
pub fn eval_unary_op(op: &str, val: &Value) -> Result<Option<Value>> {
    let Value::PgScalar(sc) = val else {
        return Ok(None);
    };
    match (op, sc.0.as_ref()) {
        ("~", PgScalar::Inet(ip)) => Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(
            ip.bitwise_not(),
        ))))),
        ("~", PgScalar::Cidr(ip)) => Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(
            ip.bitwise_not(),
        ))))),
        ("@-@", PgScalar::Lseg(a, b)) => Ok(Some(Value::Float8(a.dist(*b)))),
        ("@-@", PgScalar::GeoPath { closed, points }) => Ok(Some(Value::Float8(path_length(*closed, points)))),
        ("@-@", PgScalar::Circle { radius, .. }) => Ok(Some(Value::Float8(2.0 * std::f64::consts::PI * radius.0))),
        ("@-@", PgScalar::Box2D(hi, lo)) => {
            let w = (hi.x.0 - lo.x.0).abs();
            let h = (hi.y.0 - lo.y.0).abs();
            Ok(Some(Value::Float8(2.0 * (w + h))))
        }
        ("@-@", PgScalar::Polygon(pts)) => Ok(Some(Value::Float8(path_length(true, pts)))),
        _ => Ok(None),
    }
}

/// Binary arithmetic (`+`, `*`, `-`, `/`) involving [`PgScalar`].
pub fn eval_arith(op: char, lhs: &Value, rhs: &Value) -> Result<Option<Value>> {
    if !matches!(lhs, Value::PgScalar(_)) && !matches!(rhs, Value::PgScalar(_)) {
        return Ok(None);
    }
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(Some(Value::Null));
    }
    match (op, lhs, rhs) {
        // Range set algebra: `+` union, `*` intersection, `-` difference
        ('+' | '*' | '-', Value::PgScalar(la), Value::PgScalar(rb))
            if la.0.is_range_or_multirange() && rb.0.is_range_or_multirange() =>
        {
            eval_range_set_op(op, la.0.as_ref(), rb.0.as_ref()).map(Some)
        }
        // `inet` + int / int + `inet` / `inet` - int / `inet` - `inet`
        ('+', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::Inet(_) | PgScalar::Cidr(_)) => {
            let (PgScalar::Inet(ip) | PgScalar::Cidr(ip)) = la.0.as_ref() else {
                return Ok(None);
            };
            if let Some(delta) = as_i128_opt(other) {
                return Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(
                    ip.add_offset(delta)?,
                )))));
            }
            Ok(None)
        }
        ('+', other, Value::PgScalar(rb)) if matches!(rb.0.as_ref(), PgScalar::Inet(_) | PgScalar::Cidr(_)) => {
            let (PgScalar::Inet(ip) | PgScalar::Cidr(ip)) = rb.0.as_ref() else {
                return Ok(None);
            };
            if let Some(delta) = as_i128_opt(other) {
                return Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(
                    ip.add_offset(delta)?,
                )))));
            }
            Ok(None)
        }
        ('-', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::Inet(_) | PgScalar::Cidr(_)) => {
            let (PgScalar::Inet(ip) | PgScalar::Cidr(ip)) = la.0.as_ref() else {
                return Ok(None);
            };
            if let Some(delta) = as_i128_opt(other) {
                return Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(
                    ip.add_offset(-delta)?,
                )))));
            }
            if let Value::PgScalar(rb) = other {
                if let PgScalar::Inet(ip2) | PgScalar::Cidr(ip2) = rb.0.as_ref() {
                    return Ok(Some(Value::Int8(ip.sub_inet(ip2)?)));
                }
            }
            Ok(None)
        }
        // `pg_lsn` + / -
        ('+', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::PgLsn(_)) => {
            let PgScalar::PgLsn(lsn) = la.0.as_ref() else {
                return Ok(None);
            };
            let lsn = *lsn;
            let delta = as_i128_opt(other).ok_or_else(|| Error::query_execution("pg_lsn + requires numeric offset"))?;
            let next = i128::from(lsn)
                .checked_add(delta)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Error::sql_state("22003", "pg_lsn out of range"))?;
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::PgLsn(next)))))
        }
        ('-', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::PgLsn(_), PgScalar::PgLsn(_))) =>
        {
            let (PgScalar::PgLsn(a), PgScalar::PgLsn(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            let diff = i128::from(*a) - i128::from(*b);
            Ok(Some(Value::Numeric(diff.to_string())))
        }
        ('-', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::PgLsn(_)) => {
            let PgScalar::PgLsn(lsn) = la.0.as_ref() else {
                return Ok(None);
            };
            let lsn = *lsn;
            let delta = as_i128_opt(other).ok_or_else(|| Error::query_execution("pg_lsn - requires numeric offset"))?;
            let next = i128::from(lsn)
                .checked_sub(delta)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| Error::sql_state("22003", "pg_lsn out of range"))?;
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::PgLsn(next)))))
        }
        // `money` arithmetic
        ('+', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::Money(_), PgScalar::Money(_))) =>
        {
            let (PgScalar::Money(a), PgScalar::Money(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            a.checked_add(*b)
                .map(|c| Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Money(c)))))
                .ok_or_else(|| Error::sql_state("22003", "money out of range"))
        }
        ('-', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::Money(_), PgScalar::Money(_))) =>
        {
            let (PgScalar::Money(a), PgScalar::Money(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            a.checked_sub(*b)
                .map(|c| Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Money(c)))))
                .ok_or_else(|| Error::sql_state("22003", "money out of range"))
        }
        ('*', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::Money(_)) => {
            let PgScalar::Money(c) = la.0.as_ref() else {
                return Ok(None);
            };
            let factor = as_f64_opt(other).ok_or_else(|| Error::query_execution("money * requires numeric factor"))?;
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Money(
                ((*c as f64) * factor).round() as i64,
            )))))
        }
        ('/', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::Money(_), PgScalar::Money(_))) =>
        {
            let (PgScalar::Money(a), PgScalar::Money(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            if *b == 0 {
                return Err(Error::sql_state("22012", "division by zero"));
            }
            Ok(Some(Value::Float8((*a as f64) / (*b as f64))))
        }
        ('/', Value::PgScalar(la), other) if matches!(la.0.as_ref(), PgScalar::Money(_)) => {
            let PgScalar::Money(c) = la.0.as_ref() else {
                return Ok(None);
            };
            let div = as_f64_opt(other).ok_or_else(|| Error::query_execution("money / requires numeric divisor"))?;
            if div == 0.0 {
                return Err(Error::sql_state("22012", "division by zero"));
            }
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Money(
                ((*c as f64) / div).round() as i64,
            )))))
        }
        // `point` translation & scaling
        ('+', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::Point(_), PgScalar::Point(_))) =>
        {
            let (PgScalar::Point(a), PgScalar::Point(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(
                PgPoint::new(a.x.0 + b.x.0, a.y.0 + b.y.0),
            )))))
        }
        ('-', Value::PgScalar(la), Value::PgScalar(rb))
            if matches!((la.0.as_ref(), rb.0.as_ref()), (PgScalar::Point(_), PgScalar::Point(_))) =>
        {
            let (PgScalar::Point(a), PgScalar::Point(b)) = (la.0.as_ref(), rb.0.as_ref()) else {
                return Ok(None);
            };
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(
                PgPoint::new(a.x.0 - b.x.0, a.y.0 - b.y.0),
            )))))
        }
        _ => Ok(None),
    }
}

/// Evaluate Wave 3 PG range, network, and geometric scalar functions (`lower`, `host`, `area`, ...).
/// Returns `Ok(Some(val))` when `fun` is handled by `pg_scalar`, `Ok(None)` otherwise.
pub fn eval_scalar_function(fun: &str, args: &[Value]) -> Result<Option<Value>> {
    match fun {
        // Range constructors
        "int4range" => {
            construct_range_fn(args, |v| coerce_i32_bound(v), |v| v.checked_add(1), PgScalar::Int4Range).map(Some)
        }
        "int8range" => {
            construct_range_fn(args, |v| coerce_i64_bound(v), |v| v.checked_add(1), PgScalar::Int8Range).map(Some)
        }
        "numrange" => construct_continuous_range_fn(args, coerce_num_bound, PgScalar::NumRange).map(Some),
        "tsrange" => construct_continuous_range_fn(args, |v| coerce_ts_bound(v, false), PgScalar::TsRange).map(Some),
        "tstzrange" => construct_continuous_range_fn(args, |v| coerce_ts_bound(v, true), PgScalar::TstzRange).map(Some),
        "daterange" => construct_range_fn(args, coerce_date_bound, |d| d.checked_add(1), PgScalar::DateRange).map(Some),
        "int4multirange" => construct_multirange_fn(args, DataType::Int4Multirange).map(Some),
        "int8multirange" => construct_multirange_fn(args, DataType::Int8Multirange).map(Some),
        "nummultirange" => construct_multirange_fn(args, DataType::NumMultirange).map(Some),
        "tsmultirange" => construct_multirange_fn(args, DataType::TsMultirange).map(Some),
        "tstzmultirange" => construct_multirange_fn(args, DataType::TstzMultirange).map(Some),
        "datemultirange" => construct_multirange_fn(args, DataType::DateMultirange).map(Some),
        "multirange" => {
            let Some(arg) = args.first() else {
                return Err(Error::query_execution("multirange requires 1 argument"));
            };
            if matches!(arg, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let Value::PgScalar(sc) = arg else {
                return Err(Error::query_execution("multirange requires a range argument"));
            };
            let mr = match sc.0.as_ref() {
                PgScalar::Int4Range(r) => PgScalar::Int4Multirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                PgScalar::Int8Range(r) => PgScalar::Int8Multirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                PgScalar::NumRange(r) => PgScalar::NumMultirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                PgScalar::TsRange(r) => PgScalar::TsMultirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                PgScalar::TstzRange(r) => PgScalar::TstzMultirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                PgScalar::DateRange(r) => PgScalar::DateMultirange(if matches!(r, PgRange::Empty) {
                    vec![]
                } else {
                    vec![r.clone()]
                }),
                _ => return Err(Error::query_execution("multirange requires a range argument")),
            };
            Ok(Some(Value::PgScalar(SharedPgScalar::new(mr))))
        }
        // Range inspection functions
        "isempty" => {
            let Some(arg) = args.first() else {
                return Err(Error::query_execution("isempty requires 1 argument"));
            };
            if matches!(arg, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let Value::PgScalar(sc) = arg else {
                return Err(Error::query_execution("isempty requires a range or multirange"));
            };
            Ok(Some(Value::Boolean(sc.0.is_empty_range())))
        }
        "lower_inc" | "upper_inc" | "lower_inf" | "upper_inf" => {
            let Some(arg) = args.first() else {
                return Err(Error::query_execution(format!("{fun} requires 1 argument")));
            };
            if matches!(arg, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let Value::PgScalar(sc) = arg else {
                return Err(Error::query_execution(format!("{fun} requires a range")));
            };
            Ok(Some(Value::Boolean(sc.0.range_bound_flag(fun)?)))
        }
        "lower" => match args.first() {
            Some(Value::PgScalar(sc)) if sc.0.is_range_or_multirange() => sc.0.range_lower_value().map(Some),
            _ => Ok(None),
        },
        "upper" => match args.first() {
            Some(Value::PgScalar(sc)) if sc.0.is_range_or_multirange() => sc.0.range_upper_value().map(Some),
            _ => Ok(None),
        },
        "range_merge" => {
            if args.len() != 2 {
                return Err(Error::query_execution("range_merge requires 2 arguments"));
            }
            if args.iter().any(|v| matches!(v, Value::Null)) {
                return Ok(Some(Value::Null));
            }
            let (Some(Value::PgScalar(la)), Some(Value::PgScalar(rb))) = (args.first(), args.get(1)) else {
                return Err(Error::query_execution("range_merge requires range arguments"));
            };
            eval_range_merge(la.0.as_ref(), rb.0.as_ref()).map(Some)
        }
        // Network functions
        "host" | "abbrev" | "network" | "broadcast" | "netmask" | "hostmask" | "masklen" | "family" => {
            let Some(arg) = args.first() else {
                return Err(Error::query_execution(format!("{fun} requires 1 argument")));
            };
            if matches!(arg, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let ip = coerce_inet(arg)?;
            let res = match fun {
                "host" => Value::String(ip.addr.to_string()),
                "abbrev" => Value::String(ip.abbrev()),
                "network" => Value::PgScalar(SharedPgScalar::new(PgScalar::Cidr(PgInet {
                    addr: ip.network_addr(),
                    prefix: ip.prefix,
                    is_cidr: true,
                }))),
                "broadcast" => Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(ip.broadcast()))),
                "netmask" => Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(ip.netmask()))),
                "hostmask" => Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(ip.hostmask()))),
                "masklen" => Value::Int4(i32::from(ip.prefix)),
                "family" => Value::Int4(if matches!(ip.addr, IpAddr::V4(_)) { 4 } else { 6 }),
                _ => unreachable!(),
            };
            Ok(Some(res))
        }
        "set_masklen" => {
            if args.len() != 2 {
                return Err(Error::query_execution("set_masklen requires 2 arguments"));
            }
            if args.iter().any(|v| matches!(v, Value::Null)) {
                return Ok(Some(Value::Null));
            }
            let (Some(ip_arg), Some(len_arg)) = (args.first(), args.get(1)) else {
                return Ok(Some(Value::Null));
            };
            let ip = coerce_inet(ip_arg)?;
            let new_len = as_i128_opt(len_arg).ok_or_else(|| Error::sql_state("22P02", "invalid masklen integer"))?;
            let max_bits = if matches!(ip.addr, IpAddr::V4(_)) { 32 } else { 128 };
            if !(0..=max_bits).contains(&new_len) {
                return Err(Error::sql_state("22023", format!("invalid mask length: {new_len}")));
            }
            let updated = if ip.is_cidr {
                let mut next = PgInet {
                    addr: ip.addr,
                    prefix: new_len as u8,
                    is_cidr: true,
                };
                next.addr = next.network_addr();
                PgScalar::Cidr(next)
            } else {
                PgScalar::Inet(PgInet {
                    addr: ip.addr,
                    prefix: new_len as u8,
                    is_cidr: false,
                })
            };
            Ok(Some(Value::PgScalar(SharedPgScalar::new(updated))))
        }
        "trunc" => {
            let Some(arg) = args.first() else {
                return Ok(None);
            };
            let Value::PgScalar(sc) = arg else {
                return Ok(None);
            };
            match sc.0.as_ref() {
                PgScalar::Macaddr(b) => Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Macaddr([
                    b[0], b[1], b[2], 0, 0, 0,
                ]))))),
                PgScalar::Macaddr8(b) => Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Macaddr8([
                    b[0], b[1], b[2], 0, 0, 0, 0, 0,
                ]))))),
                PgScalar::Inet(ip) | PgScalar::Cidr(ip) => {
                    Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Inet(PgInet {
                        addr: ip.network_addr(),
                        prefix: ip.prefix,
                        is_cidr: false,
                    })))))
                }
                _ => Ok(None),
            }
        }
        // Geometric scalar functions
        "point" => {
            if args.len() != 2 {
                return Err(Error::query_execution("point requires 2 arguments (x, y)"));
            }
            if args.iter().any(|v| matches!(v, Value::Null)) {
                return Ok(Some(Value::Null));
            }
            let x = args
                .first()
                .and_then(as_f64_opt)
                .ok_or_else(|| Error::query_execution("point(x, y) requires numeric coordinates"))?;
            let y = args
                .get(1)
                .and_then(as_f64_opt)
                .ok_or_else(|| Error::query_execution("point(x, y) requires numeric coordinates"))?;
            Ok(Some(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(
                PgPoint::new(x, y),
            )))))
        }
        "area" | "center" | "npoints" | "radius" | "diameter" | "width" | "height" | "isclosed" | "isopen" => {
            let Some(arg) = args.first() else {
                return Err(Error::query_execution(format!("{fun} requires 1 argument")));
            };
            if matches!(arg, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let Value::PgScalar(sc) = arg else {
                return Ok(None);
            };
            eval_geo_fn(fun, sc.0.as_ref()).map(Some)
        }
        _ => Ok(None),
    }
}

// ============================================================================
// Parsing, canonicalization & algebra helpers
// ============================================================================

impl DataType {
    /// True for any Wave 3 `PgScalar` variant appended after `TsQuery`.
    pub fn is_pg_scalar_type(&self) -> bool {
        matches!(
            self,
            DataType::Jsonpath
                | DataType::Int4Range
                | DataType::Int8Range
                | DataType::NumRange
                | DataType::TsRange
                | DataType::TstzRange
                | DataType::DateRange
                | DataType::Int4Multirange
                | DataType::Int8Multirange
                | DataType::NumMultirange
                | DataType::TsMultirange
                | DataType::TstzMultirange
                | DataType::DateMultirange
                | DataType::Inet
                | DataType::Cidr
                | DataType::Macaddr
                | DataType::Macaddr8
                | DataType::Point
                | DataType::Line
                | DataType::Lseg
                | DataType::Box2D
                | DataType::GeoPath
                | DataType::Polygon
                | DataType::Circle
                | DataType::Oid
                | DataType::RegClass
                | DataType::RegType
                | DataType::RegProc
                | DataType::Money
                | DataType::PgLsn
        )
    }
}

impl PgScalar {
    fn is_range_or_multirange(&self) -> bool {
        matches!(
            self,
            PgScalar::Int4Range(_)
                | PgScalar::Int8Range(_)
                | PgScalar::NumRange(_)
                | PgScalar::TsRange(_)
                | PgScalar::TstzRange(_)
                | PgScalar::DateRange(_)
                | PgScalar::Int4Multirange(_)
                | PgScalar::Int8Multirange(_)
                | PgScalar::NumMultirange(_)
                | PgScalar::TsMultirange(_)
                | PgScalar::TstzMultirange(_)
                | PgScalar::DateMultirange(_)
        )
    }

    fn is_geometric(&self) -> bool {
        matches!(
            self,
            PgScalar::Point(_)
                | PgScalar::Line(_)
                | PgScalar::Lseg(_, _)
                | PgScalar::Box2D(_, _)
                | PgScalar::GeoPath { .. }
                | PgScalar::Polygon(_)
                | PgScalar::Circle { .. }
        )
    }

    fn is_empty_range(&self) -> bool {
        match self {
            PgScalar::Int4Range(r) => matches!(r, PgRange::Empty),
            PgScalar::Int8Range(r) => matches!(r, PgRange::Empty),
            PgScalar::NumRange(r) => matches!(r, PgRange::Empty),
            PgScalar::TsRange(r) => matches!(r, PgRange::Empty),
            PgScalar::TstzRange(r) => matches!(r, PgRange::Empty),
            PgScalar::DateRange(r) => matches!(r, PgRange::Empty),
            PgScalar::Int4Multirange(v) => v.is_empty(),
            PgScalar::Int8Multirange(v) => v.is_empty(),
            PgScalar::NumMultirange(v) => v.is_empty(),
            PgScalar::TsMultirange(v) => v.is_empty(),
            PgScalar::TstzMultirange(v) => v.is_empty(),
            PgScalar::DateMultirange(v) => v.is_empty(),
            _ => false,
        }
    }

    fn range_bound_flag(&self, fun: &str) -> Result<bool> {
        fn flag_of<T>(r: &PgRange<T>, fun: &str) -> bool {
            let PgRange::Span { lower, upper } = r else {
                return false;
            };
            match fun {
                "lower_inc" => matches!(lower, RangeBound::Inclusive(_)),
                "upper_inc" => matches!(upper, RangeBound::Inclusive(_)),
                "lower_inf" => matches!(lower, RangeBound::Unbounded),
                "upper_inf" => matches!(upper, RangeBound::Unbounded),
                _ => false,
            }
        }
        match self {
            PgScalar::Int4Range(r) => Ok(flag_of(r, fun)),
            PgScalar::Int8Range(r) => Ok(flag_of(r, fun)),
            PgScalar::NumRange(r) => Ok(flag_of(r, fun)),
            PgScalar::TsRange(r) => Ok(flag_of(r, fun)),
            PgScalar::TstzRange(r) => Ok(flag_of(r, fun)),
            PgScalar::DateRange(r) => Ok(flag_of(r, fun)),
            _ => Err(Error::query_execution(format!("{fun} requires a range argument"))),
        }
    }

    fn range_lower_value(&self) -> Result<Value> {
        fn bound_val<T>(b: &RangeBound<T>) -> Option<&T> {
            match b {
                RangeBound::Inclusive(v) | RangeBound::Exclusive(v) => Some(v),
                RangeBound::Unbounded => None,
            }
        }
        match self {
            PgScalar::Int4Range(PgRange::Span { lower, .. }) => {
                Ok(bound_val(lower).map_or(Value::Null, |v| Value::Int4(*v)))
            }
            PgScalar::Int8Range(PgRange::Span { lower, .. }) => {
                Ok(bound_val(lower).map_or(Value::Null, |v| Value::Int8(*v)))
            }
            PgScalar::NumRange(PgRange::Span { lower, .. }) => {
                Ok(bound_val(lower).map_or(Value::Null, |v| Value::Numeric(v.0.normalize().to_string())))
            }
            PgScalar::TsRange(PgRange::Span { lower, .. }) | PgScalar::TstzRange(PgRange::Span { lower, .. }) => {
                Ok(bound_val(lower).map_or(Value::Null, |v| Value::Timestamp(micros_to_dt(*v))))
            }
            PgScalar::DateRange(PgRange::Span { lower, .. }) => {
                Ok(bound_val(lower).map_or(Value::Null, |v| Value::Date(days_to_date(*v))))
            }
            PgScalar::Int4Multirange(rs) => Ok(rs
                .first()
                .and_then(|r| match r {
                    PgRange::Span { lower, .. } => bound_val(lower).map(|v| Value::Int4(*v)),
                    PgRange::Empty => None,
                })
                .unwrap_or(Value::Null)),
            _ if self.is_range_or_multirange() => Ok(Value::Null),
            _ => Err(Error::query_execution("lower() requires a range")),
        }
    }

    fn range_upper_value(&self) -> Result<Value> {
        fn bound_val<T>(b: &RangeBound<T>) -> Option<&T> {
            match b {
                RangeBound::Inclusive(v) | RangeBound::Exclusive(v) => Some(v),
                RangeBound::Unbounded => None,
            }
        }
        match self {
            PgScalar::Int4Range(PgRange::Span { upper, .. }) => {
                Ok(bound_val(upper).map_or(Value::Null, |v| Value::Int4(*v)))
            }
            PgScalar::Int8Range(PgRange::Span { upper, .. }) => {
                Ok(bound_val(upper).map_or(Value::Null, |v| Value::Int8(*v)))
            }
            PgScalar::NumRange(PgRange::Span { upper, .. }) => {
                Ok(bound_val(upper).map_or(Value::Null, |v| Value::Numeric(v.0.normalize().to_string())))
            }
            PgScalar::TsRange(PgRange::Span { upper, .. }) | PgScalar::TstzRange(PgRange::Span { upper, .. }) => {
                Ok(bound_val(upper).map_or(Value::Null, |v| Value::Timestamp(micros_to_dt(*v))))
            }
            PgScalar::DateRange(PgRange::Span { upper, .. }) => {
                Ok(bound_val(upper).map_or(Value::Null, |v| Value::Date(days_to_date(*v))))
            }
            PgScalar::Int4Multirange(rs) => Ok(rs
                .last()
                .and_then(|r| match r {
                    PgRange::Span { upper, .. } => bound_val(upper).map(|v| Value::Int4(*v)),
                    PgRange::Empty => None,
                })
                .unwrap_or(Value::Null)),
            _ if self.is_range_or_multirange() => Ok(Value::Null),
            _ => Err(Error::query_execution("upper() requires a range")),
        }
    }
}

fn fmt_f64(v: f64) -> String {
    let mut buf = ryu::Buffer::new();
    let raw = buf.format(v);
    raw.strip_suffix(".0").unwrap_or(raw).to_string()
}

fn parse_i32_str(s: &str) -> Result<i32> {
    s.trim()
        .parse::<i32>()
        .map_err(|e| Error::sql_state("22P02", format!("invalid integer \"{s}\": {e}")))
}

fn parse_i64_str(s: &str) -> Result<i64> {
    s.trim()
        .parse::<i64>()
        .map_err(|e| Error::sql_state("22P02", format!("invalid bigint \"{s}\": {e}")))
}

fn parse_oid(s: &str) -> Result<u32> {
    if let Ok(u) = s.trim().parse::<u32>() {
        return Ok(u);
    }
    if let Ok(i) = s.trim().parse::<i64>() {
        return Ok(i as u32);
    }
    Err(Error::sql_state(
        "22P02",
        format!("invalid input syntax for type oid: \"{s}\""),
    ))
}

fn parse_ts_micros(s: &str) -> Result<i64> {
    let t = s.trim().trim_matches('"');
    if let Ok(dt) = DateTime::parse_from_rfc3339(t) {
        return Ok(dt.with_timezone(&Utc).timestamp_micros());
    }
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d",
    ] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(t, fmt) {
            return Ok(ndt.and_utc().timestamp_micros());
        }
    }
    if let Ok(nd) = NaiveDate::parse_from_str(t, "%Y-%m-%d") {
        if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
            return Ok(ndt.and_utc().timestamp_micros());
        }
    }
    Err(Error::sql_state(
        "22007",
        format!("invalid input syntax for type timestamp: \"{s}\""),
    ))
}

fn parse_tstz_micros(s: &str) -> Result<i64> {
    parse_ts_micros(s)
}

fn epoch_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or(NaiveDate::MIN)
}

fn parse_date_days(s: &str) -> Result<i32> {
    let t = s.trim().trim_matches('"');
    let d = NaiveDate::parse_from_str(t, "%Y-%m-%d")
        .map_err(|_| Error::sql_state("22007", format!("invalid input syntax for type date: \"{s}\"")))?;
    let diff = d.signed_duration_since(epoch_date()).num_days();
    i32::try_from(diff).map_err(|_| Error::sql_state("22003", "date out of range"))
}

fn days_to_date(days: i32) -> NaiveDate {
    epoch_date() + TimeDelta::days(i64::from(days))
}

fn micros_to_dt(micros: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_micros(micros).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

fn fmt_ts(micros: i64) -> String {
    micros_to_dt(micros).format("%Y-%m-%d %H:%M:%S").to_string()
}

fn fmt_tstz(micros: i64) -> String {
    micros_to_dt(micros).format("%Y-%m-%d %H:%M:%S+00").to_string()
}

fn fmt_date(days: i32) -> String {
    days_to_date(days).format("%Y-%m-%d").to_string()
}

fn fmt_range<T>(r: &PgRange<T>, fmt_elem: impl Fn(&T) -> String) -> String {
    match r {
        PgRange::Empty => "empty".to_string(),
        PgRange::Span { lower, upper } => {
            let (lbr, ltxt) = match lower {
                RangeBound::Unbounded => ('(', String::new()),
                RangeBound::Inclusive(v) => ('[', fmt_elem(v)),
                RangeBound::Exclusive(v) => ('(', fmt_elem(v)),
            };
            let (utxt, rbr) = match upper {
                RangeBound::Unbounded => (String::new(), ')'),
                RangeBound::Inclusive(v) => (fmt_elem(v), ']'),
                RangeBound::Exclusive(v) => (fmt_elem(v), ')'),
            };
            format!("{lbr}{ltxt},{utxt}{rbr}")
        }
    }
}

fn fmt_multirange<T>(rs: &[PgRange<T>], fmt_elem: impl Fn(&T) -> String) -> String {
    let parts: Vec<String> = rs.iter().map(|r| fmt_range(r, &fmt_elem)).collect();
    format!("{{{}}}", parts.join(","))
}

fn split_range_literal(raw: &str) -> Result<Option<(bool, &str, &str, bool)>> {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("empty") {
        return Ok(None);
    }
    let lbr = t
        .chars()
        .next()
        .filter(|c| *c == '[' || *c == '(')
        .ok_or_else(|| Error::sql_state("22P02", format!("malformed range literal: \"{raw}\"")))?;
    let rbr = t
        .chars()
        .last()
        .filter(|c| *c == ']' || *c == ')')
        .ok_or_else(|| Error::sql_state("22P02", format!("malformed range literal: \"{raw}\"")))?;
    let inner = t.get(1..t.len().saturating_sub(1)).unwrap_or("");
    let comma = find_range_comma(inner)
        .ok_or_else(|| Error::sql_state("22P02", format!("malformed range literal: \"{raw}\"")))?;
    let lo_str = inner.get(..comma).unwrap_or("").trim();
    let hi_str = inner.get(comma + 1..).unwrap_or("").trim();
    Ok(Some((lbr == '[', lo_str, hi_str, rbr == ']')))
}

fn find_range_comma(s: &str) -> Option<usize> {
    let mut in_quotes = false;
    let mut prev_bs = false;
    for (idx, ch) in s.char_indices() {
        if in_quotes {
            if prev_bs {
                prev_bs = false;
            } else if ch == '\\' {
                prev_bs = true;
            } else if ch == '"' {
                in_quotes = false;
            }
        } else if ch == '"' {
            in_quotes = true;
        } else if ch == ',' {
            return Some(idx);
        }
    }
    None
}

fn parse_range_bounds_raw<'a, T>(
    lo_inc: bool,
    lo_str: &'a str,
    hi_str: &'a str,
    hi_inc: bool,
    parse_elem: impl Fn(&str) -> Result<T>,
) -> Result<(RangeBound<T>, RangeBound<T>)> {
    let unquote = |s: &'a str| -> &'a str {
        if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
            s.get(1..s.len() - 1).unwrap_or(s)
        } else {
            s
        }
    };
    let lower = if lo_str.is_empty() {
        RangeBound::Unbounded
    } else {
        let v = parse_elem(unquote(lo_str))?;
        if lo_inc {
            RangeBound::Inclusive(v)
        } else {
            RangeBound::Exclusive(v)
        }
    };
    let upper = if hi_str.is_empty() {
        RangeBound::Unbounded
    } else {
        let v = parse_elem(unquote(hi_str))?;
        if hi_inc {
            RangeBound::Inclusive(v)
        } else {
            RangeBound::Exclusive(v)
        }
    };
    Ok((lower, upper))
}

fn canonicalize_discrete<T: Ord + Clone>(
    lower: RangeBound<T>,
    upper: RangeBound<T>,
    inc_step: impl Fn(T) -> Option<T>,
) -> Result<PgRange<T>> {
    validate_range_order(&lower, &upper, |a, b| a.cmp(b))?;
    let lo = match lower {
        RangeBound::Exclusive(v) => {
            RangeBound::Inclusive(inc_step(v).ok_or_else(|| Error::sql_state("22003", "range lower bound overflow"))?)
        }
        other => other,
    };
    let hi = match upper {
        RangeBound::Inclusive(v) => {
            RangeBound::Exclusive(inc_step(v).ok_or_else(|| Error::sql_state("22003", "range upper bound overflow"))?)
        }
        other => other,
    };
    if let (RangeBound::Inclusive(a), RangeBound::Exclusive(b)) = (&lo, &hi) {
        if a >= b {
            return Ok(PgRange::Empty);
        }
    }
    Ok(PgRange::Span { lower: lo, upper: hi })
}

fn canonicalize_continuous<T: Clone>(
    lower: RangeBound<T>,
    upper: RangeBound<T>,
    cmp_fn: impl Fn(&T, &T) -> Ordering,
) -> Result<PgRange<T>> {
    validate_range_order(&lower, &upper, &cmp_fn)?;
    match (&lower, &upper) {
        (RangeBound::Inclusive(a), RangeBound::Exclusive(b))
        | (RangeBound::Exclusive(a), RangeBound::Inclusive(b))
        | (RangeBound::Exclusive(a), RangeBound::Exclusive(b))
            if cmp_fn(a, b) == Ordering::Equal =>
        {
            Ok(PgRange::Empty)
        }
        _ => Ok(PgRange::Span { lower, upper }),
    }
}

fn validate_range_order<T>(
    lower: &RangeBound<T>,
    upper: &RangeBound<T>,
    cmp_fn: impl Fn(&T, &T) -> Ordering,
) -> Result<()> {
    let lo_v = match lower {
        RangeBound::Inclusive(v) | RangeBound::Exclusive(v) => Some(v),
        RangeBound::Unbounded => None,
    };
    let hi_v = match upper {
        RangeBound::Inclusive(v) | RangeBound::Exclusive(v) => Some(v),
        RangeBound::Unbounded => None,
    };
    if let (Some(a), Some(b)) = (lo_v, hi_v) {
        if cmp_fn(a, b) == Ordering::Greater {
            return Err(Error::sql_state(
                "22000",
                "range lower bound must be less than or equal to range upper bound",
            ));
        }
    }
    Ok(())
}

fn parse_discrete_range<T: Ord + Clone>(
    raw: &str,
    parse_elem: impl Fn(&str) -> Result<T>,
    inc_step: impl Fn(T) -> Option<T>,
) -> Result<PgRange<T>> {
    let Some((lo_inc, lo_str, hi_str, hi_inc)) = split_range_literal(raw)? else {
        return Ok(PgRange::Empty);
    };
    let (lo, hi) = parse_range_bounds_raw(lo_inc, lo_str, hi_str, hi_inc, parse_elem)?;
    canonicalize_discrete(lo, hi, inc_step)
}

fn parse_continuous_range<T: Clone + Ord>(raw: &str, parse_elem: impl Fn(&str) -> Result<T>) -> Result<PgRange<T>> {
    let Some((lo_inc, lo_str, hi_str, hi_inc)) = split_range_literal(raw)? else {
        return Ok(PgRange::Empty);
    };
    let (lo, hi) = parse_range_bounds_raw(lo_inc, lo_str, hi_str, hi_inc, parse_elem)?;
    canonicalize_continuous(lo, hi, |a, b| a.cmp(b))
}

impl Ord for PgNum {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp(&other.0)
    }
}

impl PartialOrd for PgNum {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn parse_multirange<T: Clone + Ord>(
    raw: &str,
    parse_one: impl Fn(&str) -> Result<PgRange<T>>,
) -> Result<Vec<PgRange<T>>> {
    let t = raw.trim();
    let Some(inner) = t.strip_prefix('{').and_then(|s| s.strip_suffix('}')) else {
        return Err(Error::sql_state(
            "22P02",
            format!("malformed multirange literal: \"{raw}\""),
        ));
    };
    let inner = inner.trim();
    if inner.is_empty() {
        return Ok(Vec::new());
    }
    let mut ranges = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut in_quotes = false;
    for (idx, ch) in inner.char_indices() {
        match ch {
            '"' => in_quotes = !in_quotes,
            '[' | '(' if !in_quotes => depth += 1,
            ']' | ')' if !in_quotes => depth = depth.saturating_sub(1),
            ',' if !in_quotes && depth == 0 => {
                let item = inner.get(start..idx).unwrap_or("").trim();
                let r = parse_one(item)?;
                if !matches!(r, PgRange::Empty) {
                    ranges.push(r);
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    let tail = inner.get(start..).unwrap_or("").trim();
    if !tail.is_empty() {
        let r = parse_one(tail)?;
        if !matches!(r, PgRange::Empty) {
            ranges.push(r);
        }
    }
    Ok(normalize_multirange(ranges))
}

fn normalize_multirange<T: Clone + Ord>(mut ranges: Vec<PgRange<T>>) -> Vec<PgRange<T>> {
    ranges.retain(|r| !matches!(r, PgRange::Empty));
    ranges.sort_by(cmp_range);
    let mut merged: Vec<PgRange<T>> = Vec::with_capacity(ranges.len());
    for r in ranges {
        if let Some(prev) = merged.last_mut() {
            if ranges_overlap(prev, &r) || ranges_adjacent(prev, &r) {
                if let Some(comb) = range_union_span(prev, &r) {
                    *prev = comb;
                    continue;
                }
            }
        }
        merged.push(r);
    }
    merged
}

fn construct_range_fn<T: Clone + Ord>(
    args: &[Value],
    coerce_bound: impl Fn(&Value) -> Result<T>,
    inc_step: impl Fn(T) -> Option<T>,
    wrap: impl FnOnce(PgRange<T>) -> PgScalar,
) -> Result<Value> {
    if args.is_empty() {
        return Ok(Value::PgScalar(SharedPgScalar::new(wrap(PgRange::Empty))));
    }
    if args.len() < 2 || args.len() > 3 {
        return Err(Error::query_execution("range constructor expects 0, 2, or 3 arguments"));
    }
    let bounds_flag = match args.get(2) {
        Some(Value::String(b)) => b.trim(),
        Some(Value::Null) => return Ok(Value::Null),
        None => "[)",
        Some(_) => return Err(Error::sql_state("22P02", "invalid range bounds flag")),
    };
    let mut chars = bounds_flag.chars();
    let lo_inc = match chars.next() {
        Some('[') => true,
        Some('(') => false,
        _ => {
            return Err(Error::sql_state(
                "22P02",
                format!("invalid range bounds: \"{bounds_flag}\""),
            ))
        }
    };
    let hi_inc = match chars.next() {
        Some(']') if chars.next().is_none() => true,
        Some(')') if chars.next().is_none() => false,
        _ => {
            return Err(Error::sql_state(
                "22P02",
                format!("invalid range bounds: \"{bounds_flag}\""),
            ))
        }
    };
    let lower = match args.first() {
        Some(Value::Null) | None => RangeBound::Unbounded,
        Some(v) => {
            let val = coerce_bound(v)?;
            if lo_inc {
                RangeBound::Inclusive(val)
            } else {
                RangeBound::Exclusive(val)
            }
        }
    };
    let upper = match args.get(1) {
        Some(Value::Null) | None => RangeBound::Unbounded,
        Some(v) => {
            let val = coerce_bound(v)?;
            if hi_inc {
                RangeBound::Inclusive(val)
            } else {
                RangeBound::Exclusive(val)
            }
        }
    };
    let r = canonicalize_discrete(lower, upper, inc_step)?;
    Ok(Value::PgScalar(SharedPgScalar::new(wrap(r))))
}

fn construct_continuous_range_fn<T: Clone + Ord>(
    args: &[Value],
    coerce_bound: impl Fn(&Value) -> Result<T>,
    wrap: impl FnOnce(PgRange<T>) -> PgScalar,
) -> Result<Value> {
    if args.is_empty() {
        return Ok(Value::PgScalar(SharedPgScalar::new(wrap(PgRange::Empty))));
    }
    if args.len() < 2 || args.len() > 3 {
        return Err(Error::query_execution("range constructor expects 0, 2, or 3 arguments"));
    }
    let bounds_flag = match args.get(2) {
        Some(Value::String(b)) => b.trim(),
        Some(Value::Null) => return Ok(Value::Null),
        None => "[)",
        Some(_) => return Err(Error::sql_state("22P02", "invalid range bounds flag")),
    };
    let mut chars = bounds_flag.chars();
    let lo_inc = match chars.next() {
        Some('[') => true,
        Some('(') => false,
        _ => {
            return Err(Error::sql_state(
                "22P02",
                format!("invalid range bounds: \"{bounds_flag}\""),
            ))
        }
    };
    let hi_inc = match chars.next() {
        Some(']') if chars.next().is_none() => true,
        Some(')') if chars.next().is_none() => false,
        _ => {
            return Err(Error::sql_state(
                "22P02",
                format!("invalid range bounds: \"{bounds_flag}\""),
            ))
        }
    };
    let lower = match args.first() {
        Some(Value::Null) | None => RangeBound::Unbounded,
        Some(v) => {
            let val = coerce_bound(v)?;
            if lo_inc {
                RangeBound::Inclusive(val)
            } else {
                RangeBound::Exclusive(val)
            }
        }
    };
    let upper = match args.get(1) {
        Some(Value::Null) | None => RangeBound::Unbounded,
        Some(v) => {
            let val = coerce_bound(v)?;
            if hi_inc {
                RangeBound::Inclusive(val)
            } else {
                RangeBound::Exclusive(val)
            }
        }
    };
    let r = canonicalize_continuous(lower, upper, |a, b| a.cmp(b))?;
    Ok(Value::PgScalar(SharedPgScalar::new(wrap(r))))
}

fn construct_multirange_fn(args: &[Value], target: DataType) -> Result<Value> {
    let mut items = Vec::new();
    for arg in args {
        if matches!(arg, Value::Null) {
            return Ok(Value::Null);
        }
        items.push(value_unquoted_text(arg));
    }
    let joined = format!("{{{}}}", items.join(","));
    let parsed = PgScalar::parse_for_data_type(&target, &joined)?;
    Ok(Value::PgScalar(SharedPgScalar::new(parsed)))
}

fn coerce_i32_bound(v: &Value) -> Result<i32> {
    match v {
        Value::Int2(n) => Ok(i32::from(*n)),
        Value::Int4(n) => Ok(*n),
        Value::Int8(n) => i32::try_from(*n).map_err(|_| Error::sql_state("22003", "int4 out of range")),
        Value::String(s) => parse_i32_str(s),
        _ => Err(Error::sql_state("22P02", format!("expected int4, got {v:?}"))),
    }
}

fn coerce_i64_bound(v: &Value) -> Result<i64> {
    match v {
        Value::Int2(n) => Ok(i64::from(*n)),
        Value::Int4(n) => Ok(i64::from(*n)),
        Value::Int8(n) => Ok(*n),
        Value::String(s) => parse_i64_str(s),
        _ => Err(Error::sql_state("22P02", format!("expected int8, got {v:?}"))),
    }
}

fn coerce_num_bound(v: &Value) -> Result<PgNum> {
    match v {
        Value::Int2(n) => Ok(PgNum(Decimal::from(*n))),
        Value::Int4(n) => Ok(PgNum(Decimal::from(*n))),
        Value::Int8(n) => Ok(PgNum(Decimal::from(*n))),
        Value::Float4(f) => Decimal::try_from(f64::from(*f))
            .map(PgNum)
            .map_err(|e| Error::sql_state("22P02", format!("invalid numeric: {e}"))),
        Value::Float8(f) => Decimal::try_from(*f)
            .map(PgNum)
            .map_err(|e| Error::sql_state("22P02", format!("invalid numeric: {e}"))),
        Value::Numeric(s) | Value::String(s) => s
            .trim()
            .parse::<Decimal>()
            .map(PgNum)
            .map_err(|e| Error::sql_state("22P02", format!("invalid numeric: {e}"))),
        _ => Err(Error::sql_state("22P02", format!("expected numeric, got {v:?}"))),
    }
}

fn coerce_ts_bound(v: &Value, _tz: bool) -> Result<i64> {
    match v {
        Value::Timestamp(dt) => Ok(dt.timestamp_micros()),
        Value::Date(d) => Ok(d.and_hms_opt(0, 0, 0).map_or(0, |ndt| ndt.and_utc().timestamp_micros())),
        Value::String(s) => parse_ts_micros(s),
        _ => Err(Error::sql_state("22007", format!("expected timestamp, got {v:?}"))),
    }
}

fn coerce_date_bound(v: &Value) -> Result<i32> {
    match v {
        Value::Date(d) => i32::try_from(d.signed_duration_since(epoch_date()).num_days())
            .map_err(|_| Error::sql_state("22003", "date out of range")),
        Value::String(s) => parse_date_days(s),
        _ => Err(Error::sql_state("22007", format!("expected date, got {v:?}"))),
    }
}

fn cmp_lower<T>(a: &RangeBound<T>, b: &RangeBound<T>, cmp_fn: &impl Fn(&T, &T) -> Ordering) -> Ordering {
    match (a, b) {
        (RangeBound::Unbounded, RangeBound::Unbounded) => Ordering::Equal,
        (RangeBound::Unbounded, _) => Ordering::Less,
        (_, RangeBound::Unbounded) => Ordering::Greater,
        (RangeBound::Inclusive(x), RangeBound::Inclusive(y)) | (RangeBound::Exclusive(x), RangeBound::Exclusive(y)) => {
            cmp_fn(x, y)
        }
        (RangeBound::Inclusive(x), RangeBound::Exclusive(y)) => match cmp_fn(x, y) {
            Ordering::Equal => Ordering::Less,
            other => other,
        },
        (RangeBound::Exclusive(x), RangeBound::Inclusive(y)) => match cmp_fn(x, y) {
            Ordering::Equal => Ordering::Greater,
            other => other,
        },
    }
}

fn cmp_upper<T>(a: &RangeBound<T>, b: &RangeBound<T>, cmp_fn: &impl Fn(&T, &T) -> Ordering) -> Ordering {
    match (a, b) {
        (RangeBound::Unbounded, RangeBound::Unbounded) => Ordering::Equal,
        (RangeBound::Unbounded, _) => Ordering::Greater,
        (_, RangeBound::Unbounded) => Ordering::Less,
        (RangeBound::Inclusive(x), RangeBound::Inclusive(y)) | (RangeBound::Exclusive(x), RangeBound::Exclusive(y)) => {
            cmp_fn(x, y)
        }
        (RangeBound::Inclusive(x), RangeBound::Exclusive(y)) => match cmp_fn(x, y) {
            Ordering::Equal => Ordering::Greater,
            other => other,
        },
        (RangeBound::Exclusive(x), RangeBound::Inclusive(y)) => match cmp_fn(x, y) {
            Ordering::Equal => Ordering::Less,
            other => other,
        },
    }
}

fn cmp_range<T: Ord>(a: &PgRange<T>, b: &PgRange<T>) -> Ordering {
    cmp_range_with(a, b, |x, y| x.cmp(y))
}

fn cmp_range_with<T>(a: &PgRange<T>, b: &PgRange<T>, cmp_fn: impl Fn(&T, &T) -> Ordering) -> Ordering {
    match (a, b) {
        (PgRange::Empty, PgRange::Empty) => Ordering::Equal,
        (PgRange::Empty, _) => Ordering::Less,
        (_, PgRange::Empty) => Ordering::Greater,
        (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) => {
            cmp_lower(la, lb, &cmp_fn).then_with(|| cmp_upper(ua, ub, &cmp_fn))
        }
    }
}

fn cmp_slice_range<T>(
    a: &[PgRange<T>],
    b: &[PgRange<T>],
    cmp_r: impl Fn(&PgRange<T>, &PgRange<T>) -> Ordering,
) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_r(x, y);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn range_contains_elem<T: Ord>(r: &PgRange<T>, elem: &T) -> bool {
    let PgRange::Span { lower, upper } = r else {
        return false;
    };
    let lo_ok = match lower {
        RangeBound::Unbounded => true,
        RangeBound::Inclusive(a) => elem >= a,
        RangeBound::Exclusive(a) => elem > a,
    };
    let hi_ok = match upper {
        RangeBound::Unbounded => true,
        RangeBound::Inclusive(b) => elem <= b,
        RangeBound::Exclusive(b) => elem < b,
    };
    lo_ok && hi_ok
}

fn range_contains_range<T: Ord>(outer: &PgRange<T>, inner: &PgRange<T>) -> bool {
    match (outer, inner) {
        (_, PgRange::Empty) => true,
        (PgRange::Empty, _) => false,
        (PgRange::Span { lower: lo, upper: uo }, PgRange::Span { lower: li, upper: ui }) => {
            cmp_lower(lo, li, &|a, b| a.cmp(b)) != Ordering::Greater
                && cmp_upper(uo, ui, &|a, b| a.cmp(b)) != Ordering::Less
        }
    }
}

fn ranges_overlap<T: Ord>(a: &PgRange<T>, b: &PgRange<T>) -> bool {
    let (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) = (a, b) else {
        return false;
    };
    bound_lo_le_hi(la, ub) && bound_lo_le_hi(lb, ua)
}

fn bound_lo_le_hi<T: Ord>(lo: &RangeBound<T>, hi: &RangeBound<T>) -> bool {
    match (lo, hi) {
        (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded) => true,
        (RangeBound::Inclusive(a), RangeBound::Inclusive(b)) => a <= b,
        (RangeBound::Inclusive(a), RangeBound::Exclusive(b))
        | (RangeBound::Exclusive(a), RangeBound::Inclusive(b))
        | (RangeBound::Exclusive(a), RangeBound::Exclusive(b)) => a < b,
    }
}

fn ranges_adjacent<T: Ord>(a: &PgRange<T>, b: &PgRange<T>) -> bool {
    let (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) = (a, b) else {
        return false;
    };
    bounds_touch(ua, lb) || bounds_touch(ub, la)
}

fn bounds_touch<T: Ord>(upper: &RangeBound<T>, lower: &RangeBound<T>) -> bool {
    match (upper, lower) {
        (RangeBound::Inclusive(u), RangeBound::Exclusive(l)) | (RangeBound::Exclusive(u), RangeBound::Inclusive(l)) => {
            u == l
        }
        _ => false,
    }
}

fn range_strict_left<T: Ord>(a: &PgRange<T>, b: &PgRange<T>) -> bool {
    let (PgRange::Span { upper: ua, .. }, PgRange::Span { lower: lb, .. }) = (a, b) else {
        return false;
    };
    match (ua, lb) {
        (RangeBound::Unbounded, _) | (_, RangeBound::Unbounded) => false,
        (RangeBound::Inclusive(u), RangeBound::Inclusive(l)) => u < l,
        (RangeBound::Inclusive(u), RangeBound::Exclusive(l))
        | (RangeBound::Exclusive(u), RangeBound::Inclusive(l))
        | (RangeBound::Exclusive(u), RangeBound::Exclusive(l)) => u <= l,
    }
}

fn range_union_span<T: Clone + Ord>(a: &PgRange<T>, b: &PgRange<T>) -> Option<PgRange<T>> {
    match (a, b) {
        (PgRange::Empty, other) | (other, PgRange::Empty) => Some(other.clone()),
        (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) => {
            if !ranges_overlap(a, b) && !ranges_adjacent(a, b) {
                return None;
            }
            let lo = if cmp_lower(la, lb, &|x, y| x.cmp(y)) != Ordering::Greater {
                la.clone()
            } else {
                lb.clone()
            };
            let hi = if cmp_upper(ua, ub, &|x, y| x.cmp(y)) != Ordering::Less {
                ua.clone()
            } else {
                ub.clone()
            };
            Some(PgRange::Span { lower: lo, upper: hi })
        }
    }
}

fn range_intersect<T: Clone + Ord>(a: &PgRange<T>, b: &PgRange<T>) -> PgRange<T> {
    if !ranges_overlap(a, b) {
        return PgRange::Empty;
    }
    let (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) = (a, b) else {
        return PgRange::Empty;
    };
    let lo = if cmp_lower(la, lb, &|x, y| x.cmp(y)) != Ordering::Less {
        la.clone()
    } else {
        lb.clone()
    };
    let hi = if cmp_upper(ua, ub, &|x, y| x.cmp(y)) != Ordering::Greater {
        ua.clone()
    } else {
        ub.clone()
    };
    PgRange::Span { lower: lo, upper: hi }
}

fn invert_lower<T: Clone>(b: &RangeBound<T>) -> Option<RangeBound<T>> {
    match b {
        RangeBound::Unbounded => None,
        RangeBound::Inclusive(v) => Some(RangeBound::Exclusive(v.clone())),
        RangeBound::Exclusive(v) => Some(RangeBound::Inclusive(v.clone())),
    }
}

fn invert_upper<T: Clone>(b: &RangeBound<T>) -> Option<RangeBound<T>> {
    match b {
        RangeBound::Unbounded => None,
        RangeBound::Inclusive(v) => Some(RangeBound::Exclusive(v.clone())),
        RangeBound::Exclusive(v) => Some(RangeBound::Inclusive(v.clone())),
    }
}

fn range_diff_pieces<T: Clone + Ord>(a: &PgRange<T>, b: &PgRange<T>) -> Vec<PgRange<T>> {
    if matches!(a, PgRange::Empty) {
        return Vec::new();
    }
    if !ranges_overlap(a, b) {
        return vec![a.clone()];
    }
    let (PgRange::Span { lower: la, upper: ua }, PgRange::Span { lower: lb, upper: ub }) = (a, b) else {
        return vec![];
    };
    let mut out = Vec::new();
    if cmp_lower(la, lb, &|x, y| x.cmp(y)) == Ordering::Less {
        if let Some(hi) = invert_lower(lb) {
            if bound_lo_le_hi(la, &hi) {
                out.push(PgRange::Span {
                    lower: la.clone(),
                    upper: hi,
                });
            }
        }
    }
    if cmp_upper(ua, ub, &|x, y| x.cmp(y)) == Ordering::Greater {
        if let Some(lo) = invert_upper(ub) {
            if bound_lo_le_hi(&lo, ua) {
                out.push(PgRange::Span {
                    lower: lo,
                    upper: ua.clone(),
                });
            }
        }
    }
    out
}

fn multirange_diff<T: Clone + Ord>(a: &[PgRange<T>], b: &[PgRange<T>]) -> Vec<PgRange<T>> {
    let mut current = a.to_vec();
    for br in b {
        let mut next = Vec::new();
        for cr in &current {
            next.extend(range_diff_pieces(cr, br));
        }
        current = next;
    }
    normalize_multirange(current)
}

fn multirange_intersect<T: Clone + Ord>(a: &[PgRange<T>], b: &[PgRange<T>]) -> Vec<PgRange<T>> {
    let mut out = Vec::new();
    for ra in a {
        for rb in b {
            let inter = range_intersect(ra, rb);
            if !matches!(inter, PgRange::Empty) {
                out.push(inter);
            }
        }
    }
    normalize_multirange(out)
}

fn multirange_contains<T>(
    rs: &[PgRange<T>],
    rhs: &Value,
    check_one: impl Fn(&PgRange<T>, &Value) -> Result<bool>,
) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) if sc.0.is_range_or_multirange() => {
            // Check multirange @> range or element
            for r in rs {
                if check_one(r, rhs)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => {
            for r in rs {
                if check_one(r, rhs)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
    }
}

fn range_contains_i32(r: &PgRange<i32>, rhs: &Value) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::Int4Range(inner) => Ok(range_contains_range(r, inner)),
            PgScalar::Int4Multirange(ms) => Ok(ms.iter().all(|m| range_contains_range(r, m))),
            _ => Err(Error::sql_state("42883", "incompatible range types")),
        },
        Value::Int2(n) => Ok(range_contains_elem(r, &i32::from(*n))),
        Value::Int4(n) => Ok(range_contains_elem(r, n)),
        Value::Int8(n) => i32::try_from(*n).map(|v| range_contains_elem(r, &v)).or(Ok(false)),
        Value::String(s) => {
            if let Ok(elem) = parse_i32_str(s) {
                return Ok(range_contains_elem(r, &elem));
            }
            let inner = parse_discrete_range(s, parse_i32_str, |v| v.checked_add(1))?;
            Ok(range_contains_range(r, &inner))
        }
        _ => Err(Error::sql_state("42883", "cannot check int4range containment")),
    }
}

fn range_contains_i64(r: &PgRange<i64>, rhs: &Value) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::Int8Range(inner) => Ok(range_contains_range(r, inner)),
            PgScalar::Int8Multirange(ms) => Ok(ms.iter().all(|m| range_contains_range(r, m))),
            _ => Err(Error::sql_state("42883", "incompatible range types")),
        },
        _ => Ok(range_contains_elem(r, &coerce_i64_bound(rhs)?)),
    }
}

fn range_contains_num(r: &PgRange<PgNum>, rhs: &Value) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::NumRange(inner) => Ok(range_contains_range(r, inner)),
            PgScalar::NumMultirange(ms) => Ok(ms.iter().all(|m| range_contains_range(r, m))),
            _ => Err(Error::sql_state("42883", "incompatible range types")),
        },
        _ => Ok(range_contains_elem(r, &coerce_num_bound(rhs)?)),
    }
}

fn range_contains_ts(r: &PgRange<i64>, rhs: &Value, tz: bool) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) => match (sc.0.as_ref(), tz) {
            (PgScalar::TsRange(inner), false) | (PgScalar::TstzRange(inner), true) => {
                Ok(range_contains_range(r, inner))
            }
            _ => Err(Error::sql_state("42883", "incompatible range types")),
        },
        _ => Ok(range_contains_elem(r, &coerce_ts_bound(rhs, tz)?)),
    }
}

fn range_contains_date(r: &PgRange<i32>, rhs: &Value) -> Result<bool> {
    match rhs {
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::DateRange(inner) => Ok(range_contains_range(r, inner)),
            PgScalar::DateMultirange(ms) => Ok(ms.iter().all(|m| range_contains_range(r, m))),
            _ => Err(Error::sql_state("42883", "incompatible range types")),
        },
        _ => Ok(range_contains_elem(r, &coerce_date_bound(rhs)?)),
    }
}

fn eval_range_rel_op(op: &str, lsc: &PgScalar, rhs: &Value) -> Result<Value> {
    let rsc_owned: PgScalar;
    let rsc = match rhs {
        Value::PgScalar(rc) => rc.0.as_ref(),
        other => {
            rsc_owned = PgScalar::parse_for_data_type(&lsc.data_type(), &value_unquoted_text(other))?;
            &rsc_owned
        }
    };
    fn eval_pair<T: Ord>(op: &str, a: &PgRange<T>, b: &PgRange<T>) -> Result<Value> {
        let res = match op {
            "&&" => ranges_overlap(a, b),
            "<<" => range_strict_left(a, b),
            ">>" => range_strict_left(b, a),
            "-|-" => ranges_adjacent(a, b),
            "&<" => match (a, b) {
                (PgRange::Span { upper: ua, .. }, PgRange::Span { upper: ub, .. }) => {
                    cmp_upper(ua, ub, &|x, y| x.cmp(y)) != Ordering::Greater
                }
                _ => false,
            },
            "&>" => match (a, b) {
                (PgRange::Span { lower: la, .. }, PgRange::Span { lower: lb, .. }) => {
                    cmp_lower(la, lb, &|x, y| x.cmp(y)) != Ordering::Less
                }
                _ => false,
            },
            _ => return Err(Error::sql_state("42883", format!("unsupported range operator {op}"))),
        };
        Ok(Value::Boolean(res))
    }
    match (lsc, rsc) {
        (PgScalar::Int4Range(a), PgScalar::Int4Range(b)) => eval_pair(op, a, b),
        (PgScalar::Int8Range(a), PgScalar::Int8Range(b)) => eval_pair(op, a, b),
        (PgScalar::NumRange(a), PgScalar::NumRange(b)) => eval_pair(op, a, b),
        (PgScalar::TsRange(a), PgScalar::TsRange(b)) => eval_pair(op, a, b),
        (PgScalar::TstzRange(a), PgScalar::TstzRange(b)) => eval_pair(op, a, b),
        (PgScalar::DateRange(a), PgScalar::DateRange(b)) => eval_pair(op, a, b),
        (PgScalar::Int4Multirange(a), PgScalar::Int4Multirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::Int4Range(r), PgScalar::Int4Multirange(ms))
        | (PgScalar::Int4Multirange(ms), PgScalar::Int4Range(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        (PgScalar::Int8Multirange(a), PgScalar::Int8Multirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::Int8Range(r), PgScalar::Int8Multirange(ms))
        | (PgScalar::Int8Multirange(ms), PgScalar::Int8Range(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        (PgScalar::NumMultirange(a), PgScalar::NumMultirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::NumRange(r), PgScalar::NumMultirange(ms)) | (PgScalar::NumMultirange(ms), PgScalar::NumRange(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        (PgScalar::TsMultirange(a), PgScalar::TsMultirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::TsRange(r), PgScalar::TsMultirange(ms)) | (PgScalar::TsMultirange(ms), PgScalar::TsRange(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        (PgScalar::TstzMultirange(a), PgScalar::TstzMultirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::TstzRange(r), PgScalar::TstzMultirange(ms))
        | (PgScalar::TstzMultirange(ms), PgScalar::TstzRange(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        (PgScalar::DateMultirange(a), PgScalar::DateMultirange(b)) if op == "&&" => Ok(Value::Boolean(
            a.iter().any(|ra| b.iter().any(|rb| ranges_overlap(ra, rb))),
        )),
        (PgScalar::DateRange(r), PgScalar::DateMultirange(ms))
        | (PgScalar::DateMultirange(ms), PgScalar::DateRange(r))
            if op == "&&" =>
        {
            Ok(Value::Boolean(ms.iter().any(|m| ranges_overlap(r, m))))
        }
        _ => Err(Error::sql_state("42883", "incompatible range types")),
    }
}

fn eval_range_set_op(op: char, a: &PgScalar, b: &PgScalar) -> Result<Value> {
    fn apply_range<T: Clone + Ord>(
        op: char,
        la: &PgRange<T>,
        rb: &PgRange<T>,
        wrap: impl FnOnce(PgRange<T>) -> PgScalar,
    ) -> Result<Value> {
        let out = match op {
            '+' => range_union_span(la, rb)
                .ok_or_else(|| Error::sql_state("22000", "result of range union would not be contiguous"))?,
            '*' => range_intersect(la, rb),
            '-' => {
                let pieces = range_diff_pieces(la, rb);
                if pieces.len() > 1 {
                    return Err(Error::sql_state(
                        "22000",
                        "result of range difference would not be contiguous",
                    ));
                }
                pieces.into_iter().next().unwrap_or(PgRange::Empty)
            }
            _ => unreachable!(),
        };
        Ok(Value::PgScalar(SharedPgScalar::new(wrap(out))))
    }
    fn apply_mr<T: Clone + Ord>(
        op: char,
        la: &[PgRange<T>],
        rb: &[PgRange<T>],
        wrap: impl FnOnce(Vec<PgRange<T>>) -> PgScalar,
    ) -> Value {
        let out = match op {
            '+' => {
                let mut combined = la.to_vec();
                combined.extend(rb.iter().cloned());
                normalize_multirange(combined)
            }
            '*' => multirange_intersect(la, rb),
            '-' => multirange_diff(la, rb),
            _ => unreachable!(),
        };
        Value::PgScalar(SharedPgScalar::new(wrap(out)))
    }
    match (a, b) {
        (PgScalar::Int4Range(la), PgScalar::Int4Range(rb)) => apply_range(op, la, rb, PgScalar::Int4Range),
        (PgScalar::Int8Range(la), PgScalar::Int8Range(rb)) => apply_range(op, la, rb, PgScalar::Int8Range),
        (PgScalar::NumRange(la), PgScalar::NumRange(rb)) => apply_range(op, la, rb, PgScalar::NumRange),
        (PgScalar::TsRange(la), PgScalar::TsRange(rb)) => apply_range(op, la, rb, PgScalar::TsRange),
        (PgScalar::TstzRange(la), PgScalar::TstzRange(rb)) => apply_range(op, la, rb, PgScalar::TstzRange),
        (PgScalar::DateRange(la), PgScalar::DateRange(rb)) => apply_range(op, la, rb, PgScalar::DateRange),
        (PgScalar::Int4Multirange(la), PgScalar::Int4Multirange(rb)) => {
            Ok(apply_mr(op, la, rb, PgScalar::Int4Multirange))
        }
        (PgScalar::Int8Multirange(la), PgScalar::Int8Multirange(rb)) => {
            Ok(apply_mr(op, la, rb, PgScalar::Int8Multirange))
        }
        (PgScalar::NumMultirange(la), PgScalar::NumMultirange(rb)) => Ok(apply_mr(op, la, rb, PgScalar::NumMultirange)),
        (PgScalar::TsMultirange(la), PgScalar::TsMultirange(rb)) => Ok(apply_mr(op, la, rb, PgScalar::TsMultirange)),
        (PgScalar::TstzMultirange(la), PgScalar::TstzMultirange(rb)) => {
            Ok(apply_mr(op, la, rb, PgScalar::TstzMultirange))
        }
        (PgScalar::DateMultirange(la), PgScalar::DateMultirange(rb)) => {
            Ok(apply_mr(op, la, rb, PgScalar::DateMultirange))
        }
        _ => Err(Error::sql_state("42883", "incompatible range types")),
    }
}

fn eval_range_merge(a: &PgScalar, b: &PgScalar) -> Result<Value> {
    fn merge_span<T: Clone + Ord>(la: &PgRange<T>, rb: &PgRange<T>) -> PgRange<T> {
        match (la, rb) {
            (PgRange::Empty, other) | (other, PgRange::Empty) => other.clone(),
            (PgRange::Span { lower: l1, upper: u1 }, PgRange::Span { lower: l2, upper: u2 }) => {
                let lo = if cmp_lower(l1, l2, &|x, y| x.cmp(y)) != Ordering::Greater {
                    l1.clone()
                } else {
                    l2.clone()
                };
                let hi = if cmp_upper(u1, u2, &|x, y| x.cmp(y)) != Ordering::Less {
                    u1.clone()
                } else {
                    u2.clone()
                };
                PgRange::Span { lower: lo, upper: hi }
            }
        }
    }
    let out = match (a, b) {
        (PgScalar::Int4Range(la), PgScalar::Int4Range(rb)) => PgScalar::Int4Range(merge_span(la, rb)),
        (PgScalar::Int8Range(la), PgScalar::Int8Range(rb)) => PgScalar::Int8Range(merge_span(la, rb)),
        (PgScalar::NumRange(la), PgScalar::NumRange(rb)) => PgScalar::NumRange(merge_span(la, rb)),
        (PgScalar::TsRange(la), PgScalar::TsRange(rb)) => PgScalar::TsRange(merge_span(la, rb)),
        (PgScalar::TstzRange(la), PgScalar::TstzRange(rb)) => PgScalar::TstzRange(merge_span(la, rb)),
        (PgScalar::DateRange(la), PgScalar::DateRange(rb)) => PgScalar::DateRange(merge_span(la, rb)),
        _ => return Err(Error::sql_state("42883", "range_merge requires matching range types")),
    };
    Ok(Value::PgScalar(SharedPgScalar::new(out)))
}

// Network helpers (`inet`, `cidr`, `macaddr`, `macaddr8`)
impl PgInet {
    fn parse(raw: &str, force_cidr: bool) -> Result<Self> {
        let t = raw.trim();
        let (addr_str, prefix_opt) = match t.split_once('/') {
            Some((a, p)) => (a.trim(), Some(p.trim())),
            None => (t, None),
        };
        let addr: IpAddr = if let Ok(ip) = IpAddr::from_str(addr_str) {
            ip
        } else if force_cidr && !addr_str.contains(':') {
            // CIDR shorthand like '10/8' or '192.168/16'
            parse_cidr_v4_shorthand(addr_str)?
        } else {
            return Err(Error::sql_state(
                "22P02",
                format!(
                    "invalid input syntax for type {}: \"{raw}\"",
                    if force_cidr { "cidr" } else { "inet" }
                ),
            ));
        };
        let max_bits: u8 = if matches!(addr, IpAddr::V4(_)) { 32 } else { 128 };
        let prefix = match prefix_opt {
            Some(ps) => {
                let p = ps
                    .parse::<u8>()
                    .map_err(|_| Error::sql_state("22P02", format!("invalid netmask length: \"{ps}\"")))?;
                if p > max_bits {
                    return Err(Error::sql_state("22P02", format!("invalid netmask length: {p}")));
                }
                p
            }
            None => max_bits,
        };
        let out = Self {
            addr,
            prefix,
            is_cidr: force_cidr,
        };
        if force_cidr && out.network_addr() != out.addr {
            return Err(Error::sql_state(
                "22P02",
                format!("invalid cidr value: \"{raw}\": value has bits set to right of mask"),
            ));
        }
        Ok(out)
    }

    fn format_pg(&self) -> String {
        let max_bits = if matches!(self.addr, IpAddr::V4(_)) { 32 } else { 128 };
        if !self.is_cidr && self.prefix == max_bits {
            self.addr.to_string()
        } else {
            format!("{}/{}", self.addr, self.prefix)
        }
    }

    fn abbrev(&self) -> String {
        match (self.addr, self.is_cidr) {
            (IpAddr::V4(v4), true) => {
                let octs = v4.octets();
                if self.prefix <= 8 {
                    format!("{}/{}", octs[0], self.prefix)
                } else if self.prefix <= 16 {
                    format!("{}.{}/{}", octs[0], octs[1], self.prefix)
                } else if self.prefix <= 24 {
                    format!("{}.{}.{}/{}", octs[0], octs[1], octs[2], self.prefix)
                } else {
                    format!("{}/{}", v4, self.prefix)
                }
            }
            _ => self.format_pg(),
        }
    }

    fn v4_mask(prefix: u8) -> u32 {
        if prefix == 0 {
            0
        } else {
            u32::MAX << (32 - prefix)
        }
    }

    fn v6_mask(prefix: u8) -> u128 {
        if prefix == 0 {
            0
        } else {
            u128::MAX << (128 - prefix)
        }
    }

    fn network_addr(&self) -> IpAddr {
        match self.addr {
            IpAddr::V4(v4) => IpAddr::V4(Ipv4Addr::from(u32::from(v4) & Self::v4_mask(self.prefix))),
            IpAddr::V6(v6) => IpAddr::V6(Ipv6Addr::from(u128::from(v6) & Self::v6_mask(self.prefix))),
        }
    }

    fn broadcast(&self) -> Self {
        let addr = match self.addr {
            IpAddr::V4(v4) => {
                let host_bits = !Self::v4_mask(self.prefix);
                IpAddr::V4(Ipv4Addr::from(u32::from(v4) | host_bits))
            }
            IpAddr::V6(v6) => {
                let host_bits = !Self::v6_mask(self.prefix);
                IpAddr::V6(Ipv6Addr::from(u128::from(v6) | host_bits))
            }
        };
        Self {
            addr,
            prefix: self.prefix,
            is_cidr: false,
        }
    }

    fn netmask(&self) -> Self {
        match self.addr {
            IpAddr::V4(_) => Self {
                addr: IpAddr::V4(Ipv4Addr::from(Self::v4_mask(self.prefix))),
                prefix: 32,
                is_cidr: false,
            },
            IpAddr::V6(_) => Self {
                addr: IpAddr::V6(Ipv6Addr::from(Self::v6_mask(self.prefix))),
                prefix: 128,
                is_cidr: false,
            },
        }
    }

    fn hostmask(&self) -> Self {
        match self.addr {
            IpAddr::V4(_) => Self {
                addr: IpAddr::V4(Ipv4Addr::from(!Self::v4_mask(self.prefix))),
                prefix: 32,
                is_cidr: false,
            },
            IpAddr::V6(_) => Self {
                addr: IpAddr::V6(Ipv6Addr::from(!Self::v6_mask(self.prefix))),
                prefix: 128,
                is_cidr: false,
            },
        }
    }

    fn strict_subnet_of(&self, other: &Self) -> bool {
        self.prefix > other.prefix && self.subnet_or_eq(other)
    }

    fn subnet_or_eq(&self, other: &Self) -> bool {
        if self.prefix < other.prefix {
            return false;
        }
        match (self.addr, other.addr) {
            (IpAddr::V4(a), IpAddr::V4(b)) => {
                let mask = Self::v4_mask(other.prefix);
                (u32::from(a) & mask) == (u32::from(b) & mask)
            }
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let mask = Self::v6_mask(other.prefix);
                (u128::from(a) & mask) == (u128::from(b) & mask)
            }
            _ => false,
        }
    }

    fn supernet_or_eq(&self, other: &Self) -> bool {
        other.subnet_or_eq(self)
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.subnet_or_eq(other) || other.subnet_or_eq(self)
    }

    fn cmp_pg(&self, other: &Self) -> Ordering {
        match (self.addr, other.addr) {
            (IpAddr::V4(_), IpAddr::V6(_)) => Ordering::Less,
            (IpAddr::V6(_), IpAddr::V4(_)) => Ordering::Greater,
            (IpAddr::V4(a), IpAddr::V4(b)) => {
                let common = self.prefix.min(other.prefix);
                let mask = Self::v4_mask(common);
                (u32::from(a) & mask)
                    .cmp(&(u32::from(b) & mask))
                    .then_with(|| self.prefix.cmp(&other.prefix))
                    .then_with(|| u32::from(a).cmp(&u32::from(b)))
            }
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let common = self.prefix.min(other.prefix);
                let mask = Self::v6_mask(common);
                (u128::from(a) & mask)
                    .cmp(&(u128::from(b) & mask))
                    .then_with(|| self.prefix.cmp(&other.prefix))
                    .then_with(|| u128::from(a).cmp(&u128::from(b)))
            }
        }
    }

    fn bitwise_not(&self) -> Self {
        let addr = match self.addr {
            IpAddr::V4(a) => IpAddr::V4(Ipv4Addr::from(!u32::from(a))),
            IpAddr::V6(a) => IpAddr::V6(Ipv6Addr::from(!u128::from(a))),
        };
        Self {
            addr,
            prefix: self.prefix,
            is_cidr: false,
        }
    }

    fn bitwise_and(&self, other: &Self) -> Result<Self> {
        let addr = match (self.addr, other.addr) {
            (IpAddr::V4(a), IpAddr::V4(b)) => IpAddr::V4(Ipv4Addr::from(u32::from(a) & u32::from(b))),
            (IpAddr::V6(a), IpAddr::V6(b)) => IpAddr::V6(Ipv6Addr::from(u128::from(a) & u128::from(b))),
            _ => return Err(Error::sql_state("22023", "cannot bitwise-AND IPv4 and IPv6 addresses")),
        };
        Ok(Self {
            addr,
            prefix: self.prefix.min(other.prefix),
            is_cidr: false,
        })
    }

    fn bitwise_or(&self, other: &Self) -> Result<Self> {
        let addr = match (self.addr, other.addr) {
            (IpAddr::V4(a), IpAddr::V4(b)) => IpAddr::V4(Ipv4Addr::from(u32::from(a) | u32::from(b))),
            (IpAddr::V6(a), IpAddr::V6(b)) => IpAddr::V6(Ipv6Addr::from(u128::from(a) | u128::from(b))),
            _ => return Err(Error::sql_state("22023", "cannot bitwise-OR IPv4 and IPv6 addresses")),
        };
        Ok(Self {
            addr,
            prefix: self.prefix.min(other.prefix),
            is_cidr: false,
        })
    }

    fn add_offset(&self, delta: i128) -> Result<Self> {
        let addr = match self.addr {
            IpAddr::V4(a) => {
                let next = i128::from(u32::from(a))
                    .checked_add(delta)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| Error::sql_state("22003", "IPv4 address out of range"))?;
                IpAddr::V4(Ipv4Addr::from(next))
            }
            IpAddr::V6(a) => {
                let next = u128::from(a)
                    .checked_add_signed(delta)
                    .ok_or_else(|| Error::sql_state("22003", "IPv6 address out of range"))?;
                IpAddr::V6(Ipv6Addr::from(next))
            }
        };
        Ok(Self {
            addr,
            prefix: self.prefix,
            is_cidr: false,
        })
    }

    fn sub_inet(&self, other: &Self) -> Result<i64> {
        match (self.addr, other.addr) {
            (IpAddr::V4(a), IpAddr::V4(b)) => Ok(i64::from(u32::from(a)) - i64::from(u32::from(b))),
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let diff = (u128::from(a) as i128).saturating_sub(u128::from(b) as i128);
                i64::try_from(diff).map_err(|_| Error::sql_state("22003", "inet difference out of range"))
            }
            _ => Err(Error::sql_state("22023", "cannot subtract IPv4 and IPv6 addresses")),
        }
    }
}

fn parse_cidr_v4_shorthand(s: &str) -> Result<IpAddr> {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.is_empty() || parts.len() > 4 {
        return Err(Error::sql_state("22P02", format!("invalid cidr address: \"{s}\"")));
    }
    let mut octs = [0u8; 4];
    for (idx, part) in parts.iter().enumerate() {
        let val = part
            .parse::<u8>()
            .map_err(|_| Error::sql_state("22P02", format!("invalid cidr address: \"{s}\"")))?;
        if let Some(slot) = octs.get_mut(idx) {
            *slot = val;
        }
    }
    Ok(IpAddr::V4(Ipv4Addr::new(octs[0], octs[1], octs[2], octs[3])))
}

fn coerce_inet(v: &Value) -> Result<PgInet> {
    match v {
        Value::PgScalar(sc) => match sc.0.as_ref() {
            PgScalar::Inet(ip) | PgScalar::Cidr(ip) => Ok(ip.clone()),
            _ => Err(Error::sql_state("42883", "expected inet or cidr value")),
        },
        Value::String(s) => PgInet::parse(s, false),
        _ => Err(Error::sql_state("42883", "expected inet or cidr value")),
    }
}

fn parse_macaddr(raw: &str) -> Result<[u8; 6]> {
    let hex_chars: String = raw.chars().filter(|c| !matches!(c, ':' | '-' | '.' | ' ')).collect();
    if hex_chars.len() != 12 {
        return Err(Error::sql_state(
            "22P02",
            format!("invalid input syntax for type macaddr: \"{raw}\""),
        ));
    }
    let mut bytes = [0u8; 6];
    for (idx, slot) in bytes.iter_mut().enumerate() {
        let slice = hex_chars.get(idx * 2..idx * 2 + 2).unwrap_or("");
        *slot = u8::from_str_radix(slice, 16)
            .map_err(|_| Error::sql_state("22P02", format!("invalid macaddr: \"{raw}\"")))?;
    }
    Ok(bytes)
}

fn parse_macaddr8(raw: &str) -> Result<[u8; 8]> {
    let hex_chars: String = raw.chars().filter(|c| !matches!(c, ':' | '-' | '.' | ' ')).collect();
    if hex_chars.len() == 12 {
        let b6 = parse_macaddr(raw)?;
        return Ok([b6[0], b6[1], b6[2], 0xff, 0xfe, b6[3], b6[4], b6[5]]);
    }
    if hex_chars.len() != 16 {
        return Err(Error::sql_state(
            "22P02",
            format!("invalid input syntax for type macaddr8: \"{raw}\""),
        ));
    }
    let mut bytes = [0u8; 8];
    for (idx, slot) in bytes.iter_mut().enumerate() {
        let slice = hex_chars.get(idx * 2..idx * 2 + 2).unwrap_or("");
        *slot = u8::from_str_radix(slice, 16)
            .map_err(|_| Error::sql_state("22P02", format!("invalid macaddr8: \"{raw}\"")))?;
    }
    Ok(bytes)
}

// Geometry helpers
fn parse_point(raw: &str) -> Result<PgPoint> {
    let t = raw.trim();
    let inner = if t.starts_with('(') && t.ends_with(')') {
        t.get(1..t.len() - 1).unwrap_or("")
    } else {
        t
    };
    let (xs, ys) = inner
        .split_once(',')
        .ok_or_else(|| Error::sql_state("22P02", format!("invalid input syntax for type point: \"{raw}\"")))?;
    let x = xs
        .trim()
        .parse::<f64>()
        .map_err(|_| Error::sql_state("22P02", format!("invalid point X coordinate: \"{raw}\"")))?;
    let y = ys
        .trim()
        .parse::<f64>()
        .map_err(|_| Error::sql_state("22P02", format!("invalid point Y coordinate: \"{raw}\"")))?;
    Ok(PgPoint::new(x, y))
}

fn parse_line(raw: &str) -> Result<PgLine> {
    let t = raw.trim();
    if let Some(inner) = t.strip_prefix('{').and_then(|s| s.strip_suffix('}')) {
        let parts: Vec<&str> = inner.split(',').collect();
        if parts.len() != 3 {
            return Err(Error::sql_state("22P02", format!("invalid line \"{raw}\"")));
        }
        let a = parts[0]
            .trim()
            .parse::<f64>()
            .map_err(|_| Error::sql_state("22P02", "invalid line A"))?;
        let b = parts[1]
            .trim()
            .parse::<f64>()
            .map_err(|_| Error::sql_state("22P02", "invalid line B"))?;
        let c = parts[2]
            .trim()
            .parse::<f64>()
            .map_err(|_| Error::sql_state("22P02", "invalid line C"))?;
        if a == 0.0 && b == 0.0 {
            return Err(Error::sql_state(
                "22P02",
                "invalid line specification: A and B cannot both be zero",
            ));
        }
        return Ok(PgLine {
            a: OrdF64(a),
            b: OrdF64(b),
            c: OrdF64(c),
        });
    }
    let (p1, p2) = parse_two_points(t, true)?;
    let a = p1.y.0 - p2.y.0;
    let b = p2.x.0 - p1.x.0;
    let c = p1.x.0 * p2.y.0 - p2.x.0 * p1.y.0;
    if a == 0.0 && b == 0.0 {
        return Err(Error::sql_state(
            "22P02",
            "line cannot be defined by two identical points",
        ));
    }
    Ok(PgLine {
        a: OrdF64(a),
        b: OrdF64(b),
        c: OrdF64(c),
    })
}

fn parse_two_points(raw: &str, allow_brackets: bool) -> Result<(PgPoint, PgPoint)> {
    let mut t = raw.trim();
    if allow_brackets && ((t.starts_with('[') && t.ends_with(']')) || (t.starts_with('(') && t.ends_with(')'))) {
        if let Some(stripped) = t.get(1..t.len().saturating_sub(1)) {
            if stripped.trim_start().starts_with('(') || !stripped.contains('(') {
                t = stripped;
            }
        }
    } else if t.starts_with("((") && t.ends_with("))") {
        t = t.get(1..t.len().saturating_sub(1)).unwrap_or(t);
    }
    let pts = parse_flat_point_coords(t, "geometry")?;
    if pts.len() != 2 {
        return Err(Error::sql_state("22P02", format!("expected 2 points in \"{raw}\"")));
    }
    Ok((pts[0], pts[1]))
}

fn parse_path(raw: &str) -> Result<(bool, Vec<PgPoint>)> {
    let t = raw.trim();
    if let Some(inner) = t.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        let pts = parse_flat_point_coords(inner, "path")?;
        if pts.is_empty() {
            return Err(Error::sql_state("22P02", "path cannot be empty"));
        }
        return Ok((false, pts));
    }
    if let Some(inner) = t.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        let pts = parse_flat_point_coords(inner, "path")?;
        if pts.is_empty() {
            return Err(Error::sql_state("22P02", "path cannot be empty"));
        }
        return Ok((true, pts));
    }
    let pts = parse_flat_point_coords(t, "path")?;
    Ok((true, pts))
}

fn parse_point_list_paren(raw: &str, ty: &str) -> Result<Vec<PgPoint>> {
    let t = raw.trim();
    let inner = if t.starts_with('(') && t.ends_with(')') {
        t.get(1..t.len() - 1).unwrap_or("")
    } else {
        t
    };
    parse_flat_point_coords(inner, ty)
}

fn parse_flat_point_coords(raw: &str, ty: &str) -> Result<Vec<PgPoint>> {
    let cleaned = raw.replace(['(', ')'], "");
    let nums: Vec<f64> = cleaned
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            s.parse::<f64>()
                .map_err(|_| Error::sql_state("22P02", format!("invalid input syntax for type {ty}: \"{raw}\"")))
        })
        .collect::<Result<Vec<_>>>()?;
    if nums.is_empty() || nums.len() % 2 != 0 {
        return Err(Error::sql_state(
            "22P02",
            format!("invalid input syntax for type {ty}: \"{raw}\""),
        ));
    }
    let mut pts = Vec::with_capacity(nums.len() / 2);
    for pair in nums.chunks_exact(2) {
        if let (Some(&x), Some(&y)) = (pair.first(), pair.get(1)) {
            pts.push(PgPoint::new(x, y));
        }
    }
    Ok(pts)
}

fn parse_circle(raw: &str) -> Result<PgScalar> {
    let t = raw.trim();
    let inner = t
        .strip_prefix('<')
        .and_then(|s| s.strip_suffix('>'))
        .or_else(|| t.strip_prefix('(').and_then(|s| s.strip_suffix(')')))
        .unwrap_or(t)
        .trim();
    let last_comma = inner
        .rfind(',')
        .ok_or_else(|| Error::sql_state("22P02", format!("invalid input syntax for type circle: \"{raw}\"")))?;
    let center_str = inner.get(..last_comma).unwrap_or("").trim();
    let rad_str = inner.get(last_comma + 1..).unwrap_or("").trim();
    let center = parse_point(center_str)?;
    let radius = rad_str
        .parse::<f64>()
        .map_err(|_| Error::sql_state("22P02", format!("invalid circle radius: \"{raw}\"")))?;
    if radius < 0.0 || !radius.is_finite() {
        return Err(Error::sql_state("22P02", "circle radius must be non-negative"));
    }
    Ok(PgScalar::Circle {
        center,
        radius: OrdF64(radius),
    })
}

fn cmp_point(a: PgPoint, b: PgPoint) -> Ordering {
    a.x.0
        .partial_cmp(&b.x.0)
        .unwrap_or(Ordering::Equal)
        .then_with(|| a.y.0.partial_cmp(&b.y.0).unwrap_or(Ordering::Equal))
}

fn area_box(hi: PgPoint, lo: PgPoint) -> f64 {
    (hi.x.0 - lo.x.0).abs() * (hi.y.0 - lo.y.0).abs()
}

fn area_circle(r: f64) -> f64 {
    std::f64::consts::PI * r * r
}

fn area_polygon(pts: &[PgPoint]) -> f64 {
    if pts.len() < 3 {
        return 0.0;
    }
    let mut sum = 0.0f64;
    for idx in 0..pts.len() {
        let Some(p1) = pts.get(idx) else { continue };
        let Some(p2) = pts.get((idx + 1) % pts.len()) else {
            continue;
        };
        sum += p1.x.0 * p2.y.0 - p2.x.0 * p1.y.0;
    }
    (sum * 0.5).abs()
}

fn box_contains_point(hi: PgPoint, lo: PgPoint, p: PgPoint) -> bool {
    p.x.0 >= lo.x.0 && p.x.0 <= hi.x.0 && p.y.0 >= lo.y.0 && p.y.0 <= hi.y.0
}

fn point_in_polygon(pts: &[PgPoint], p: PgPoint) -> bool {
    let mut inside = false;
    let n = pts.len();
    for i in 0..n {
        let Some(a) = pts.get(i) else { continue };
        let Some(b) = pts.get((i + 1) % n) else { continue };
        let crosses_y = (a.y.0 > p.y.0) != (b.y.0 > p.y.0);
        if crosses_y {
            let x_int = (b.x.0 - a.x.0) * (p.y.0 - a.y.0) / (b.y.0 - a.y.0) + a.x.0;
            if p.x.0 <= x_int {
                inside = !inside;
            }
        }
    }
    inside
}

fn geo_box_contains(hi: PgPoint, lo: PgPoint, rhs: &Value) -> Result<bool> {
    let Value::PgScalar(sc) = rhs else {
        return Err(Error::sql_state("42883", "box @> requires geometry operand"));
    };
    match sc.0.as_ref() {
        PgScalar::Point(p) => Ok(box_contains_point(hi, lo, *p)),
        PgScalar::Box2D(hi2, lo2) => Ok(box_contains_point(hi, lo, *hi2) && box_contains_point(hi, lo, *lo2)),
        _ => Err(Error::sql_state("42883", "unsupported box @> right operand")),
    }
}

fn geo_circle_contains(c: PgPoint, r: f64, rhs: &Value) -> Result<bool> {
    let Value::PgScalar(sc) = rhs else {
        return Err(Error::sql_state("42883", "circle @> requires geometry operand"));
    };
    match sc.0.as_ref() {
        PgScalar::Point(p) => Ok(c.dist(*p) <= r),
        PgScalar::Circle { center: c2, radius: r2 } => Ok(c.dist(*c2) + r2.0 <= r),
        _ => Err(Error::sql_state("42883", "unsupported circle @> right operand")),
    }
}

fn geo_poly_contains(pts: &[PgPoint], rhs: &Value) -> Result<bool> {
    let Value::PgScalar(sc) = rhs else {
        return Err(Error::sql_state("42883", "polygon @> requires geometry operand"));
    };
    match sc.0.as_ref() {
        PgScalar::Point(p) => Ok(point_in_polygon(pts, *p)),
        PgScalar::Polygon(inner) => Ok(inner.iter().all(|p| point_in_polygon(pts, *p))),
        _ => Err(Error::sql_state("42883", "unsupported polygon @> right operand")),
    }
}

fn point_box_distance(p: PgPoint, hi: PgPoint, lo: PgPoint) -> f64 {
    let dx = if p.x.0 < lo.x.0 {
        lo.x.0 - p.x.0
    } else if p.x.0 > hi.x.0 {
        p.x.0 - hi.x.0
    } else {
        0.0
    };
    let dy = if p.y.0 < lo.y.0 {
        lo.y.0 - p.y.0
    } else if p.y.0 > hi.y.0 {
        p.y.0 - hi.y.0
    } else {
        0.0
    };
    dx.hypot(dy)
}

fn box_box_distance(ha: PgPoint, la: PgPoint, hb: PgPoint, lb: PgPoint) -> f64 {
    let dx = if ha.x.0 < lb.x.0 {
        lb.x.0 - ha.x.0
    } else if hb.x.0 < la.x.0 {
        la.x.0 - hb.x.0
    } else {
        0.0
    };
    let dy = if ha.y.0 < lb.y.0 {
        lb.y.0 - ha.y.0
    } else if hb.y.0 < la.y.0 {
        la.y.0 - hb.y.0
    } else {
        0.0
    };
    dx.hypot(dy)
}

fn point_lseg_distance(p: PgPoint, a: PgPoint, b: PgPoint) -> f64 {
    let vx = b.x.0 - a.x.0;
    let vy = b.y.0 - a.y.0;
    let len2 = vx * vx + vy * vy;
    if len2 == 0.0 {
        return p.dist(a);
    }
    let t = (((p.x.0 - a.x.0) * vx + (p.y.0 - a.y.0) * vy) / len2).clamp(0.0, 1.0);
    p.dist(PgPoint::new(a.x.0 + t * vx, a.y.0 + t * vy))
}

fn path_length(closed: bool, pts: &[PgPoint]) -> f64 {
    if pts.len() < 2 {
        return 0.0;
    }
    let mut sum = 0.0;
    for pair in pts.windows(2) {
        if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
            sum += a.dist(b);
        }
    }
    if closed {
        if let (Some(&first), Some(&last)) = (pts.first(), pts.last()) {
            sum += last.dist(first);
        }
    }
    sum
}

fn geo_bbox(sc: &PgScalar) -> Option<(PgPoint, PgPoint)> {
    match sc {
        PgScalar::Point(p) => Some((*p, *p)),
        PgScalar::Box2D(hi, lo) => Some((*hi, *lo)),
        PgScalar::Lseg(a, b) => Some((
            PgPoint::new(a.x.0.max(b.x.0), a.y.0.max(b.y.0)),
            PgPoint::new(a.x.0.min(b.x.0), a.y.0.min(b.y.0)),
        )),
        PgScalar::Circle { center, radius } => Some((
            PgPoint::new(center.x.0 + radius.0, center.y.0 + radius.0),
            PgPoint::new(center.x.0 - radius.0, center.y.0 - radius.0),
        )),
        PgScalar::GeoPath { points, .. } | PgScalar::Polygon(points) if !points.is_empty() => {
            let mut min_x = f64::INFINITY;
            let mut max_x = f64::NEG_INFINITY;
            let mut min_y = f64::INFINITY;
            let mut max_y = f64::NEG_INFINITY;
            for p in points {
                min_x = min_x.min(p.x.0);
                max_x = max_x.max(p.x.0);
                min_y = min_y.min(p.y.0);
                max_y = max_y.max(p.y.0);
            }
            Some((PgPoint::new(max_x, max_y), PgPoint::new(min_x, min_y)))
        }
        _ => None,
    }
}

fn eval_geo_op(op: &str, lsc: &PgScalar, rhs: &Value) -> Result<Value> {
    let Value::PgScalar(rc) = rhs else {
        return Err(Error::sql_state(
            "42883",
            format!("geometric operator {op} requires geometry operands"),
        ));
    };
    let rsc = rc.0.as_ref();
    if op == "##" {
        if let (PgScalar::Point(p), PgScalar::Lseg(a, b)) | (PgScalar::Lseg(a, b), PgScalar::Point(p)) = (lsc, rsc) {
            let vx = b.x.0 - a.x.0;
            let vy = b.y.0 - a.y.0;
            let len2 = vx * vx + vy * vy;
            let cp = if len2 == 0.0 {
                *a
            } else {
                let t = (((p.x.0 - a.x.0) * vx + (p.y.0 - a.y.0) * vy) / len2).clamp(0.0, 1.0);
                PgPoint::new(a.x.0 + t * vx, a.y.0 + t * vy)
            };
            return Ok(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(cp))));
        }
    }
    let (Some((h1, l1)), Some((h2, l2))) = (geo_bbox(lsc), geo_bbox(rsc)) else {
        return Err(Error::sql_state(
            "42883",
            format!("unsupported geometric operands for {op}"),
        ));
    };
    let ans = match op {
        "&&" => match (lsc, rsc) {
            (PgScalar::Circle { center: ca, radius: ra }, PgScalar::Circle { center: cb, radius: rb }) => {
                ca.dist(*cb) <= ra.0 + rb.0
            }
            _ => l1.x.0 <= h2.x.0 && h1.x.0 >= l2.x.0 && l1.y.0 <= h2.y.0 && h1.y.0 >= l2.y.0,
        },
        "<<" => h1.x.0 < l2.x.0,
        ">>" => l1.x.0 > h2.x.0,
        "&<" => h1.x.0 <= h2.x.0,
        "&>" => l1.x.0 >= l2.x.0,
        "<<|" => h1.y.0 < l2.y.0,
        ">>|" => l1.y.0 > h2.y.0,
        "<^" => h1.y.0 < l2.y.0,
        ">^" => l1.y.0 > h2.y.0,
        _ => {
            return Err(Error::sql_state(
                "42883",
                format!("unsupported geometric operator {op}"),
            ))
        }
    };
    Ok(Value::Boolean(ans))
}

fn eval_geo_fn(fun: &str, sc: &PgScalar) -> Result<Value> {
    match (fun, sc) {
        ("area", PgScalar::Box2D(hi, lo)) => Ok(Value::Float8(area_box(*hi, *lo))),
        ("area", PgScalar::Circle { radius, .. }) => Ok(Value::Float8(area_circle(radius.0))),
        ("area", PgScalar::Polygon(pts)) => Ok(Value::Float8(area_polygon(pts))),
        ("center", PgScalar::Box2D(hi, lo)) | ("center", PgScalar::Lseg(hi, lo)) => {
            Ok(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(PgPoint::new(
                (hi.x.0 + lo.x.0) * 0.5,
                (hi.y.0 + lo.y.0) * 0.5,
            )))))
        }
        ("center", PgScalar::Circle { center, .. }) => {
            Ok(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(*center))))
        }
        ("center", PgScalar::Polygon(pts)) => {
            let n = pts.len().max(1) as f64;
            let (sx, sy) = pts.iter().fold((0.0, 0.0), |(ax, ay), p| (ax + p.x.0, ay + p.y.0));
            Ok(Value::PgScalar(SharedPgScalar::new(PgScalar::Point(PgPoint::new(
                sx / n,
                sy / n,
            )))))
        }
        ("npoints", PgScalar::GeoPath { points, .. }) | ("npoints", PgScalar::Polygon(points)) => {
            Ok(Value::Int4(i32::try_from(points.len()).unwrap_or(i32::MAX)))
        }
        ("radius", PgScalar::Circle { radius, .. }) => Ok(Value::Float8(radius.0)),
        ("diameter", PgScalar::Circle { radius, .. }) => Ok(Value::Float8(radius.0 * 2.0)),
        ("width", PgScalar::Box2D(hi, lo)) => Ok(Value::Float8((hi.x.0 - lo.x.0).abs())),
        ("height", PgScalar::Box2D(hi, lo)) => Ok(Value::Float8((hi.y.0 - lo.y.0).abs())),
        ("isclosed", PgScalar::GeoPath { closed, .. }) => Ok(Value::Boolean(*closed)),
        ("isopen", PgScalar::GeoPath { closed, .. }) => Ok(Value::Boolean(!*closed)),
        _ => Err(Error::query_execution(format!(
            "{fun}() does not support type {}",
            sc.data_type()
        ))),
    }
}

// Money & pg_lsn helpers
fn parse_money(raw: &str) -> Result<i64> {
    let mut t = raw.trim();
    let mut neg = false;
    if let Some(inner) = t.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
        neg = true;
        t = inner.trim();
    }
    if let Some(rest) = t.strip_prefix('-') {
        neg = !neg;
        t = rest.trim();
    } else if let Some(rest) = t.strip_prefix('+') {
        t = rest.trim();
    }
    let clean: String = t.chars().filter(|c| !matches!(c, '$' | ',' | ' ')).collect();
    let dec = clean
        .parse::<Decimal>()
        .map_err(|_| Error::sql_state("22P02", format!("invalid input syntax for type money: \"{raw}\"")))?;
    let scaled = (dec * Decimal::from(100)).round();
    let val = scaled
        .to_string()
        .trim_end_matches(".00")
        .split('.')
        .next()
        .unwrap_or("0")
        .parse::<i64>()
        .map_err(|_| Error::sql_state("22003", "money value out of range"))?;
    Ok(if neg { -val } else { val })
}

fn fmt_money(cents: i64) -> String {
    let neg = cents < 0;
    let abs = cents.unsigned_abs();
    let whole = abs / 100;
    let frac = abs % 100;
    let whole_s = whole.to_string();
    let mut with_commas = String::with_capacity(whole_s.len() + 4);
    for (idx, ch) in whole_s.chars().rev().enumerate() {
        if idx > 0 && idx % 3 == 0 {
            with_commas.push(',');
        }
        with_commas.push(ch);
    }
    let formatted_whole: String = with_commas.chars().rev().collect();
    if neg {
        format!("-${formatted_whole}.{frac:02}")
    } else {
        format!("${formatted_whole}.{frac:02}")
    }
}

fn parse_pg_lsn(raw: &str) -> Result<u64> {
    let t = raw.trim();
    let (hi_s, lo_s) = t
        .split_once('/')
        .ok_or_else(|| Error::sql_state("22P02", format!("invalid input syntax for type pg_lsn: \"{raw}\"")))?;
    if hi_s.is_empty() || lo_s.is_empty() || hi_s.len() > 8 || lo_s.len() > 8 {
        return Err(Error::sql_state(
            "22P02",
            format!("invalid input syntax for type pg_lsn: \"{raw}\""),
        ));
    }
    let hi = u32::from_str_radix(hi_s, 16)
        .map_err(|_| Error::sql_state("22P02", format!("invalid input syntax for type pg_lsn: \"{raw}\"")))?;
    let lo = u32::from_str_radix(lo_s, 16)
        .map_err(|_| Error::sql_state("22P02", format!("invalid input syntax for type pg_lsn: \"{raw}\"")))?;
    Ok((u64::from(hi) << 32) | u64::from(lo))
}

fn as_i128_opt(v: &Value) -> Option<i128> {
    match v {
        Value::Int2(n) => Some(i128::from(*n)),
        Value::Int4(n) => Some(i128::from(*n)),
        Value::Int8(n) => Some(i128::from(*n)),
        Value::Numeric(s) => s.trim().parse::<i128>().ok(),
        _ => None,
    }
}

fn as_f64_opt(v: &Value) -> Option<f64> {
    match v {
        Value::Int2(n) => Some(f64::from(*n)),
        Value::Int4(n) => Some(f64::from(*n)),
        Value::Int8(n) => Some(*n as f64),
        Value::Float4(f) => Some(f64::from(*f)),
        Value::Float8(f) => Some(*f),
        Value::Numeric(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}
