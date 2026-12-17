#![forbid(unsafe_code)]
//! Pure-Rust PostgreSQL 18 SQL frontend components (`dev/5.3`).
//!
//! Zero C binaries, zero FFI, zero `-sys` dependencies, `#![forbid(unsafe_code)]`.
//!
//! - Wave 1 (`lexer_norm`): zero-alloc-fast-path PG token normalizer
//!   (typed literals, `pg_catalog.` type/function prefixes, `OPERATOR(...)`
//!   wrappers, postfix `ISNULL`/`NOTNULL`).
//! - Wave 2 (`pg18-parser`): full PG 18 recursive-descent + Pratt parser.

pub mod lexer_norm;
pub mod stmt;

#[cfg(feature = "pg18-parser")]
pub mod ddl;
#[cfg(feature = "pg18-parser")]
pub mod keywords;
#[cfg(feature = "pg18-parser")]
pub mod lexer;
#[cfg(feature = "pg18-parser")]
pub mod pratt;
