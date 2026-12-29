//! Dump and restore functionality for HeliosDB-Nano
//!
//! This module provides mechanisms for exporting and importing database state
//! to/from portable dump files, supporting both full and incremental dumps.

mod format;
mod manager;
pub(crate) mod partition_links;
mod sealed;
/// HDB-005: the one schema-aware SQL text serializer behind `dump_sql` and the
/// REPL's `\dump`. Everything else in this module writes the BINARY format.
pub(crate) mod sql_text;
pub mod verify;

pub use format::{
    CompressionType, DumpFormat, DumpManifest, DumpMetadata as FormatMetadata, DumpSectionDigest, DUMP_MAGIC_NUMBER,
    DUMP_VERSION,
};
pub use manager::{
    CommentDump, DatabaseInterface, DatabaseRestoreInterface, DirtyTracker, DumpEncryptionSecret, DumpExtraOptions,
    DumpManager, DumpMetadata, DumpMode, DumpOptions, DumpOutputFormat, DumpReport, DumpSnapshot, DumpType,
    ExtendedDumpObjects, IndexDump, IndexMetadata, MaterializedViewDump, PartitionDump, PartitionRecordsDump,
    RestoreExisting, RestoreOptions, RestoreReport, RestoreSelection, RestoreValidation, RowSecurityDump,
    SchemaObjects, SequenceDump, ShardTableDump, SqlDialect, SqlDumpOptions, TriggerDump, ViewDump,
};
pub use partition_links::PartitionLinksDump;
pub use sealed::read_dump_head;
pub(crate) use sealed::NewFile;
pub use verify::{verify_dump_file, verify_dump_file_with_secret, DumpLayout};
