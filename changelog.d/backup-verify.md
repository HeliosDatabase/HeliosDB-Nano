**A dump is verified before a restore writes anything, and `heliosdb-nano dump verify <file>` checks one on its own.**

The checksum a dump records was computed and never compared: a truncated or
altered file was restored up to the damage, leaving a half-restored database.

Restore now recomputes the recorded CRC32 and walks every section by its
lengths before the first table is created. A truncated file, an altered byte or
a section that runs past the end is refused, naming the section where the walk
finds it. `dump verify` runs the same check and lists the tables the file holds.
A dump written by 4.42.0 or earlier verifies the same way.

Tests: `tests/backup_verify_restore.rs`.
