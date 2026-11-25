**The temporary directory behind an in-memory database is private to its owner.**

An in-memory database keeps its data in a temporary directory (under `/dev/shm` on Linux). That directory was created readable by every user of the machine, so another local user could read the data of an in-memory database while it was open. Test runs whose worker processes were killed also left such directories behind.

The directory is now created with owner-only access (mode 0700) and is removed when the database is dropped, also when the code holding it panics. The test harnesses create their own temporary directories owner-only, and the SQL Logic Test runner removes the in-memory store of a worker process that died or timed out.

Tests: `tests/temp_data_dir_tests.rs`, `tests/slt_runner.rs`.
