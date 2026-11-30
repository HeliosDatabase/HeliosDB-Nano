### Added
- Online standalone-to-primary and primary-to-standalone role transitions via `ALTER REPLICATION [CHECK] SET ROLE PRIMARY | STANDALONE`, persisted across restarts via `<data_dir>.role.toml`.
