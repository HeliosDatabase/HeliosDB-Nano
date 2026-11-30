### Added
- Online standby re-pointing via `ALTER REPLICATION [CHECK] SET PRIMARY '<host:port>'`, verifying dataset history and epoch compatibility (with automatic in-place fast-forward across sibling promotions) and persisting `<data_dir>.role.toml`.
