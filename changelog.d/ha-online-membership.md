### Added
- Online standby membership management via `ALTER REPLICATION [CHECK] REMOVE STANDBY '<id>' [FORCE]`, `ALTER REPLICATION [CHECK] REFUSE STANDBY '<id>'`, and `ALTER REPLICATION [CHECK] ADMIT STANDBY '<id>'`, backed by a persistent `<data_dir>.refused-standbys.json` handshake deny-list.
