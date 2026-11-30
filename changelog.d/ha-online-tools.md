### Added
- Running-node routing over the local admin socket for `heliosdb-nano promote`, `heliosdb-nano archive list|verify|gaps|prune`, and `heliosdb-nano standby verify` (pausing apply at a consistent batch boundary and resuming automatically), with offline fallback when stopped.
