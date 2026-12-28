# Crash recovery and the redo log

A server started with the default settings (`storage.durable_commit = on`) writes every
commit to a redo log in `<data-dir>/redo` before it answers. The rows reach the tables on
disk later, at a checkpoint. After a crash the next open replays what the last checkpoint
does not cover.

## Who replays it

Every open for writing replays the log first: `start` in primary role with any profile (a
physical standby replicates its primary's WAL and has no local redo log), `repl`, `dump`,
`restore`, `mcp`, and the embedded library. A read-only open cannot write,
so it is refused while the log holds commits that are not in the tables yet. That is the
case while a server runs on the directory, after a crash, and after a stop with
`storage.flush_on_close = false`. Connect to the server, or open the directory once for
writing.

## When an open is refused

A write that the crash cut off is the normal end of the log. Its commit was never
acknowledged, and nothing is reported. The open is refused when the log proves that
acknowledged commits are missing: a block is gone or damaged although later writes exist,
the log was overwritten, or one of its files is missing. The message names the reason and
starts with `the redo log of <data-dir> is damaged`. Nothing in the directory is changed.

1. Copy the directory if you may want to examine it later.
2. Restore it from a backup, or use a standby.
3. If neither exists, start once without the lost commits:

   ```bash
   heliosdb-nano start --data-dir <data-dir> --accept-redo-loss
   ```

   The commits before the damaged place are replayed, everything after it is dropped, and
   a warning says so. Later starts do not need the flag. An embedding program sets
   `config.storage.accept_redo_loss = true` for that one open. The option cannot be put in
   a configuration file.

Logs written by releases up to 5.5.0 hold less information. For them only an overwritten
start is recognised, not a gap in the middle.

## When the log is full

The log has a fixed size of 64 MiB and is reused after each checkpoint. When commits arrive
faster than the disk completes checkpoints, they wait. A commit is refused with SQLSTATE
`53000` (`the redo log is full`) when the checkpoint fails, or when none finishes within 60
seconds. Nothing of a refused commit was written, and it can be repeated. A transaction
larger than the log's memory buffer (16 MiB) goes through the storage engine's own log
instead; other commits wait while it does.
