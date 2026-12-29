### Fixed

- **Commits next to `REPEATABLE READ` or `SERIALIZABLE` transactions could hang the server.**
  A transaction that begins at one of these levels waits for the commits that are being written.
  It waited on the I/O thread that serves its connection. When one of those commits belonged to a
  connection of the same thread, the commit could never finish, and soon every session that needed
  a snapshot waited for it, until a restart. The wait now leaves the I/O thread free. Each I/O
  thread's reserve of waiting threads follows `max_connections`, where it was 32, so that sessions
  waiting for a lock cannot use up the thread that the holder of the lock needs.
- **A session that was terminated during its commit no longer blocks later snapshots.** The commit
  is finished (its rows were written in any case) and its place in the queue of open commits is
  given back.
