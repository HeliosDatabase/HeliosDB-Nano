**Binary result format for dates, times, timestamps, intervals, JSON and arrays.**

A client that asked for binary results (tokio-postgres always does) got `date`, `time`, `timestamp`, `timestamptz`, `interval`, `json`, `jsonb`, `char(n)` and array columns in text, so a typed driver could not read them. These columns now arrive in PostgreSQL's binary form: days or microseconds since 2000-01-01, the interval's microseconds/days/months triple, `jsonb` with its version byte, and arrays with dimensions, NULL flags and the element type, for one or more dimensions. Array columns in text now print like PostgreSQL: an element is quoted only when it needs it, quotes and backslashes inside it are escaped, and timestamps and other values appear in their plain text form.

Test files: `src/protocol/postgres/wire_types.rs` (unit tests), `src/protocol/postgres/codec.rs`, `src/protocol/postgres/wire_tests.rs` (per-column formats).
