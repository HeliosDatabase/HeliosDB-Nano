**PL/pgSQL routine bodies are parsed once, not on every call.**

A PL/pgSQL function or procedure parsed its whole body again each time it was called, so a function called once per row paid the parse cost per row. The parsed body is now kept and reused; `CREATE OR REPLACE` and `DROP` are seen by the next call, and the tables a body uses are still looked up when each statement runs, so a dropped table is reported by the next call and a re-created one is used. Test: `tests/plpgsql5_body_cache.rs`.
