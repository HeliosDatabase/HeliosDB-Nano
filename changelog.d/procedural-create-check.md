**CREATE FUNCTION and CREATE PROCEDURE now check the body when the routine is created.**

A body with a syntax error, a language the engine does not run, or (for a function) a PL/pgSQL construct that cannot run inside a function was accepted at creation and failed only at the first call. Creation now fails with a message naming the routine and the problem, and nothing is registered. `SET check_function_bodies = off` (the first lines of a `pg_dump` script) skips the body check for the session, as in PostgreSQL; the language is still checked.

Test file: tests/plpgsql5_create_check.rs
