**Cursor variables in PL/pgSQL: `OPEN`, `FETCH … INTO`, `MOVE`, `CLOSE`, bound cursors with arguments, `FOR r IN cursor LOOP`.**

What was missing: every cursor statement in a routine body was refused.

What happens now: `c CURSOR [(arguments)] FOR query` and `c refcursor` in `DECLARE`; `OPEN c`,
`OPEN c(arguments)`, `OPEN c FOR query`; `FETCH [NEXT | PRIOR | FIRST | LAST | ABSOLUTE n | RELATIVE n |
FORWARD | BACKWARD] [FROM | IN] c INTO targets` (a record or a list of variables); `MOVE` with the same
directions; `CLOSE c`; and `FOR r IN c [(arguments)] LOOP`, which opens the cursor, loops over its rows
and closes it. `FOUND` says whether a `FETCH` or `MOVE` reached a row. The cursor's arguments and the
routine's variables that its query names are bound as parameters when it is opened. An open cursor
variable is a cursor of the session: it is listed in `pg_cursors` under the variable's name and is
bounded by `[session] cursor_max_rows`.

Limits to know: a cursor a routine leaves open is closed when the routine ends, so a `refcursor`
cannot be handed back to the caller. `FETCH` and `MOVE` in a routine move by one row (`FORWARD n`,
`BACKWARD n` and `ALL` are refused); the count of `ABSOLUTE` and `RELATIVE` is a number, not an
expression. `OPEN … FOR EXECUTE` and named cursor arguments (`name := value`) are refused.

Tests: `tests/plpgsql_cursor_tests.rs`.
