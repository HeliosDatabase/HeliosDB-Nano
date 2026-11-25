**A trigger created before 5.0 is converted when its function can be identified.**

What was missing: an older build stored, for a `BEFORE INSERT` row trigger, a row rewrite compiled
from the trigger function, and not the function's name. Such a trigger could not follow a later
`CREATE OR REPLACE FUNCTION`.

What happens now: when the database is opened, a `BEFORE INSERT` row trigger (that event only, no
`WHEN` condition) whose stored rewrite is what exactly one function of the database does today is
converted, durably: it runs that function from then on, and `DROP FUNCTION` of it is refused like
for any trigger. A trigger whose function was replaced or dropped since, one whose rewrite two
functions give, one with further events or a `WHEN` condition, and every trigger on a physical
standby are not converted and behave exactly as before. The warning at open names the converted
triggers with their function, and the ones that still need `CREATE OR REPLACE TRIGGER`.

Tests: the upgrade test in the trigger runtime module (`triggers_from_an_older_build_are_converted_or_keep_their_behaviour`).
