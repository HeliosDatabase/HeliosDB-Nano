**More statements answer with PostgreSQL's command tag.**

`RESET ALL`, `SET`, `DISCARD`, `PREPARE`, `DEALLOCATE`, `TRUNCATE`, `VACUUM`, `CREATE`/`DROP`/`ALTER` of views, sequences, functions, types and other objects, and `CREATE UNIQUE INDEX` answered `OK 0` or a wrong tag. They now answer the tag PostgreSQL does.

Test file: `tests/proxy_compat5.rs`.
