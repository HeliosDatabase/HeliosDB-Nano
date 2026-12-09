# ORM & Driver Compatibility

Because HeliosDB-Nano speaks native PostgreSQL v3 (`5432`) and MySQL v10 (`3306`) wire protocols against a shared relational engine, standard drivers and ORMs work without custom adapters.

## Tested Drivers & ORMs Matrix

| Language | PostgreSQL driver | MySQL driver | Tested ORMs |
|---|---|---|---|
| Python | `psycopg2`, `asyncpg` | `PyMySQL`, `mysql-connector-python` | SQLAlchemy, Django ORM |
| Node.js | `pg`, `node-postgres` | `mysql2` | Prisma, Drizzle, TypeORM, Sequelize |
| Java | JDBC (`postgresql`) | JDBC (`mysql-connector-j`) | Hibernate, JPA |
| Go | `lib/pq`, `pgx` | `go-sql-driver/mysql` | GORM, ent |
| Rust | `tokio-postgres`, `sqlx` | `mysql_async`, `sqlx` | SeaORM, Diesel |
| PHP | PDO `pgsql` | `mysqli`, PDO `mysql` | Laravel Eloquent, WordPress |

For official client SDKs (including `@heliosdb/client` HTTP/BaaS fluent queries) and automation connectors, see [Ecosystem & SDK Reference](../guides/ecosystem.md).

## WordPress 6.9 Conformance Status

The official WordPress 6.9 container image installs cleanly against Nano's MySQL wire listener (creating its own account and connecting via `caching_sha2_password` over plain TCP with RSA public-key retrieval), and `wp-cli` creates, edits, and lists posts, pages, comments, terms, and options.

- **Measured coverage:** `362 / 369` distinct installer & CLI statements return identical answers to MySQL 8 (harness: `tests/conformance/apps/wordpress/run.sh`, statement replay: `tests/mysql_wordpress_corpus.rs`).
- **Remaining front-page gaps:** `SELECT DISTINCT … ORDER BY` ordering by a non-selected column is refused, and `SELECT *` currently returns column aliases lowercased where WordPress PHP templates dereference `$post->ID`.

See also: [MySQL Wire Compatibility](mysql.md) · [Triple Compatibility Guide](../guides/triple-compatibility.md).
