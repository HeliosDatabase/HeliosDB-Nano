"""AI Agent fork-test-discard sandbox over HeliosDB-Nano PG wire."""

import os
import time
import psycopg

DSN = os.environ.get(
    "DATABASE_URL",
    "postgresql://postgres@127.0.0.1:5432/heliosdb",
)


def main() -> None:
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                id INT PRIMARY KEY,
                customer TEXT NOT NULL,
                total_cents INT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO orders (id, customer, total_cents)
            VALUES (1, 'Acme', 4200), (2, 'Globex', 9900)
            ON CONFLICT (id) DO UPDATE SET total_cents = EXCLUDED.total_cents
            """
        )

    # Fork an auto-expiring EPHEMERAL sandbox (~0.45 ms, 0% main slowdown).
    branch = "agent_run_42"
    with psycopg.connect(DSN, autocommit=True) as admin_conn:
        t0 = time.perf_counter()
        admin_conn.execute(f"DROP DATABASE BRANCH IF EXISTS {branch}")
        admin_conn.execute(
            f"CREATE EPHEMERAL BRANCH {branch} FROM main WITH (expires_in = '15m')"
        )
        fork_ms = (time.perf_counter() - t0) * 1000.0
        print(f"Forked EPHEMERAL branch '{branch}' in {fork_ms:.2f} ms")

    # Isolated agent session connected directly to `dbname@branch`.
    branch_dsn = f"{DSN}@{branch}" if "?" not in DSN else DSN
    with psycopg.connect(branch_dsn, autocommit=True) as agent_conn:
        agent_conn.execute("USE BRANCH agent_run_42")
        agent_conn.execute("UPDATE orders SET total_cents = 0 WHERE id = 1")
        agent_conn.execute("DELETE FROM orders WHERE id = 2")
        branch_rows = agent_conn.execute(
            "SELECT id, total_cents FROM orders ORDER BY id"
        ).fetchall()
        print("Rows seen inside agent branch:", branch_rows)

    # Verify `main` is completely untouched and inspect 3-way diff telemetry.
    with psycopg.connect(DSN, autocommit=True) as main_conn:
        main_rows = main_conn.execute(
            "SELECT id, total_cents FROM orders ORDER BY id"
        ).fetchall()
        diff_rows = main_conn.execute(
            "SELECT * FROM hdb_branch_diff('agent_run_42', 'main')"
        ).fetchall()
        print("Rows untouched on main:", main_rows)
        print("Branch diff entries:", len(diff_rows))

        # Discard (or use `MERGE BRANCH agent_run_42 INTO main` if validated).
        main_conn.execute(f"DROP DATABASE BRANCH {branch}")
        print(f"Discarded branch '{branch}'.")


if __name__ == "__main__":
    main()
