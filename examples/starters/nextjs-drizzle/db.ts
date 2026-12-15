import { drizzle } from "drizzle-orm/node-postgres";
import { eq } from "drizzle-orm";
import pg from "pg";
import * as schema from "./schema";

const pool = new pg.Pool({
  connectionString:
    process.env.DATABASE_URL ??
    "postgresql://postgres:change-me@127.0.0.1:5432/heliosdb",
});

export const db = drizzle(pool, { schema });

async function main() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS tasks (
      id SERIAL PRIMARY KEY,
      title TEXT NOT NULL,
      done BOOLEAN NOT NULL DEFAULT FALSE,
      created_at TIMESTAMP DEFAULT NOW() NOT NULL
    );
  `);

  const [created] = await db
    .insert(schema.tasks)
    .values({ title: "Ship single-binary database" })
    .returning();
  console.log("Inserted:", created);

  const openTasks = await db
    .select()
    .from(schema.tasks)
    .where(eq(schema.tasks.done, false));
  console.log("Open tasks:", openTasks);

  await pool.end();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
