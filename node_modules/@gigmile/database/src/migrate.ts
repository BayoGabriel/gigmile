import "dotenv/config";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { Pool } from "pg";

type Direction = "up" | "down";

async function sleep(ms: number) {
  await new Promise((r) => setTimeout(r, ms));
}

function required(name: string) {
  const v = process.env[name];
  if (!v) throw new Error(`Missing env ${name}`);
  return v;
}

function createPool() {
  return new Pool({
    host: required("POSTGRES_HOST"),
    port: Number(required("POSTGRES_PORT")),
    database: required("POSTGRES_DB"),
    user: required("POSTGRES_USER"),
    password: required("POSTGRES_PASSWORD"),
  });
}

async function waitForPostgres(pool: Pool) {
  const maxAttempts = 30;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      await pool.query("SELECT 1");
      return;
    } catch (e) {
      const backoff = Math.min(2000, 100 * attempt);
      await sleep(backoff);
      if (attempt === maxAttempts) throw e;
    }
  }
}

async function ensureMigrationsTable(pool: Pool) {
  await pool.query(
    "CREATE TABLE IF NOT EXISTS schema_migrations(id text primary key, applied_at timestamptz not null default now())",
  );
}

async function applied(pool: Pool): Promise<Set<string>> {
  const res = await pool.query("SELECT id FROM schema_migrations");
  return new Set(res.rows.map((r) => String(r.id)));
}

function migrationIds(dir: string) {
  return readdirSync(dir)
    .filter((f) => f.endsWith(".up.sql"))
    .map((f) => f.replace(".up.sql", ""))
    .sort();
}

async function runOne(
  pool: Pool,
  dir: string,
  id: string,
  direction: Direction,
) {
  const sqlPath = join(dir, `${id}.${direction}.sql`);
  const sql = readFileSync(sqlPath, "utf8");
  await pool.query("BEGIN");
  try {
    await pool.query(sql);
    if (direction === "up") {
      await pool.query(
        "INSERT INTO schema_migrations(id) VALUES($1) ON CONFLICT DO NOTHING",
        [id],
      );
    } else {
      await pool.query("DELETE FROM schema_migrations WHERE id = $1", [id]);
    }
    await pool.query("COMMIT");
  } catch (e) {
    await pool.query("ROLLBACK");
    throw e;
  }
}

async function main() {
  const direction = process.argv[2] as Direction | undefined;
  if (direction !== "up" && direction !== "down")
    throw new Error("Usage: migrate up|down");

  const pool = createPool();
  await waitForPostgres(pool);
  const dir = join(__dirname, "..", "migrations");

  await ensureMigrationsTable(pool);
  const done = await applied(pool);
  const ids = migrationIds(dir);

  if (direction === "up") {
    for (const id of ids) {
      if (done.has(id)) continue;
      await runOne(pool, dir, id, "up");
    }
  } else {
    const appliedIds = ids.filter((id) => done.has(id)).reverse();
    for (const id of appliedIds) {
      await runOne(pool, dir, id, "down");
    }
  }

  await pool.end();
}

main().catch((e) => {
  process.stderr.write(String(e?.stack || e));
  process.exit(1);
});
