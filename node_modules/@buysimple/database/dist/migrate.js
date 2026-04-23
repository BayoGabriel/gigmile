"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
require("dotenv/config");
const node_fs_1 = require("node:fs");
const node_path_1 = require("node:path");
const pg_1 = require("pg");
async function sleep(ms) {
    await new Promise((r) => setTimeout(r, ms));
}
function required(name) {
    const v = process.env[name];
    if (!v)
        throw new Error(`Missing env ${name}`);
    return v;
}
function createPool() {
    return new pg_1.Pool({
        host: required("POSTGRES_HOST"),
        port: Number(required("POSTGRES_PORT")),
        database: required("POSTGRES_DB"),
        user: required("POSTGRES_USER"),
        password: required("POSTGRES_PASSWORD"),
    });
}
async function waitForPostgres(pool) {
    const maxAttempts = 30;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        try {
            await pool.query("SELECT 1");
            return;
        }
        catch (e) {
            const backoff = Math.min(2000, 100 * attempt);
            await sleep(backoff);
            if (attempt === maxAttempts)
                throw e;
        }
    }
}
async function ensureMigrationsTable(pool) {
    await pool.query("CREATE TABLE IF NOT EXISTS schema_migrations(id text primary key, applied_at timestamptz not null default now())");
}
async function applied(pool) {
    const res = await pool.query("SELECT id FROM schema_migrations");
    return new Set(res.rows.map((r) => String(r.id)));
}
function migrationIds(dir) {
    return (0, node_fs_1.readdirSync)(dir)
        .filter((f) => f.endsWith(".up.sql"))
        .map((f) => f.replace(".up.sql", ""))
        .sort();
}
async function runOne(pool, dir, id, direction) {
    const sqlPath = (0, node_path_1.join)(dir, `${id}.${direction}.sql`);
    const sql = (0, node_fs_1.readFileSync)(sqlPath, "utf8");
    await pool.query("BEGIN");
    try {
        await pool.query(sql);
        if (direction === "up") {
            await pool.query("INSERT INTO schema_migrations(id) VALUES($1) ON CONFLICT DO NOTHING", [id]);
        }
        else {
            await pool.query("DELETE FROM schema_migrations WHERE id = $1", [id]);
        }
        await pool.query("COMMIT");
    }
    catch (e) {
        await pool.query("ROLLBACK");
        throw e;
    }
}
async function main() {
    const direction = process.argv[2];
    if (direction !== "up" && direction !== "down")
        throw new Error("Usage: migrate up|down");
    const pool = createPool();
    await waitForPostgres(pool);
    const dir = (0, node_path_1.join)(__dirname, "..", "migrations");
    await ensureMigrationsTable(pool);
    const done = await applied(pool);
    const ids = migrationIds(dir);
    if (direction === "up") {
        for (const id of ids) {
            if (done.has(id))
                continue;
            await runOne(pool, dir, id, "up");
        }
    }
    else {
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
