import { Pool } from "pg";
import pino from "pino";

export type DbConfig = {
  host: string;
  port: number;
  database: string;
  user: string;
  password: string;
  poolMax: number;
};

export function createPool(cfg: DbConfig, logger: pino.Logger) {
  const pool = new Pool({
    host: cfg.host,
    port: cfg.port,
    database: cfg.database,
    user: cfg.user,
    password: cfg.password,
    max: cfg.poolMax,
    statement_timeout: 10_000,
    query_timeout: 10_000,
    idle_in_transaction_session_timeout: 10_000
  });

  pool.on("error", (err) => {
    logger.error({ err }, "postgres_pool_error");
  });

  return pool;
}
