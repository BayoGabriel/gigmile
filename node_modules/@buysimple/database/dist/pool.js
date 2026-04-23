"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.createPool = createPool;
const pg_1 = require("pg");
function createPool(cfg, logger) {
    const pool = new pg_1.Pool({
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
