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
export declare function createPool(cfg: DbConfig, logger: pino.Logger): Pool;
