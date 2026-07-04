import { drizzle } from "drizzle-orm/mysql2";
import { sql } from "drizzle-orm";
import mysql from "mysql2/promise";
import { mysqlMigration } from "./migrations";
import type {
  MySqlConnectionConfigDto as MySqlConnectionConfig,
  RbtmqResilienceRuntimeConfigDto as RbtmqResilienceRuntimeConfig,
} from "../../domain/dtos/config.dto";
import type { ResilienceDatabase } from "./repositories";

export class DatabaseService {
  private mysqlPool?: mysql.Pool;
  private db?: ResilienceDatabase;

  constructor(private readonly config: RbtmqResilienceRuntimeConfig) {}

  public async init(): Promise<ResilienceDatabase> {
    if (this.db) return this.db;

    if (this.config.db) {
      this.db = this.config.db;
      await this.ensureSchema(this.db);
      return this.db;
    }

    if (!this.config.mysql) {
      throw new Error("rbtmq-resilience requires config.mysql or config.db.");
    }

    this.mysqlPool = this.createPool(this.config.mysql);
    this.db = drizzle(this.mysqlPool);
    await this.ensureSchema(this.db);

    return this.db;
  }

  public async close(): Promise<void> {
    await this.mysqlPool?.end();
  }

  private createPool(config: MySqlConnectionConfig): mysql.Pool {
    return mysql.createPool({
      host: config.host,
      port: config.port ?? 3306,
      user: config.user,
      password: config.password,
      database: config.database,
    });
  }

  private async ensureSchema(db: ResilienceDatabase): Promise<void> {
    const statements = mysqlMigration
      .split(";")
      .map((statement) => statement.trim())
      .filter((statement) => statement.length > 0);

    for (const statement of statements) {
      await db.execute(sql.raw(statement));
    }
  }
}
