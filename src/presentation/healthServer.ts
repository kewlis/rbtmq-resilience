import { serve, type ServerType } from "@hono/node-server";
import { Hono } from "hono";
import constants from "../shared/constants";
import type { HonoConfigDto as HonoConfig } from "../domain/dtos/config.dto";
import type { FailedMessageDto, ResilienceMetricsDto } from "../domain/dtos/metrics.dto";

export class HealthServer {
  private server?: ServerType;

  constructor(
    private readonly config: HonoConfig | undefined,
    private readonly isReady: () => Promise<boolean>,
    private readonly getMetrics: () => ResilienceMetricsDto,
    private readonly getFailedMessages: () => FailedMessageDto[],
  ) {}

  public start(): void {
    if (this.config?.enabled === false || this.server) return;

    const app = new Hono();
    app.get("/health", (context) => context.json({ status: "ok" }));
    app.get("/ready", async (context) => {
      const ready = await this.isReady();
      return context.json({ status: ready ? "ready" : "not_ready" }, ready ? 200 : 503);
    });
    app.get("/metrics/resilience", (context) => context.json(this.getMetrics()));
    app.get("/metrics/resilience/failed", (context) =>
      context.json(this.getFailedMessages()),
    );

    this.server = serve({
      fetch: app.fetch,
      hostname: this.config?.hostname,
      port: this.config?.port ?? constants.DEFAULTS.HONO_PORT,
    });
  }

  public close(): void {
    this.server?.close();
    this.server = undefined;
  }
}
