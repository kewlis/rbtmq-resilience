import type { Options } from "amqplib";
import type { ExchangeKind, JsonObject } from "./primitives";
import { HandlerFailureDto } from "../domain/dtos/messageProcessing.dto";

export function normalizeHeaders(headers: unknown): JsonObject {
  return headers && typeof headers === "object" ? { ...(headers as JsonObject) } : {};
}

export function stringHeader(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (typeof value === "number") return String(value);
  if (Buffer.isBuffer(value)) return value.toString("utf8");
  return undefined;
}

export function numberHeader(value: unknown): number {
  const parsed = Number(stringHeader(value) ?? value ?? 0);
  return Number.isFinite(parsed) ? parsed : 0;
}

export function toHandlerFailure(handlerName: string, error: unknown): HandlerFailureDto {
  const exception = error instanceof Error ? error : new Error(String(error));
  return new HandlerFailureDto(
    handlerName,
    exception.name,
    exception.message,
    new Date().toISOString(),
    exception.stack,
  );
}

export function toAmqpUrl(connect: Options.Connect | string): string {
  if (typeof connect === "string") return connect;

  const protocol = String(connect.protocol ?? "amqp").replace(/:$/, "");
  const username = encodeURIComponent(connect.username ?? "guest");
  const password = encodeURIComponent(connect.password ?? "guest");
  const hostname = connect.hostname ?? "localhost";
  const port = connect.port ?? 5672;
  const vhost = encodeURIComponent(connect.vhost ?? "/");

  return `${protocol}://${username}:${password}@${hostname}:${port}/${vhost}`;
}

export function toExchangeKind(value: string, fallback: ExchangeKind): ExchangeKind {
  return value === "fanout" || value === "topic" || value === "direct"
    ? value
    : fallback;
}

export async function sleep(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}
