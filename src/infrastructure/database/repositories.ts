import { and, asc, eq, isNull } from "drizzle-orm";
import type { MySql2Database } from "drizzle-orm/mysql2";
import { inbox, outbox, type OutboxRow } from "./schema";
import type { JsonObject } from "../../shared/primitives";
import type { OutboxInputDto as OutboxInput } from "../../domain/dtos/publish.dto";

export type ResilienceDatabase = MySql2Database<Record<string, never>>;

export class InboxRepository {
  constructor(private readonly db: ResilienceDatabase) { }

  async hasProcessed(messageId: string, handlerName: string): Promise<boolean> {
    const rows = await this.db
      .select({ id: inbox.id })
      .from(inbox)
      .where(
        and(eq(inbox.messageId, messageId), eq(inbox.handlerName, handlerName)),
      )
      .limit(1);

    return rows.length > 0;
  }

  async markProcessed(messageId: string, handlerName: string, payload: JsonObject): Promise<void> {
    await this.db
      .insert(inbox)
      .values({ messageId, handlerName, payload })
      .onDuplicateKeyUpdate({
        set: { payload },
      });
  }
}

export class OutboxRepository {
  constructor(private readonly db: ResilienceDatabase) { }

  async save(input: OutboxInput): Promise<string> {
    const messageId: string = input.messageId ?? crypto.randomUUID();
    const headers = {
      ...input.headers,
      type: input.type,
      message_id: messageId,
      content_type: "application/json",
      "x-exchange": input.exchange,
      "x-routing-key": input.routingKey,
    };

    await this.db.insert(outbox).values({
      messageId,
      type: input.type,
      headers,
      body: input.body,
      exchange: input.exchange,
      routingKey: input.routingKey,
    });

    return messageId;
  }

  async findPending(limit: number): Promise<OutboxRow[]> {
    return this.db
      .select()
      .from(outbox)
      .where(isNull(outbox.sentAt))
      .orderBy(asc(outbox.createdAt))
      .limit(limit);
  }

  async markAsSent(messageId: string): Promise<void> {
    await this.db
      .update(outbox)
      .set({ sentAt: new Date() })
      .where(eq(outbox.messageId, messageId));
  }
}
