import {
  index,
  int,
  json,
  mysqlTable,
  timestamp,
  uniqueIndex,
  varchar,
} from "drizzle-orm/mysql-core";

export const inbox = mysqlTable(
  "inbox",
  {
    id: int("id").autoincrement().primaryKey(),
    messageId: varchar("message_id", { length: 191 }).notNull(),
    handlerName: varchar("handler_name", { length: 191 }).notNull(),
    payload: json("payload").notNull(),
    processedAt: timestamp("processed_at").defaultNow(),
  },
  (table) => [
    index("idx_inbox_message_id").on(table.messageId),
    uniqueIndex("uq_inbox_message_handler").on(
      table.messageId,
      table.handlerName,
    ),
  ],
);

export const outbox = mysqlTable(
  "outbox",
  {
    id: int("id").autoincrement().primaryKey(),
    messageId: varchar("message_id", { length: 191 }).notNull(),
    type: varchar("type", { length: 191 }).notNull(),
    headers: json("headers").notNull(),
    body: json("body").notNull(),
    exchange: varchar("exchange", { length: 191 }).notNull(),
    routingKey: varchar("routing_key", { length: 191 }).notNull(),
    sentAt: timestamp("sent_at"),
    createdAt: timestamp("created_at").defaultNow(),
  },
  (table) => [
    uniqueIndex("uq_outbox_message_id").on(table.messageId),
    index("idx_outbox_pending").on(table.sentAt, table.createdAt),
  ],
);

export type InboxRow = typeof inbox.$inferSelect;
export type OutboxRow = typeof outbox.$inferSelect;
export type NewOutboxRow = typeof outbox.$inferInsert;
