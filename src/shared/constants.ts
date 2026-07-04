export default {
  EXCHANGE: {
    FANOUT: "fanout",
    TOPIC: "topic",
    DIRECT: "direct",
  },
  CONSUMER: {
    EVENTS: "events",
    TACTICAL_EVENTS: "tacticalEvents",
    COMMANDS: "commands",
  },
  RABBITMQ_HEADERS: {
    MESSAGE_ID: "message_id",
    TYPE: "type",
    REDELIVERY_COUNT: "redelivery_count",
    RETRY_ENDPOINT: "retry_endpoint",
    EXCEPTION_DETAILS: "exception_details",
    ENDPOINT: "endpoint",
  },
  CONTENT_TYPE: {
    JSON: "application/json",
  },
  DEFAULTS: {
    RECONNECT_DELAY_MS: 5000,
    HONO_PORT: 3001,
    OUTBOX_BATCH_SIZE: 100,
    OUTBOX_POLLING_INTERVAL_MS: 5000,
  },
};
