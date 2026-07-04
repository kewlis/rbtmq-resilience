import amqp, {
  type Channel,
  type ChannelModel,
  type ConsumeMessage,
} from "amqplib";
import { FailedMessageMonitor } from "./failedMessageMonitor";
import { isServiceConfig, toRuntimeConfig } from "./configMapper";
import constants from "../shared/constants";
import { ParsedMessageDto, HandlerFailureDto } from "../domain/dtos/messageProcessing.dto";
import { RabbitMQMessageDto } from "../domain/dtos/eventManager.dto";
import { DatabaseService } from "../infrastructure/database/database.service";
import { RabbitMQService } from "../infrastructure/rabbitmq/rabbitmq.service";
import { HealthServer } from "../presentation/healthServer";
import {
  InboxRepository,
  OutboxRepository,
  type ResilienceDatabase,
} from "../infrastructure/database/repositories";
import type {
  ConsumerConfigDto as ConsumerConfig,
  RbtmqResilienceConfigDto as RbtmqResilienceConfig,
  RbtmqResilienceRuntimeConfigDto as RbtmqResilienceRuntimeConfig,
} from "../domain/dtos/config.dto";
import {
  HandlerContextDto,
  HandlerMessageDto,
} from "../domain/dtos/handler.dto";
import { ResilienceMetricsDto } from "../domain/dtos/metrics.dto";
import type {
  OutboxInputDto as OutboxInput,
  PublishEnvelopeDto as PublishEnvelope,
} from "../domain/dtos/publish.dto";
import type { JsonObject } from "../shared/primitives";
import {
  normalizeHeaders,
  numberHeader,
  sleep,
  stringHeader,
  toHandlerFailure,
} from "../shared/utils";

export class RabbitMQResilience {
  private connection?: ChannelModel;
  private channel?: Channel;
  private db?: ResilienceDatabase;
  private inboxRepository?: InboxRepository;
  private outboxRepository?: OutboxRepository;
  private readonly databaseService: DatabaseService;
  private readonly rabbitMQService: RabbitMQService;
  private readonly healthServer: HealthServer;
  private readonly failedMessageMonitor = new FailedMessageMonitor();
  private outboxRelayTimer?: ReturnType<typeof setInterval>;
  private readonly metrics = new ResilienceMetricsDto();

  private readonly config: RbtmqResilienceRuntimeConfig;

  constructor(config: RbtmqResilienceConfig | RbtmqResilienceRuntimeConfig) {
    this.config = isServiceConfig(config)
      ? toRuntimeConfig(config)
      : config;
    this.databaseService = new DatabaseService(this.config);
    this.rabbitMQService = new RabbitMQService(this.config, () =>
      this.ensureChannel(),
    );
    this.healthServer = new HealthServer(
      this.config.hono,
      () => this.isReady(),
      () => this.getMetrics(),
      () => this.failedMessageMonitor.list(),
    );
  }

  public static initialize(config: RbtmqResilienceConfig | RbtmqResilienceRuntimeConfig): RabbitMQResilience {
    return new RabbitMQResilience(config);
  }

  public async init(): Promise<void> {
    await this.start();
  }

  public async start(): Promise<void> {
    await this.ensureDatabase();
    await this.ensureChannel();
    await this.rabbitMQService.declareTopology();
    await this.startConsumers();
    this.startOutboxRelay();
    this.startHono();
  }

  public async stop(): Promise<void> {
    if (this.outboxRelayTimer) {
      clearInterval(this.outboxRelayTimer);
      this.outboxRelayTimer = undefined;
    }
    this.healthServer.close();
    await this.channel?.close();
    await this.connection?.close();
    await this.databaseService.close();
    this.channel = undefined;
    this.connection = undefined;
  }

  public async declareTopology(): Promise<void> {
    await this.rabbitMQService.declareTopology();
  }

  public async publishEvent(envelope: PublishEnvelope | RabbitMQMessageDto): Promise<string> {
    return this.rabbitMQService.publishEvent(envelope);
  }

  public async publishTacticalEvent(envelope: PublishEnvelope): Promise<string> {
    return this.rabbitMQService.publishTacticalEvent(envelope);
  }

  public async sendCommand(envelope: PublishEnvelope): Promise<string> {
    return this.rabbitMQService.sendCommand(envelope);
  }

  public async saveOutboxMessage(input: OutboxInput): Promise<string> {
    return this.requireOutboxRepository().save(input);
  }

  public async dispatchOutbox(batchSize = constants.DEFAULTS.OUTBOX_BATCH_SIZE): Promise<number> {
    const repository = this.requireOutboxRepository();
    const pending = await repository.findPending(batchSize);
    let dispatched = 0;

    for (const message of pending) {
      try {
        await this.rabbitMQService.publishRaw(
          message.exchange,
          message.routingKey,
          message.type,
          message.body,
          message.headers as JsonObject,
          message.messageId,
        );
        await repository.markAsSent(message.messageId);
        dispatched += 1;
        this.metrics.outboxDispatched += 1;
      } catch {
        // Keep the row pending so the next relay tick can retry it.
      }
    }

    return dispatched;
  }

  public getMetrics(): ResilienceMetricsDto {
    return new ResilienceMetricsDto(
      this.metrics.consumed,
      this.metrics.handled,
      this.metrics.retried,
      this.metrics.failed,
      this.metrics.discarded,
      this.metrics.outboxDispatched,
    );
  }

  public async isReady(): Promise<boolean> {
    try {
      await this.ensureChannel();
      await this.ensureDatabase();
      return true;
    } catch {
      return false;
    }
  }

  private async ensureDatabase(): Promise<ResilienceDatabase | undefined> {
    if (this.db) return this.db;

    this.db = await this.databaseService.init();
    this.inboxRepository = new InboxRepository(this.db);
    this.outboxRepository = new OutboxRepository(this.db);

    return this.db;
  }

  private async ensureChannel(): Promise<Channel> {
    if (this.channel) return this.channel;

    const reconnectDelayMs =
      this.config.amqp.reconnectDelayMs ?? constants.DEFAULTS.RECONNECT_DELAY_MS;

    while (!this.channel) {
      try {
        this.connection = await amqp.connect(this.config.amqp.url);
        this.channel = await this.connection.createChannel();
        this.channel.on("error", () => {
          this.channel = undefined;
        });
        this.channel.on("close", () => {
          this.channel = undefined;
        });
      } catch {
        await sleep(reconnectDelayMs);
      }
    }

    return this.channel;
  }

  private async startConsumers(): Promise<void> {
    for (const consumer of this.config.consumers ?? []) {
      await this.startConsumer(consumer);
    }
  }

  private async startConsumer(consumer: ConsumerConfig): Promise<void> {
    const channel = await this.ensureChannel();
    await channel.prefetch(consumer.prefetch ?? this.config.retry.prefetch);
    await channel.consume(consumer.queue.primary.name, async (message) => {
      if (!message) return;
      await this.processMessage(consumer, message);
    });
  }

  private async processMessage(consumer: ConsumerConfig, message: ConsumeMessage): Promise<void> {
    const channel = await this.ensureChannel();
    this.metrics.consumed += 1;

    try {
      const parsed = this.parseMessage(message);
      if (!parsed) {
        channel.ack(message);
        this.metrics.discarded += 1;
        return;
      }

      const handlers = consumer.handlers.filter(
        (handler) => handler.messageType === parsed.type,
      );

      if (handlers.length === 0) {
        channel.ack(message);
        this.metrics.discarded += 1;
        return;
      }

      const failures: HandlerFailureDto[] = [];
      let permanentFailure = false;

      for (const handler of handlers) {
        const alreadyProcessed = await this.inboxRepository?.hasProcessed(
          parsed.messageId,
          handler.handlerName,
        );
        if (alreadyProcessed) continue;

        let validatedPayload: unknown;
        try {
          validatedPayload = await handler.validate(parsed.payload);
        } catch (error) {
          permanentFailure = true;
          failures.push(toHandlerFailure(handler.handlerName, error));
          continue;
        }

        const context = new HandlerContextDto(this.config.serviceName, consumer.name);
        const handlerMessage = new HandlerMessageDto(
          parsed.messageId,
          parsed.type,
          validatedPayload,
          parsed.headers,
          parsed.routingKey,
          parsed.redeliveryCount,
        );

        const error = await this.runWithImmediateRetries(() =>
          handler.handle(handlerMessage, context),
        );

        if (error) {
          failures.push(toHandlerFailure(handler.handlerName, error));
          continue;
        }

        await this.inboxRepository?.markProcessed(
          parsed.messageId,
          handler.handlerName,
          parsed.payload,
        );
        this.metrics.handled += 1;
      }

      if (failures.length === 0) {
        channel.ack(message);
        return;
      }

      const shouldError =
        permanentFailure ||
        parsed.redeliveryCount >= this.config.retry.delayedAttempts;

      if (shouldError) {
        this.failedMessageMonitor.record(parsed, consumer.name, failures);
        await this.rabbitMQService.publishErrorMessage(
          consumer,
          message,
          parsed,
          failures,
        );
        this.metrics.failed += 1;
      } else {
        await this.rabbitMQService.publishRetryMessage(consumer, message, parsed);
        this.metrics.retried += 1;
      }

      channel.ack(message);
    } catch {
      channel.nack(message, false, true);
    }
  }

  private parseMessage(message: ConsumeMessage): ParsedMessageDto | undefined {
    const headers = normalizeHeaders(message.properties.headers);
    const messageId =
      message.properties.messageId ??
      stringHeader(headers[constants.RABBITMQ_HEADERS.MESSAGE_ID]);
    const type =
      message.properties.type ??
      stringHeader(headers[constants.RABBITMQ_HEADERS.TYPE]);

    if (!messageId || !type) return undefined;

    const retryEndpoint =
      stringHeader(headers[constants.RABBITMQ_HEADERS.RETRY_ENDPOINT]) ??
      message.properties.appId;
    const redeliveryCount = numberHeader(
      headers[constants.RABBITMQ_HEADERS.REDELIVERY_COUNT],
    );
    if (
      redeliveryCount > 0 &&
      retryEndpoint &&
      retryEndpoint !== this.config.serviceName
    ) {
      return undefined;
    }

    return new ParsedMessageDto(
      messageId,
      type,
      JSON.parse(message.content.toString("utf8")) as JsonObject,
      headers,
      message.fields.routingKey,
      redeliveryCount,
    );
  }

  private async runWithImmediateRetries(action: () => Promise<void>): Promise<unknown | undefined> {
    let lastError: unknown;
    for (let attempt = 0; attempt < this.config.retry.immediateAttempts; attempt += 1) {
      try {
        await action();
        return undefined;
      } catch (error) {
        lastError = error;
      }
    }
    return lastError;
  }

  private requireOutboxRepository(): OutboxRepository {
    if (!this.outboxRepository) {
      throw new Error("Outbox requires config.mysql or config.db.");
    }
    return this.outboxRepository;
  }

  private startOutboxRelay(): void {
    if (this.config.outbox?.enabled === false || this.outboxRelayTimer) return;
    if (!this.outboxRepository) return;

    const batchSize =
      this.config.outbox?.batchSize ?? constants.DEFAULTS.OUTBOX_BATCH_SIZE;
    const intervalMs =
      this.config.outbox?.pollingIntervalMs ??
      constants.DEFAULTS.OUTBOX_POLLING_INTERVAL_MS;

    this.outboxRelayTimer = setInterval(() => {
      void this.dispatchOutbox(batchSize);
    }, intervalMs);
  }

  private startHono(): void {
    this.healthServer.start();
  }
}

export function createRabbitMqResilience(config: RbtmqResilienceConfig | RbtmqResilienceRuntimeConfig): RabbitMQResilience {
  return new RabbitMQResilience(config);
}

export const RabbitMqResilience = RabbitMQResilience;
