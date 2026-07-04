import type { Channel, ConsumeMessage, Options } from "amqplib";
import constants from "../../shared/constants";
import { RabbitMQMessageDto } from "../../domain/dtos/eventManager.dto";
import type { HandlerFailureDto, ParsedMessageDto } from "../../domain/dtos/messageProcessing.dto";
import type {
  ConsumerConfigDto as ConsumerConfig,
  RbtmqResilienceRuntimeConfigDto as RbtmqResilienceRuntimeConfig,
  ResilientQueueConfigDto as ResilientQueueConfig,
} from "../../domain/dtos/config.dto";
import type { PublishEnvelopeDto as PublishEnvelope } from "../../domain/dtos/publish.dto";
import type { ExchangeKind, JsonObject } from "../../shared/primitives";

export class RabbitMQService {
  constructor(
    private readonly config: RbtmqResilienceRuntimeConfig,
    private readonly getChannel: () => Promise<Channel>,
  ) {}

  public async declareTopology(): Promise<void> {
    const channel = await this.getChannel();
    await this.assertExchange(
      this.config.exchanges.integration.name,
      this.config.exchanges.integration.type ?? "fanout",
    );
    await this.assertExchange(
      this.config.exchanges.tactical.name,
      this.config.exchanges.tactical.type ?? "topic",
    );
    await this.assertExchange(
      this.config.exchanges.direct.name,
      this.config.exchanges.direct.type ?? "direct",
    );

    for (const consumer of this.config.consumers ?? []) {
      await this.assertResilientQueue(consumer.queue);
    }

    for (const binding of this.config.bindings ?? []) {
      await channel.bindQueue(
        binding.queue,
        binding.exchange,
        binding.routingKey ?? "",
      );
    }
  }

  public async publishEvent(
    envelope: PublishEnvelope | RabbitMQMessageDto,
  ): Promise<string> {
    if (envelope instanceof RabbitMQMessageDto) {
      return this.publishToExchange(
        this.config.exchanges.integration.name,
        envelope.fields.routingKey,
        {
          type: String(envelope.properties.type),
          payload: JSON.parse(envelope.content.toString("utf8")) as JsonObject,
          routingKey: envelope.fields.routingKey,
          options: {
            messageId: envelope.properties.messageId,
            headers: envelope.properties.headers,
          },
        },
      );
    }

    return this.publishToExchange(
      this.config.exchanges.integration.name,
      envelope.routingKey ?? "",
      envelope,
    );
  }

  public async publishTacticalEvent(envelope: PublishEnvelope): Promise<string> {
    if (!envelope.routingKey) {
      throw new Error("publishTacticalEvent requires a routingKey.");
    }

    return this.publishToExchange(
      this.config.exchanges.tactical.name,
      envelope.routingKey,
      envelope,
    );
  }

  public async sendCommand(envelope: PublishEnvelope): Promise<string> {
    if (!envelope.routingKey) {
      throw new Error("sendCommand requires a routingKey.");
    }

    return this.publishToExchange(
      this.config.exchanges.direct.name,
      envelope.routingKey,
      envelope,
    );
  }

  public async publishRetryMessage(
    consumer: ConsumerConfig,
    original: ConsumeMessage,
    parsed: ParsedMessageDto,
  ): Promise<void> {
    const redeliveryCount = parsed.redeliveryCount + 1;
    await this.publishRaw(
      this.config.exchanges.direct.name,
      consumer.queue.retry.routingKey,
      parsed.type,
      parsed.payload,
      {
        ...parsed.headers,
        [constants.RABBITMQ_HEADERS.TYPE]: parsed.type,
        [constants.RABBITMQ_HEADERS.MESSAGE_ID]: parsed.messageId,
        [constants.RABBITMQ_HEADERS.REDELIVERY_COUNT]: redeliveryCount,
        [constants.RABBITMQ_HEADERS.RETRY_ENDPOINT]: this.config.serviceName,
      },
      parsed.messageId,
      {
        contentType: original.properties.contentType ?? constants.CONTENT_TYPE.JSON,
        expiration: String(redeliveryCount * this.config.retry.delayMs),
      },
    );
  }

  public async publishErrorMessage(
    consumer: ConsumerConfig,
    original: ConsumeMessage,
    parsed: ParsedMessageDto,
    failures: HandlerFailureDto[],
  ): Promise<void> {
    await this.publishRaw(
      this.config.exchanges.direct.name,
      consumer.queue.error.routingKey,
      parsed.type,
      { payload: parsed.payload },
      {
        ...parsed.headers,
        [constants.RABBITMQ_HEADERS.TYPE]: parsed.type,
        [constants.RABBITMQ_HEADERS.MESSAGE_ID]: parsed.messageId,
        [constants.RABBITMQ_HEADERS.EXCEPTION_DETAILS]: failures,
        [constants.RABBITMQ_HEADERS.ENDPOINT]: {
          name: this.config.serviceName,
          delivery_metadata: {
            exchange: original.fields.exchange,
            routing_key: original.fields.routingKey,
            message_type: parsed.type,
          },
        },
      },
      parsed.messageId,
    );
  }

  public async publishRaw(
    exchange: string,
    routingKey: string,
    type: string,
    payload: unknown,
    headers: JsonObject,
    messageId: string = crypto.randomUUID(),
    options: Options.Publish = {},
  ): Promise<string> {
    const channel = await this.getChannel();
    const body = Buffer.from(JSON.stringify(payload));
    const published = channel.publish(exchange, routingKey, body, {
      persistent: true,
      contentType: constants.CONTENT_TYPE.JSON,
      ...options,
      type,
      messageId,
      appId: this.config.serviceName,
      headers: {
        ...headers,
        [constants.RABBITMQ_HEADERS.TYPE]: type,
        [constants.RABBITMQ_HEADERS.MESSAGE_ID]: messageId,
      },
    });

    if (!published) {
      await new Promise<void>((resolve) => channel.once("drain", resolve));
    }

    return messageId;
  }

  private async publishToExchange(
    exchange: string,
    routingKey: string,
    envelope: PublishEnvelope,
  ): Promise<string> {
    return this.publishRaw(
      exchange,
      routingKey,
      envelope.type,
      envelope.payload,
      envelope.options?.headers ?? {},
      envelope.options?.messageId,
    );
  }

  private async assertExchange(name: string, type: ExchangeKind): Promise<void> {
    const channel = await this.getChannel();
    try {
      await channel.assertExchange(name, type, { durable: true });
    } catch (error) {
      throw new Error(
        `RabbitMQ exchange "${name}" could not be declared as "${type}". ` +
          "If it already exists in the broker with another type, RabbitMQ will " +
          "reject the declaration. Use a different exchange name, match the " +
          "existing exchange type, or delete/recreate the exchange in RabbitMQ.",
        { cause: error },
      );
    }
  }

  private async assertResilientQueue(queue: ResilientQueueConfig): Promise<void> {
    const channel = await this.getChannel();

    await channel.assertQueue(queue.error.name, {
      durable: queue.error.durable ?? true,
    });

    await channel.assertQueue(queue.primary.name, {
      durable: queue.primary.durable ?? true,
      deadLetterExchange: this.config.exchanges.direct.name,
      deadLetterRoutingKey: queue.retry.routingKey,
    });

    await channel.assertQueue(queue.retry.name, {
      durable: queue.retry.durable ?? true,
      messageTtl: queue.retry.messageTtlMs ?? this.config.retry.delayMs,
      deadLetterExchange: this.config.exchanges.direct.name,
      deadLetterRoutingKey: queue.primary.routingKey,
    });

    await channel.bindQueue(
      queue.primary.name,
      this.config.exchanges.direct.name,
      queue.primary.routingKey,
    );
    await channel.bindQueue(
      queue.retry.name,
      this.config.exchanges.direct.name,
      queue.retry.routingKey,
    );
    await channel.bindQueue(
      queue.error.name,
      this.config.exchanges.direct.name,
      queue.error.routingKey,
    );
  }
}
