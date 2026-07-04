import { RabbitMQMessageDto } from "../domain/dtos/eventManager.dto";
import { RbtmqNaming } from "../shared/naming";
import constants from "../shared/constants";
import { toAmqpUrl, toExchangeKind } from "../shared/utils";
import {
  MessageHandlerDto,
} from "../domain/dtos/handler.dto";
import type {
  BindingConfigDto as BindingConfig,
  ConsumerConfigDto as ConsumerConfig,
  EventProcessConfigDto as EventProcessConfig,
  RbtmqConsumerConfigDto as RbtmqConsumerConfig,
  RbtmqResilienceConfigDto as RbtmqResilienceConfig,
  RbtmqResilienceRuntimeConfigDto as RbtmqResilienceRuntimeConfig,
  TacticalBindingConfigDto as TacticalBindingConfig,
} from "../domain/dtos/config.dto";

export function isServiceConfig(config: RbtmqResilienceConfig | RbtmqResilienceRuntimeConfig): config is RbtmqResilienceConfig {
  return "rabbitMQConfigConnect" in config;
}

export function toRuntimeConfig(config: RbtmqResilienceConfig): RbtmqResilienceRuntimeConfig {
  const integrationExchange = config.exchange;
  const tacticalExchange = config.tacticalExchange ?? `${config.exchange}-tactical`;
  const directExchange = config.directExchange;
  validateExchangeConfig(config, tacticalExchange);
  const consumers = buildConsumers(config);

  return {
    serviceName: config.retryEndpoint,
    amqp: {
      url: toAmqpUrl(config.rabbitMQConfigConnect),
    },
    exchanges: {
      integration: {
        name: config.exchange,
        type: toExchangeKind(config.typeExchange, "fanout"),
      },
      tactical: {
        name: config.tacticalExchange ?? config.exchange,
        type: toExchangeKind(config.tacticalTypeExchange ?? "topic", "topic"),
      },
      direct: {
        name: config.directExchange,
        type: toExchangeKind(config.typeDirectExchange, "direct"),
      },
    },
    bindings: [
      {
        queue: config.queue,
        exchange: integrationExchange,
        routingKey: config.routingKey,
      },
      ...bindingsForConsumer(config.commands, directExchange),
      ...bindingsForConsumer(config.tacticalEvents, tacticalExchange),
      ...bindingsForTactical(config.tacticalBindings, tacticalExchange),
      ...(config.bindings ?? []),
    ],
    retry: {
      immediateAttempts:
        config.eventResilienceHandlerConfig.immediateRetryAttempts,
      delayedAttempts: config.eventResilienceHandlerConfig.delayedRetryAttempts,
      delayMs: config.eventResilienceHandlerConfig.delayInMs,
      prefetch: config.prefetch,
    },
    consumers,
    mysql: config.mysql,
    db: config.db,
    outbox: config.outbox,
    hono: config.hono,
  };
}

function validateExchangeConfig(config: RbtmqResilienceConfig, tacticalExchange: string): void {
  const integrationType = toExchangeKind(config.typeExchange, "fanout");
  const tacticalType = toExchangeKind(config.tacticalTypeExchange ?? "topic", "topic");
  const directType = toExchangeKind(config.typeDirectExchange, "direct");

  assertCompatibleExchange(
    config.exchange,
    integrationType,
    tacticalExchange,
    tacticalType,
  );
  assertCompatibleExchange(
    config.exchange,
    integrationType,
    config.directExchange,
    directType,
  );
  assertCompatibleExchange(
    tacticalExchange,
    tacticalType,
    config.directExchange,
    directType,
  );
}

function assertCompatibleExchange(firstName: string, firstType: string, secondName: string, secondType: string): void {
  if (firstName !== secondName || firstType === secondType) return;

  throw new Error(
    `RabbitMQ exchange "${firstName}" is configured with incompatible types: ` +
      `"${firstType}" and "${secondType}". RabbitMQ does not allow one exchange ` +
      "name to be fanout/topic/direct at the same time. Use different exchange " +
      "names or configure both usages with the same type.",
  );
}

function buildConsumers(config: RbtmqResilienceConfig): ConsumerConfig[] {
  return [
    defaultEventsConsumer(config),
    ...optionalConsumer(config.commands),
    ...optionalConsumer(config.tacticalEvents),
    ...(config.additionalConsumers ?? []).map(toConsumer),
  ];
}

function defaultEventsConsumer(config: RbtmqResilienceConfig): ConsumerConfig {
  return {
    name: config.queue,
    kind: "events",
    queue: {
      primary: {
        name: config.queue,
        routingKey: config.routingKey,
      },
      retry: {
        name: config.retryQueue,
        routingKey: config.retryRoutingKey,
        messageTtlMs: config.messageTTL,
      },
      error: {
        name: config.deadLetterQueue,
        routingKey: config.deadLetterRoutingKey,
      },
    },
    handlers: toMessageHandlers(config.eventsToProcess),
    prefetch: config.prefetch,
  };
}

function optionalConsumer(config?: RbtmqConsumerConfig): ConsumerConfig[] {
  return config ? [toConsumer(config)] : [];
}

function toConsumer(config: RbtmqConsumerConfig): ConsumerConfig {
  return {
    name: config.name,
    kind: config.kind,
    queue: {
      primary: {
        name: config.queue,
        routingKey: config.routingKey,
      },
      retry: {
        name: config.retryQueue,
        routingKey: config.retryRoutingKey,
        messageTtlMs: config.messageTTL,
      },
      error: {
        name: config.deadLetterQueue,
        routingKey: config.deadLetterRoutingKey,
      },
    },
    handlers: toMessageHandlers(config.processes),
    prefetch: config.prefetch,
  };
}

function bindingsForConsumer(config: RbtmqConsumerConfig | undefined, fallbackExchange: string): BindingConfig[] {
  if (!config) return [];

  return [
    {
      queue: config.queue,
      exchange: config.bindingExchange ?? fallbackExchange,
      routingKey: config.bindingRoutingKey ?? config.routingKey,
    },
  ];
}

function bindingsForTactical(configs: TacticalBindingConfig[] | undefined, tacticalExchange: string): BindingConfig[] {
  return (configs ?? []).map((binding) => ({
    queue: binding.queue,
    exchange: tacticalExchange,
    routingKey: tacticalPattern(binding),
  }));
}

function tacticalPattern(binding: TacticalBindingConfig): string {
  if (binding.level === "domain") {
    return RbtmqNaming.tacticalBindingPattern(binding.domain);
  }
  if (binding.level === "subdomain") {
    return RbtmqNaming.tacticalBindingPattern(binding.domain, binding.subdomain);
  }
  return RbtmqNaming.tacticalBindingPattern(
    binding.domain,
    binding.subdomain,
    binding.boundedContext,
  );
}

function toMessageHandlers(eventsToProcess: EventProcessConfig[]): MessageHandlerDto[] {
  return eventsToProcess.flatMap((eventConfig) =>
    eventConfig.processes.map(
      (processConfig) =>
        new MessageHandlerDto(
          eventConfig.eventType,
          processConfig.processName,
          (payload) => payload,
          async (message) => {
            await processConfig.processFunction(
              new RabbitMQMessageDto(
                Buffer.from(JSON.stringify(message.payload)),
                {
                  consumerTag: "",
                  deliveryTag: 0,
                  exchange: "",
                  routingKey: message.routingKey,
                  redelivered: message.redeliveryCount > 0,
                },
                {
                  contentType: constants.CONTENT_TYPE.JSON,
                  contentEncoding: "utf-8",
                  headers: message.headers,
                  deliveryMode: 2,
                  messageId: message.messageId,
                  type: message.type,
                },
              ),
            );
          },
        ),
    ),
  );
}
