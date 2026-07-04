import type { MySql2Database } from "drizzle-orm/mysql2";
import type { Options } from "amqplib";
import type {
  ConsumerKind,
  ExchangeKind,
  TacticalBindingLevel,
} from "../../shared/primitives";
import type { RabbitMQMessageDto } from "./eventManager.dto";
import { MessageHandlerDto } from "./handler.dto";

export class ExchangeConfigDto {
  constructor(
    public name: string,
    public type?: ExchangeKind,
    public durable?: boolean,
  ) {}
}

export class QueueConfigDto {
  constructor(
    public name: string,
    public routingKey: string,
    public durable?: boolean,
  ) {}
}

export class RetryQueueConfigDto extends QueueConfigDto {
  constructor(
    public override name: string,
    public override routingKey: string,
    public messageTtlMs?: number,
    public override durable?: boolean,
  ) {
    super(name, routingKey, durable);
  }
}

export class ResilientQueueConfigDto {
  constructor(
    public primary: QueueConfigDto,
    public retry: RetryQueueConfigDto,
    public error: QueueConfigDto,
  ) {}
}

export class BindingConfigDto {
  constructor(
    public queue: string,
    public exchange: string,
    public routingKey?: string,
  ) {}
}

export class TacticalBindingConfigDto {
  constructor(
    public queue: string,
    public domain: string,
    public level: TacticalBindingLevel,
    public subdomain?: string,
    public boundedContext?: string,
  ) {}
}

export class RetryConfigDto {
  constructor(
    public immediateAttempts: number,
    public delayedAttempts: number,
    public delayMs: number,
    public prefetch: number,
  ) {}
}

export class ConsumerConfigDto {
  constructor(
    public name: string,
    public kind: ConsumerKind,
    public queue: ResilientQueueConfigDto,
    public handlers: MessageHandlerDto[],
    public prefetch?: number,
  ) {}
}

export class MySqlConnectionConfigDto {
  constructor(
    public host: string,
    public user: string,
    public password: string,
    public database: string,
    public port?: number,
  ) {}
}

export class HonoConfigDto {
  constructor(
    public enabled?: boolean,
    public port?: number,
    public hostname?: string,
  ) {}
}

export class OutboxRelayConfigDto {
  constructor(
    public enabled?: boolean,
    public batchSize?: number,
    public pollingIntervalMs?: number,
  ) {}
}

export class ExchangesConfigDto {
  constructor(
    public integration: ExchangeConfigDto,
    public tactical: ExchangeConfigDto,
    public direct: ExchangeConfigDto,
  ) {}
}

export class AmqpConfigDto {
  constructor(
    public url: string,
    public reconnectDelayMs?: number,
  ) {}
}

export class RbtmqResilienceRuntimeConfigDto {
  constructor(
    public serviceName: string,
    public amqp: AmqpConfigDto,
    public exchanges: ExchangesConfigDto,
    public retry: RetryConfigDto,
    public mysql?: MySqlConnectionConfigDto,
    public db?: MySql2Database<Record<string, never>>,
    public bindings?: BindingConfigDto[],
    public consumers?: ConsumerConfigDto[],
    public outbox?: OutboxRelayConfigDto,
    public hono?: HonoConfigDto,
  ) {}
}

export class EventProcessHandlerConfigDto {
  constructor(
    public processName: string,
    public processFunction: (event: RabbitMQMessageDto) => Promise<void>,
  ) {}
}

export class EventProcessConfigDto {
  constructor(
    public eventType: string,
    public processes: EventProcessHandlerConfigDto[],
  ) {}
}

export class EventResilienceHandlerConfigDto {
  constructor(
    public immediateRetryAttempts: number,
    public delayedRetryAttempts: number,
    public delayInMs: number,
  ) {}
}

export class RbtmqEmailConfigDto {
  constructor(
    public APP_NAME: string,
    public EMAIL: string,
    public EMAIL_AUTH_PASS: string,
    public EMAIL_HOST: string,
    public EMAIL_PORT: number,
    public EMAIL_AUTH_USER: string,
  ) {}
}

export class RbtmqConsumerConfigDto {
  constructor(
    public name: string,
    public kind: ConsumerKind,
    public queue: string,
    public routingKey: string,
    public retryQueue: string,
    public retryRoutingKey: string,
    public deadLetterQueue: string,
    public deadLetterRoutingKey: string,
    public messageTTL: number,
    public processes: EventProcessConfigDto[],
    public prefetch?: number,
    public bindingExchange?: string,
    public bindingRoutingKey?: string,
  ) {}
}

export class RbtmqResilienceConfigDto {
  constructor(
    public rabbitMQConfigConnect: Options.Connect | string,
    public queue: string,
    public routingKey: string,
    public exchange: string,
    public typeExchange: string,
    public prefetch: number,
    public directExchange: string,
    public typeDirectExchange: string,
    public retryQueue: string,
    public retryRoutingKey: string,
    public retryEndpoint: string,
    public deadLetterQueue: string,
    public deadLetterRoutingKey: string,
    public messageTTL: number,
    public eventResilienceHandlerConfig: EventResilienceHandlerConfigDto,
    public eventsToProcess: EventProcessConfigDto[],
    public mysql: MySqlConnectionConfigDto,
    public sequelizeConnection?: unknown,
    public emailConfig?: RbtmqEmailConfigDto,
    public db?: MySql2Database<Record<string, never>>,
    public tacticalExchange?: string,
    public tacticalTypeExchange?: string,
    public bindings?: BindingConfigDto[],
    public tacticalBindings?: TacticalBindingConfigDto[],
    public commands?: RbtmqConsumerConfigDto,
    public tacticalEvents?: RbtmqConsumerConfigDto,
    public additionalConsumers?: RbtmqConsumerConfigDto[],
    public outbox?: OutboxRelayConfigDto,
    public hono?: HonoConfigDto,
  ) {}
}
