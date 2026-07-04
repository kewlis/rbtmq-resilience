import type { JsonObject } from "../../shared/primitives";

export class PublishOptionsDto {
  constructor(
    public messageId?: string,
    public headers?: JsonObject,
  ) {}
}

export class PublishEnvelopeDto {
  constructor(
    public type: string,
    public payload: unknown,
    public routingKey?: string,
    public options?: PublishOptionsDto,
  ) {}
}

export class OutboxInputDto {
  constructor(
    public type: string,
    public body: JsonObject,
    public exchange: string,
    public routingKey: string,
    public headers?: JsonObject,
    public messageId?: string,
  ) {}
}
