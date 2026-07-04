import type { JsonObject } from "../../shared/primitives";

export class HandlerMessageDto<TPayload = unknown> {
  constructor(
    public messageId: string,
    public type: string,
    public payload: TPayload,
    public headers: JsonObject,
    public routingKey: string,
    public redeliveryCount: number,
  ) {}
}

export class HandlerContextDto {
  constructor(
    public serviceName: string,
    public consumerName: string,
  ) {}
}

export class MessageHandlerDto<TPayload = unknown> {
  constructor(
    public messageType: string,
    public handlerName: string,
    public validate: (payload: unknown) => TPayload | Promise<TPayload>,
    public handle: (message: HandlerMessageDto<TPayload>, context: HandlerContextDto) => Promise<void>,
  ) {}
}
