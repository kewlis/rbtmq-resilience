import type { JsonObject } from "../../shared/primitives";

export class ParsedMessageDto {
  constructor(
    public messageId: string,
    public type: string,
    public payload: JsonObject,
    public headers: JsonObject,
    public routingKey: string,
    public redeliveryCount: number,
  ) {}
}

export class HandlerFailureDto {
  constructor(
    public handler_name: string,
    public exception_type: string,
    public message: string,
    public failed_at: string,
    public stack_trace?: string,
  ) {}
}
