export class ResilienceMetricsDto {
  constructor(
    public consumed = 0,
    public handled = 0,
    public retried = 0,
    public failed = 0,
    public discarded = 0,
    public outboxDispatched = 0,
  ) {}
}

export class FailedMessageDto {
  constructor(
    public messageId: string,
    public type: string,
    public routingKey: string,
    public consumerName: string,
    public failedAt: string,
    public failures: unknown[],
  ) {}
}
