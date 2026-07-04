export class QueueNamePartsDto {
  constructor(
    public domain: string,
    public subdomain?: string,
    public boundedContext?: string,
    public messageType?: string,
  ) {}
}

export class QueueNamesDto {
  constructor(
    public queue: string,
    public routingKey: string,
    public retryQueue: string,
    public retryRoutingKey: string,
  ) {}
}