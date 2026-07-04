import { QueueNamePartsDto, QueueNamesDto } from "../domain/dtos/naming.dto";

export class RbtmqNaming {
  public static queueNames(parts: QueueNamePartsDto): QueueNamesDto {
    const queue = this.queue(parts);
    const retryQueue = this.retryQueue(parts);

    return new QueueNamesDto(queue, queue, retryQueue, retryQueue);
  }

  public static queue(parts: QueueNamePartsDto): string {
    return this.join([
      parts.domain,
      parts.subdomain,
      parts.boundedContext,
      parts.messageType,
    ]);
  }

  public static retryQueue(parts: QueueNamePartsDto): string {
    return `${this.queue(parts)}-retry`;
  }

  public static tacticalRoutingKey(parts: QueueNamePartsDto): string {
    return this.queue(parts);
  }

  public static tacticalBindingPattern(
    domain: string,
    subdomain?: string,
    boundedContext?: string,
  ): string {
    return `${this.join([domain, subdomain, boundedContext])}.#`;
  }

  private static join(parts: Array<string | undefined>): string {
    return parts.filter((part) => part && part.trim().length > 0).join(".");
  }
}
