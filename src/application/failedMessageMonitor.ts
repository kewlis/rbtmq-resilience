import { FailedMessageDto } from "../domain/dtos/metrics.dto";
import type { HandlerFailureDto, ParsedMessageDto } from "../domain/dtos/messageProcessing.dto";

export class FailedMessageMonitor {
  private readonly messages: FailedMessageDto[] = [];

  constructor(private readonly maxMessages = 100) {}

  public record(parsed: ParsedMessageDto, consumerName: string, failures: HandlerFailureDto[]): void {
    this.messages.unshift(
      new FailedMessageDto(
        parsed.messageId,
        parsed.type,
        parsed.routingKey,
        consumerName,
        new Date().toISOString(),
        failures,
      ),
    );

    if (this.messages.length > this.maxMessages) {
      this.messages.length = this.maxMessages;
    }
  }

  public list(): FailedMessageDto[] {
    return [...this.messages];
  }
}
