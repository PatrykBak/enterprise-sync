import { ConsoleLogger, Injectable, Optional } from '@nestjs/common';
import { ClsService } from 'nestjs-cls';

@Injectable()
export class AppLogger extends ConsoleLogger {
  constructor(
    @Optional() private readonly clsService?: ClsService,
    @Optional() context: string = AppLogger.name,
  ) {
    super(context);
  }

  override log(message: unknown, ...optionalParams: unknown[]): void {
    super.log(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  override error(message: unknown, ...optionalParams: unknown[]): void {
    super.error(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  override warn(message: unknown, ...optionalParams: unknown[]): void {
    super.warn(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  override debug(message: unknown, ...optionalParams: unknown[]): void {
    super.debug(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  override verbose(message: unknown, ...optionalParams: unknown[]): void {
    super.verbose(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  override fatal(message: unknown, ...optionalParams: unknown[]): void {
    super.fatal(
      this.prefixCorrelationId(message),
      ...(optionalParams as string[]),
    );
  }

  private prefixCorrelationId(message: unknown): unknown {
    const correlationId = this.getCorrelationId();
    if (!correlationId) {
      return message;
    }

    if (typeof message === 'string') {
      return `[Correlation-ID: ${correlationId}] ${message}`;
    }

    if (message instanceof Error) {
      return `[Correlation-ID: ${correlationId}] ${message.stack ?? message.message}`;
    }

    try {
      return `[Correlation-ID: ${correlationId}] ${JSON.stringify(message)}`;
    } catch {
      return `[Correlation-ID: ${correlationId}] ${String(message)}`;
    }
  }

  private getCorrelationId(): string | undefined {
    try {
      return this.clsService?.get<string>('correlationId');
    } catch {
      // CLS throws outside an active request/AMQP scope (e.g., during bootstrap or shutdown).
      return undefined;
    }
  }
}
