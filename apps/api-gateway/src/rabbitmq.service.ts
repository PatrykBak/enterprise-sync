import {
  Injectable,
  OnModuleInit,
  OnModuleDestroy,
  Optional,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { connect, ConfirmChannel, ChannelModel } from 'amqplib';
import {
  AppLogger,
  assertTransactionSyncTopology,
  type SyncJobPayload,
} from '@enterprise-sync/shared';
import { randomUUID } from 'crypto';

export interface RabbitMQOptions {
  exchange: string;
  routingKey: string;
}

export class RabbitMQPublishException extends Error {
  constructor(
    message: string,
    public readonly originalError?: unknown,
  ) {
    super(message);
    this.name = 'RabbitMQPublishException';
  }
}

const DEFAULT_PUBLISH_TIMEOUT_MS = 5000;
const RECONNECT_BASE_DELAY_MS = 1000;
const RECONNECT_MAX_DELAY_MS = 30000;

@Injectable()
export class RabbitMQService implements OnModuleInit, OnModuleDestroy {
  private connection?: ChannelModel;
  private channel?: ConfirmChannel;
  private isConnecting = false;
  private isShuttingDown = false;
  private reconnectAttempts = 0;
  private reconnectTimer?: NodeJS.Timeout;
  private readonly pendingReturns = new Set<string>();

  constructor(
    private readonly configService: ConfigService,
    private readonly options: RabbitMQOptions,
    private readonly clsService: ClsService,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      clsService,
      RabbitMQService.name,
    ),
  ) {}

  async onModuleInit(): Promise<void> {
    await this.connectAndSetup();
  }

  isConnected(): boolean {
    return (
      !!this.connection &&
      !!this.channel &&
      !this.isConnecting &&
      !this.isShuttingDown
    );
  }

  private async connectAndSetup(): Promise<void> {
    if (this.isConnecting || this.isShuttingDown) {
      return;
    }
    this.isConnecting = true;

    try {
      await this.connectWithRetry();
      await this.setupChannel();
      this.reconnectAttempts = 0;
    } finally {
      this.isConnecting = false;
    }
  }

  private scheduleReconnect(): void {
    if (this.isShuttingDown || this.isConnecting || this.reconnectTimer) {
      return;
    }

    this.reconnectAttempts += 1;
    const delay = Math.min(
      RECONNECT_BASE_DELAY_MS * Math.pow(2, this.reconnectAttempts - 1),
      RECONNECT_MAX_DELAY_MS,
    );

    this.logger.warn(
      `Scheduling RabbitMQ reconnect in ${delay}ms (attempt ${this.reconnectAttempts})`,
    );

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = undefined;
      void this.connectAndSetup().catch((err: unknown) => {
        this.logger.error(
          'RabbitMQ reconnect attempt failed',
          err instanceof Error ? err.stack : String(err),
        );
        this.scheduleReconnect();
      });
    }, delay);
    this.reconnectTimer.unref();
  }

  private async connectWithRetry(): Promise<void> {
    const user = this.configService.getOrThrow<string>('RABBITMQ_DEFAULT_USER');
    const pass = this.configService.getOrThrow<string>('RABBITMQ_DEFAULT_PASS');
    const host = this.configService.getOrThrow<string>('RABBITMQ_HOST');
    const portValue = this.configService.getOrThrow<number | string>(
      'RABBITMQ_PORT',
    );
    const vhost = this.configService.get<string>('RABBITMQ_VHOST', '/');
    const port = Number(portValue);

    if (!Number.isInteger(port) || port <= 0) {
      throw new Error(`Invalid RABBITMQ_PORT: "${String(portValue)}"`);
    }

    const vhostPart =
      vhost && vhost !== '/'
        ? `/${encodeURIComponent(vhost.replace(/^\//, ''))}`
        : '';
    const url = `amqp://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${host}:${port}${vhostPart}`;

    this.logger.log(`Connecting to RabbitMQ at ${host}:${port}`);

    const maxAttempts = 5;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        this.connection = await connect(url, {
          heartbeat: 30,
          timeout: 10000,
        });
        break;
      } catch (error) {
        if (attempt === maxAttempts || this.isShuttingDown) {
          this.logger.error(
            `Failed to connect to RabbitMQ after ${attempt} attempts`,
          );
          throw error;
        }
        const delay = Math.min(Math.pow(2, attempt - 1) * 1000, 32000);
        this.logger.warn(
          `RabbitMQ connection failed. Retrying in ${delay}ms... (Attempt ${attempt}/${maxAttempts})`,
        );
        await new Promise((resolve) => setTimeout(resolve, delay));
      }
    }

    this.connection?.on('error', (err: unknown) => {
      this.logger.error(
        'RabbitMQ connection error:',
        err instanceof Error ? err.stack : String(err),
      );
    });
    this.connection?.on('close', () => {
      this.logger.warn('RabbitMQ connection closed.');
      this.channel = undefined;
      this.connection = undefined;
      this.pendingReturns.clear();
      this.scheduleReconnect();
    });
  }

  private async setupChannel(): Promise<void> {
    if (!this.connection) {
      throw new Error('Cannot setup channel without an active connection');
    }

    const channel = await this.connection.createConfirmChannel();
    this.channel = channel;

    channel.on('error', (err: unknown) => {
      this.logger.error(
        'RabbitMQ channel error:',
        err instanceof Error ? err.stack : String(err),
      );
    });
    channel.on('close', () => {
      this.logger.warn('RabbitMQ channel closed.');
      if (this.channel === channel) {
        this.channel = undefined;
      }
      this.pendingReturns.clear();
      if (!this.isShuttingDown) {
        if (this.connection) {
          void this.setupChannel().catch((err: unknown) => {
            this.logger.error(
              'Failed to recreate RabbitMQ channel after close',
              err instanceof Error ? err.stack : String(err),
            );
            this.scheduleReconnect();
          });
        } else {
          this.scheduleReconnect();
        }
      }
    });
    channel.on('return', (returnedMsg: unknown) => {
      const msg = returnedMsg as {
        properties?: { messageId?: unknown };
        fields?: {
          exchange?: unknown;
          routingKey?: unknown;
          replyText?: unknown;
        };
      };
      const returnedMessageId =
        typeof msg?.properties?.messageId === 'string'
          ? msg.properties.messageId
          : undefined;
      if (returnedMessageId) {
        this.pendingReturns.add(returnedMessageId);
      }
      this.logger.error(
        `RabbitMQ returned unroutable message (exchange=${String(msg?.fields?.exchange)}, routingKey=${String(msg?.fields?.routingKey)}, replyText=${String(msg?.fields?.replyText)})`,
      );
    });

    await assertTransactionSyncTopology(channel);

    this.logger.log(
      `Connected to RabbitMQ, created ConfirmChannel, and asserted topology for "${this.options.exchange}"`,
    );
  }

  async onModuleDestroy(): Promise<void> {
    this.isShuttingDown = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = undefined;
    }

    const ch = this.channel;
    const conn = this.connection;
    this.channel = undefined;
    this.connection = undefined;

    if (ch) {
      try {
        await ch.close();
      } catch (err: unknown) {
        this.logger.error(
          'Error closing RabbitMQ channel on destroy',
          err instanceof Error ? err.stack : String(err),
        );
      }
    }

    if (conn) {
      try {
        await conn.close();
      } catch (err: unknown) {
        this.logger.error(
          'Error closing RabbitMQ connection on destroy',
          err instanceof Error ? err.stack : String(err),
        );
      }
    }
  }

  async publish(
    payload: SyncJobPayload,
    correlationId?: string,
    timeoutMs: number = DEFAULT_PUBLISH_TIMEOUT_MS,
  ): Promise<void> {
    if (!this.channel || this.isShuttingDown) {
      throw new RabbitMQPublishException(
        'RabbitMQ channel is not available for publishing',
      );
    }

    const resolvedCorrelationId =
      correlationId ||
      this.clsService.get<string>('correlationId') ||
      'not-provided';

    const messageId =
      typeof payload.messageId === 'string' && payload.messageId.length > 0
        ? payload.messageId
        : randomUUID();

    let buffer: Buffer;
    try {
      buffer = Buffer.from(JSON.stringify(payload));
    } catch (serializationError) {
      throw new Error('Failed to serialize payload to JSON', {
        cause: serializationError,
      });
    }

    try {
      await this.publishWithTimeout(
        this.options.exchange,
        this.options.routingKey,
        buffer,
        resolvedCorrelationId,
        messageId,
        timeoutMs,
      );
    } catch (error: unknown) {
      const fileId =
        typeof payload.fileId === 'string' ? payload.fileId : 'unknown';
      this.logger.error(
        `[CRITICAL] Failed to publish message to RabbitMQ (fileId=${fileId}, messageId=${messageId}, correlationId=${resolvedCorrelationId}): ${this.getErrorMessage(error)}`,
      );
      throw error instanceof RabbitMQPublishException
        ? error
        : new RabbitMQPublishException(
            `Failed to publish message: ${this.getErrorMessage(error)}`,
            error,
          );
    }
  }

  private publishWithTimeout(
    exchange: string,
    routingKey: string,
    buffer: Buffer,
    correlationId: string,
    messageId: string,
    timeoutMs: number,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const channel = this.channel;
      if (!channel) {
        reject(new RabbitMQPublishException('Channel closed unexpectedly'));
        return;
      }

      let settled = false;

      const finishResolve = () => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutId);
        resolve();
      };

      const finishReject = (err: Error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeoutId);
        this.pendingReturns.delete(messageId);
        reject(err);
      };

      const timeoutId = setTimeout(() => {
        finishReject(
          new RabbitMQPublishException(
            `RabbitMQ publish timeout after ${timeoutMs}ms`,
          ),
        );
      }, timeoutMs);

      try {
        const written = channel.publish(
          exchange,
          routingKey,
          buffer,
          {
            persistent: true,
            mandatory: true,
            messageId,
            headers: { 'x-correlation-id': correlationId },
          },
          (err) => {
            if (err) {
              finishReject(
                new RabbitMQPublishException(
                  `Broker rejected message: ${this.getErrorMessage(err)}`,
                  err,
                ),
              );
              return;
            }

            if (this.pendingReturns.delete(messageId)) {
              finishReject(
                new RabbitMQPublishException(
                  'Broker returned message as unroutable (no bound queue)',
                ),
              );
              return;
            }

            finishResolve();
          },
        );

        if (!written) {
          this.logger.warn(
            `RabbitMQ channel write buffer full (backpressure) for messageId=${messageId}`,
          );
        }
      } catch (err) {
        finishReject(err instanceof Error ? err : new Error(String(err)));
      }
    });
  }

  private getErrorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
  }
}
