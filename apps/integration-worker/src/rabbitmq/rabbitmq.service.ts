import { Injectable, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { connect, ConfirmChannel, ConsumeMessage, ChannelModel } from 'amqplib';
import { NoSuchKey, NoSuchBucket, NotFound } from '@aws-sdk/client-s3';
import { JobStatus } from '@prisma/client';
import { z } from 'zod';
import { Readable } from 'stream';
import type { SyncJobPayload, RabbitMQStatus } from './rabbitmq.types';
import type { LockResult } from '../redis/redis.types';
import {
  AppLogger,
  TX_SYNC_QUEUE,
  assertTransactionSyncTopology,
} from '@enterprise-sync/shared';
import { DatabaseService } from '../database/database.service';
import { RedisLockService } from '../redis/redis-lock.service';
import { S3ReaderService } from '../s3/s3-reader.service';
import { TransactionProcessorService } from '../processor/transaction-processor.service';
import {
  runWithCorrelationId,
  extractCorrelationIdFromHeaders,
} from '../amqp-cls.interceptor';

const RECONNECT_BASE_DELAY_MS = 1000;
const RECONNECT_MAX_DELAY_MS = 30000;

@Injectable()
export class RabbitMQConsumerService implements OnModuleInit, OnModuleDestroy {
  private connection: ChannelModel | null = null;
  private channel: ConfirmChannel | null = null;
  private consumerTag: string | null = null;
  private isProcessing = false;
  private isShuttingDown = false;
  private isChannelClosed = true;
  private isConnecting = false;
  private reconnectAttempts = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;

  constructor(
    private readonly configService: ConfigService,
    private readonly clsService: ClsService<Record<string, unknown>>,
    private readonly databaseService: DatabaseService,
    private readonly redisLockService: RedisLockService,
    private readonly s3ReaderService: S3ReaderService,
    private readonly transactionProcessor: TransactionProcessorService,
    private readonly logger: AppLogger,
  ) {}

  async onModuleInit(): Promise<void> {
    await this.connectAndStartConsuming();
  }

  async onModuleDestroy(): Promise<void> {
    await this.gracefulShutdown();
  }

  isConnected(): boolean {
    return (
      this.connection !== null &&
      this.channel !== null &&
      !this.isChannelClosed &&
      !this.isShuttingDown
    );
  }

  getStatus(): RabbitMQStatus {
    return {
      isConnected: this.isConnected(),
      isChannelOpen: this.channel !== null && !this.isChannelClosed,
      consumerTag: this.consumerTag,
      isProcessing: this.isProcessing,
      isShuttingDown: this.isShuttingDown,
    };
  }

  private async connectAndStartConsuming(): Promise<void> {
    if (this.isConnecting || this.isShuttingDown) {
      return;
    }
    this.isConnecting = true;

    try {
      await this.connectWithRetry();
      await this.setupTopology();
      await this.startConsuming();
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
      `Scheduling RabbitMQ consumer reconnect in ${delay}ms (attempt ${this.reconnectAttempts})`,
    );

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.connectAndStartConsuming().catch((err: unknown) => {
        this.logger.error(
          `RabbitMQ consumer reconnect failed: ${err instanceof Error ? err.message : String(err)}`,
        );
        this.scheduleReconnect();
      });
    }, delay);
    this.reconnectTimer.unref();
  }

  private async connectWithRetry(): Promise<void> {
    const host = this.configService.get<string>('RABBITMQ_HOST', 'localhost');
    const port = this.configService.get<number>('RABBITMQ_PORT', 5672);
    const user = this.configService.getOrThrow<string>('RABBITMQ_DEFAULT_USER');
    const pass = this.configService.getOrThrow<string>('RABBITMQ_DEFAULT_PASS');
    const vhost = this.configService.get<string>('RABBITMQ_VHOST', '/');

    const vhostPart =
      vhost && vhost !== '/'
        ? `/${encodeURIComponent(vhost.replace(/^\//, ''))}`
        : '';
    const rabbitUrl = `amqp://${encodeURIComponent(user)}:${encodeURIComponent(pass)}@${host}:${port}${vhostPart}`;

    const maxAttempts = 5;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      try {
        // Work around @types/amqplib connect() return type mismatch with ChannelModel.
        this.connection = (await connect(rabbitUrl, {
          heartbeat: 30,
          timeout: 10000,
        })) as unknown as ChannelModel;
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

    if (!this.connection) {
      throw new Error('RabbitMQ connection not established');
    }

    const activeConnection = this.connection;
    activeConnection.on('error', (error: Error) => {
      this.logger.error(`Connection error: ${error.message}`);
    });

    activeConnection.on('close', () => {
      this.logger.warn('Connection closed');
      if (this.connection === activeConnection) {
        this.connection = null;
      }
      this.channel = null;
      this.isChannelClosed = true;
      this.consumerTag = null;
      this.scheduleReconnect();
    });

    const activeChannel = await activeConnection.createConfirmChannel();
    this.channel = activeChannel;
    this.isChannelClosed = false;

    activeChannel.on('error', (error: Error) => {
      this.logger.error(`Channel error: ${error.message}`);
    });

    activeChannel.on('close', () => {
      this.logger.warn('Channel closed');
      if (this.channel === activeChannel) {
        this.channel = null;
        this.isChannelClosed = true;
        this.consumerTag = null;
      }
      if (!this.isShuttingDown) {
        this.scheduleReconnect();
      }
    });

    this.logger.log(`Connected to RabbitMQ at ${host}:${port}`);
  }

  private async setupTopology(): Promise<void> {
    if (!this.channel) {
      throw new Error('Channel not initialized');
    }

    await assertTransactionSyncTopology(this.channel);
    await this.channel.prefetch(1, false);

    this.logger.log(`Topology configured: queue=${TX_SYNC_QUEUE}, prefetch=1`);
  }

  private async startConsuming(): Promise<void> {
    if (!this.channel) {
      throw new Error('Channel not initialized');
    }

    const consumer = await this.channel.consume(
      TX_SYNC_QUEUE,
      (msg: ConsumeMessage | null) => {
        if (!msg) {
          this.logger.warn('Received null message (consumer cancelled)');
          return;
        }

        if (this.isShuttingDown) {
          if (this.channel && !this.isChannelClosed) {
            this.channel.nack(msg, false, true);
          }
          return;
        }

        this.processMessage(msg).catch((error: Error) => {
          this.logger.error(`Processing failed: ${error.message}`);
        });
      },
    );

    this.consumerTag = consumer.consumerTag;
    this.logger.log(
      `Started consuming on queue=${TX_SYNC_QUEUE}, consumerTag=${this.consumerTag}`,
    );
  }

  private async processMessage(msg: ConsumeMessage): Promise<void> {
    if (!this.channel) {
      return;
    }

    this.isProcessing = true;
    const streamWrapper: { stream: Readable | null } = { stream: null };
    let fileId: string | null = null;
    let expectedHash: string | null = null;
    let tenantId: string | null = null;
    let lockToken: string | null = null;

    const releaseLockIfHeld = async (): Promise<void> => {
      if (lockToken && tenantId && expectedHash) {
        const tokenToRelease = lockToken;
        lockToken = null;
        await this.redisLockService.releaseLock(
          tenantId,
          expectedHash,
          tokenToRelease,
        );
      }
    };

    const correlationId =
      extractCorrelationIdFromHeaders(
        msg.properties.headers as Record<string, unknown> | undefined,
      ) ?? 'unknown';

    const processWithCls = async (): Promise<void> => {
      const payload = this.parseAndValidatePayload(msg);
      fileId = payload.fileId;
      expectedHash = payload.expectedHash;
      tenantId = payload.tenantId;

      this.logger.log(`Processing job: fileId=${payload.fileId}`);

      const lockResult: LockResult = await this.redisLockService.acquireLock(
        payload.tenantId,
        payload.expectedHash,
      );

      if (lockResult.status === 'COLLISION') {
        this.logger.warn(
          'Job with matching tenant and hash is currently processing elsewhere, requeueing with delay',
        );
        await new Promise((resolve) => setTimeout(resolve, 1000));
        if (this.channel && !this.isChannelClosed) {
          this.channel.nack(msg, false, true);
        }
        return;
      }

      lockToken = lockResult.token;

      // fileId is also used as the integration_jobs primary key (jobId).
      await this.databaseService.updateJobStatus(
        payload.fileId,
        payload.fileId,
        payload.tenantId,
        JobStatus.PROCESSING,
      );

      const bucket =
        payload.bucket ||
        this.configService.get<string>('S3_BUCKET_NAME') ||
        this.configService.get<string>('S3_BUCKET', 'transactions-bucket');
      const key = payload.objectKey;

      const { lines, stream } = await this.s3ReaderService.getStream(
        bucket,
        key,
      );
      streamWrapper.stream = stream;

      await this.transactionProcessor.processFileWithStream(
        payload.fileId,
        lines,
      );

      await this.databaseService.updateJobStatus(
        payload.fileId,
        payload.fileId,
        payload.tenantId,
        JobStatus.COMPLETED,
      );

      await releaseLockIfHeld();

      if (this.channel && !this.isChannelClosed) {
        this.channel.ack(msg);
      }
      this.logger.log('Job completed successfully');
    };

    try {
      await runWithCorrelationId(
        { clsService: this.clsService, correlationId },
        processWithCls,
      );
    } catch (error: unknown) {
      const errorMessage =
        error instanceof Error ? error.message : String(error);

      this.logger.error(`Message processing failed: ${errorMessage}`);

      const isFatal = this.isFatalError(error);
      const isRedelivered = msg.fields.redelivered;

      // Retry transient errors once via requeue; any fatal error or already-redelivered
      // failure releases the lock and dead-letters to tx-sync-jobs-dlq.
      if (isFatal || isRedelivered) {
        this.logger.error(
          `Routing message to DLQ (fatal: ${isFatal}, redelivered: ${isRedelivered})`,
        );

        if (fileId && tenantId) {
          try {
            await this.databaseService.updateJobStatus(
              fileId,
              fileId,
              tenantId,
              JobStatus.FAILED,
            );
          } catch (dbErr: unknown) {
            this.logger.error(
              `Failed to update job status to FAILED: ${dbErr instanceof Error ? dbErr.message : String(dbErr)}`,
            );
          }
        }

        await releaseLockIfHeld();
        if (this.channel && !this.isChannelClosed) {
          this.channel.nack(msg, false, false);
        }
      } else {
        this.logger.warn(
          'Transient error, releasing lock and requeueing message with backoff',
        );
        await releaseLockIfHeld();
        await new Promise((resolve) => setTimeout(resolve, 1000));
        if (this.channel && !this.isChannelClosed) {
          this.channel.nack(msg, false, true);
        }
      }
    } finally {
      await releaseLockIfHeld();
      this.isProcessing = false;

      const s3Stream = streamWrapper.stream;
      if (s3Stream && !s3Stream.destroyed) {
        s3Stream.destroy();
      }
    }
  }

  private parseAndValidatePayload(msg: ConsumeMessage): SyncJobPayload {
    let parsed: unknown;

    try {
      const content = msg.content.toString('utf-8');
      parsed = JSON.parse(content);
    } catch {
      throw new Error('Invalid JSON in message body');
    }

    const payloadSchema = z.object({
      fileId: z.string().uuid('fileId must be a valid UUID'),
      objectKey: z.string().min(1, 'objectKey is required'),
      bucket: z.string().optional(),
      expectedHash: z.string().min(1, 'expectedHash is required'),
      correlationId: z.string().min(1, 'correlationId is required'),
      tenantId: z.string().min(1, 'tenantId is required'),
      messageId: z.string().optional(),
    });

    const result = payloadSchema.safeParse(parsed);
    if (!result.success) {
      const issues = result.error.issues.map((i) => i.message).join(', ');
      throw new Error(`Missing or invalid payload properties: ${issues}`);
    }

    return result.data;
  }

  private isFatalError(error: unknown): boolean {
    if (error instanceof SyntaxError) {
      return true;
    }

    if (
      error instanceof NoSuchKey ||
      error instanceof NoSuchBucket ||
      error instanceof NotFound
    ) {
      return true;
    }

    if (error instanceof Error) {
      const errorWithMeta = error as Error & {
        code?: string;
        $metadata?: { httpStatusCode?: number };
      };

      if (
        errorWithMeta.code === 'ECONNREFUSED' ||
        errorWithMeta.code === 'ETIMEDOUT' ||
        errorWithMeta.code === 'ENOTFOUND'
      ) {
        return false;
      }

      const httpStatus = errorWithMeta.$metadata?.httpStatusCode;
      if (httpStatus === 404 || httpStatus === 403) {
        return true;
      }

      if (
        error.name === 'NoSuchKey' ||
        error.name === 'NoSuchBucket' ||
        error.name === 'NotFound' ||
        error.message.includes('404') ||
        error.message.includes('NotFound') ||
        error.message.includes('NoSuchKey')
      ) {
        return true;
      }

      if (
        error.message.includes('Invalid JSON') ||
        error.message.includes('Missing or invalid') ||
        error.name === 'PrismaClientValidationError' ||
        error.name === 'ZodError' ||
        error.message.includes('invalid input syntax for type uuid')
      ) {
        return true;
      }
    }

    return false;
  }

  private async gracefulShutdown(): Promise<void> {
    this.logger.log('Starting graceful shutdown of RabbitMQ consumer...');
    this.isShuttingDown = true;

    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    if (this.channel && this.consumerTag) {
      try {
        await this.channel.cancel(this.consumerTag);
        this.logger.log(`Cancelled consumer ${this.consumerTag}`);
      } catch (error: unknown) {
        const errorMessage =
          error instanceof Error ? error.message : String(error);
        this.logger.error(`Failed to cancel consumer: ${errorMessage}`);
      }
    }

    await this.waitForCurrentProcessing();

    const SHUTDOWN_TIMEOUT_MS = 15000;

    if (this.channel) {
      try {
        await Promise.race([
          this.channel.close(),
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error('Channel close timeout')),
              SHUTDOWN_TIMEOUT_MS,
            ),
          ),
        ]);
        this.isChannelClosed = true;
        this.logger.log('Channel closed');
      } catch (error: unknown) {
        const errorMessage =
          error instanceof Error ? error.message : String(error);
        this.logger.error(
          `Failed to close channel gracefully: ${errorMessage}`,
        );
      }
    }

    if (this.connection) {
      try {
        await Promise.race([
          this.connection.close(),
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error('Connection close timeout')),
              SHUTDOWN_TIMEOUT_MS,
            ),
          ),
        ]);
        this.connection = null;
        this.logger.log('Connection closed');
      } catch (error: unknown) {
        const errorMessage =
          error instanceof Error ? error.message : String(error);
        this.logger.error(
          `Failed to close connection gracefully: ${errorMessage}`,
        );
      }
    }

    this.logger.log('Graceful shutdown completed');
  }

  private async waitForCurrentProcessing(): Promise<void> {
    const timeoutMs = 15000;
    const startTime = Date.now();

    while (this.isProcessing && Date.now() - startTime < timeoutMs) {
      this.logger.log('Waiting for current message processing to complete...');
      await new Promise<void>((resolve) => {
        setTimeout(resolve, 100);
      });
    }

    if (this.isProcessing) {
      this.logger.warn(
        'Timeout reached while waiting for processing to complete, forcing shutdown',
      );
    }
  }
}
