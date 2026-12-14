import {
  Injectable,
  OnModuleInit,
  BeforeApplicationShutdown,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { connect, ConfirmChannel, ConsumeMessage, ChannelModel } from 'amqplib';
import { NoSuchKey, NoSuchBucket, NotFound } from '@aws-sdk/client-s3';
import { JobStatus } from '@prisma/client';
import { z } from 'zod';
import { randomUUID } from 'crypto';
import { Readable } from 'stream';
import type { SyncJobPayload, RabbitMQStatus } from './rabbitmq.types';
import type { LockResult } from '../redis/redis.types';
import {
  AppLogger,
  TX_SYNC_QUEUE,
  assertTransactionSyncTopology,
  isValidCorrelationId,
} from '@enterprise-sync/shared';
import {
  DatabaseService,
  DuplicateJobError,
} from '../database/database.service';
import { RedisLockService } from '../redis/redis-lock.service';
import { S3ReaderService } from '../s3/s3-reader.service';
import { TransactionProcessorService } from '../processor/transaction-processor.service';
import {
  runWithCorrelationId,
  extractCorrelationIdFromHeaders,
} from '../amqp-cls.interceptor';

const RECONNECT_BASE_DELAY_MS = 1000;
const RECONNECT_MAX_DELAY_MS = 30000;
const SHUTDOWN_TIMEOUT_MS = 15000;

@Injectable()
export class RabbitMQConsumerService
  implements OnModuleInit, BeforeApplicationShutdown
{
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

  async beforeApplicationShutdown(): Promise<void> {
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
    const port = Number(
      this.configService.get<number | string>('RABBITMQ_PORT', 5672),
    );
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
    let isCompleted = false;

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

    const { payload, parseError, correlationId } =
      this.extractPayloadAndCorrelationId(msg);

    const resolveBucket = (candidateBucket?: string): string => {
      const trimmed = candidateBucket?.trim();
      if (trimmed) {
        return trimmed;
      }
      return this.configService.getOrThrow<string>('S3_BUCKET_NAME');
    };

    const cleanupDuplicateAndAck = async (
      dupPayload: SyncJobPayload,
      existingJobId?: string,
    ): Promise<void> => {
      this.logger.warn(
        `Duplicate job detected for tenant=${dupPayload.tenantId}, hash=${dupPayload.expectedHash} (existingJobId=${existingJobId ?? 'unknown'}). Closing duplicate ${dupPayload.fileId} and removing redundant S3 object ${dupPayload.objectKey}.`,
      );

      await this.databaseService.closeDuplicateJob(dupPayload.fileId);

      try {
        await this.s3ReaderService.deleteObject(
          resolveBucket(dupPayload.bucket),
          dupPayload.objectKey,
        );
      } catch (s3Err: unknown) {
        this.logger.warn(
          `Failed to delete redundant S3 object ${dupPayload.objectKey} for duplicate job ${dupPayload.fileId}: ${s3Err instanceof Error ? s3Err.message : String(s3Err)}`,
        );
      }

      try {
        await releaseLockIfHeld();
      } catch (lockErr: unknown) {
        this.logger.warn(
          `Failed to release lock after duplicate cleanup for job ${dupPayload.fileId}: ${lockErr instanceof Error ? lockErr.message : String(lockErr)}`,
        );
      }

      if (this.channel && !this.isChannelClosed) {
        this.channel.ack(msg);
      }
    };

    const processWithCls = async (): Promise<void> => {
      if (parseError) {
        throw parseError;
      }
      if (!payload) {
        throw new Error('Missing or invalid payload properties');
      }

      fileId = payload.fileId;
      expectedHash = payload.expectedHash;
      tenantId = payload.tenantId;

      this.logger.log(`Processing job: fileId=${payload.fileId}`);

      const lockResult: LockResult = await this.redisLockService.acquireLock(
        payload.tenantId,
        payload.expectedHash,
      );

      switch (lockResult.status) {
        case 'COLLISION': {
          this.logger.warn(
            'Job with matching tenant and hash is currently processing elsewhere, requeueing with delay',
          );
          await new Promise((resolve) => setTimeout(resolve, 1000));
          if (this.channel && !this.isChannelClosed) {
            this.channel.nack(msg, false, true);
          }
          return;
        }
        case 'ACQUIRED': {
          lockToken = lockResult.token;
          break;
        }
        default: {
          const exhaustiveCheck: never = lockResult;
          throw new Error(
            `Unhandled lock result: ${JSON.stringify(exhaustiveCheck)}`,
          );
        }
      }

      const duplicate = await this.databaseService.findActiveDuplicateJob(
        payload.tenantId,
        payload.expectedHash,
        payload.fileId,
      );
      if (duplicate) {
        await cleanupDuplicateAndAck(payload, duplicate.id);
        return;
      }

      try {
        // fileId is also used as the integration_jobs primary key (jobId).
        await this.databaseService.updateJobStatus(
          payload.fileId,
          payload.fileId,
          payload.tenantId,
          JobStatus.PROCESSING,
          { expectedHash: payload.expectedHash },
        );
      } catch (err: unknown) {
        if (err instanceof DuplicateJobError) {
          await cleanupDuplicateAndAck(payload, err.existingJobId);
          return;
        }
        throw err;
      }

      const bucket = resolveBucket(payload.bucket);
      const key = payload.objectKey;

      const { lines, stream } = await this.s3ReaderService.getStream(
        bucket,
        key,
      );
      streamWrapper.stream = stream;

      const { processedCount, skippedCount } =
        await this.transactionProcessor.processFileWithStream(
          payload.fileId,
          lines,
        );

      await this.databaseService.updateJobStatus(
        payload.fileId,
        payload.fileId,
        payload.tenantId,
        JobStatus.COMPLETED,
        {
          expectedHash: payload.expectedHash,
          processedCount,
          skippedCount,
        },
      );
      isCompleted = true;

      try {
        await releaseLockIfHeld();
      } catch (lockError: unknown) {
        this.logger.warn(
          `Job ${payload.fileId} already COMPLETED in PostgreSQL, but failed to release Redis lock: ${lockError instanceof Error ? lockError.message : String(lockError)}`,
        );
      }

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
      if (isCompleted) {
        this.logger.warn(
          `Post-completion operation failed for already COMPLETED job ${fileId ?? 'unknown'}: ${error instanceof Error ? error.message : String(error)}`,
        );
        return;
      }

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
              expectedHash ? { expectedHash } : undefined,
            );
          } catch (dbErr: unknown) {
            this.logger.error(
              `Failed to update job status to FAILED: ${dbErr instanceof Error ? dbErr.message : String(dbErr)}`,
            );
          }
        }

        try {
          await releaseLockIfHeld();
        } catch (lockErr: unknown) {
          this.logger.warn(
            `Failed to release lock before DLQ routing: ${lockErr instanceof Error ? lockErr.message : String(lockErr)}`,
          );
        }

        if (this.channel && !this.isChannelClosed) {
          this.channel.nack(msg, false, false);
        }
      } else {
        this.logger.warn(
          'Transient error, releasing lock and requeueing message with backoff',
        );
        try {
          await releaseLockIfHeld();
        } catch (lockErr: unknown) {
          this.logger.warn(
            `Failed to release lock before requeue: ${lockErr instanceof Error ? lockErr.message : String(lockErr)}`,
          );
        }
        await new Promise((resolve) => setTimeout(resolve, 1000));
        if (this.channel && !this.isChannelClosed) {
          this.channel.nack(msg, false, true);
        }
      }
    } finally {
      try {
        await releaseLockIfHeld();
      } catch (lockErr: unknown) {
        this.logger.warn(
          `Failed to release lock in finally block: ${lockErr instanceof Error ? lockErr.message : String(lockErr)}`,
        );
      }
      this.isProcessing = false;

      const s3Stream = streamWrapper.stream;
      if (s3Stream && !s3Stream.destroyed) {
        s3Stream.destroy();
      }
    }
  }

  private extractPayloadAndCorrelationId(msg: ConsumeMessage): {
    payload: SyncJobPayload | null;
    parseError: Error | null;
    correlationId: string;
  } {
    const headerCorrelationId = extractCorrelationIdFromHeaders(
      msg.properties.headers as Record<string, unknown> | undefined,
    );

    let rawCorrelationId: unknown;
    try {
      const rawParsed = JSON.parse(msg.content.toString('utf-8')) as unknown;
      if (
        typeof rawParsed === 'object' &&
        rawParsed !== null &&
        'correlationId' in rawParsed
      ) {
        rawCorrelationId = (rawParsed as { correlationId: unknown })
          .correlationId;
      }
    } catch {
      rawCorrelationId = undefined;
    }

    let payload: SyncJobPayload | null = null;
    let parseError: Error | null = null;
    try {
      payload = this.parseAndValidatePayload(msg);
    } catch (error: unknown) {
      parseError =
        error instanceof Error
          ? error
          : new Error('Missing or invalid payload properties');
    }

    const payloadCorrelationId = isValidCorrelationId(
      payload?.correlationId ?? rawCorrelationId,
    )
      ? (payload?.correlationId ?? (rawCorrelationId as string)).trim()
      : undefined;

    const correlationId =
      headerCorrelationId ?? payloadCorrelationId ?? randomUUID();

    return { payload, parseError, correlationId };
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
      uploadedAt: z.string().optional(),
    });

    const result = payloadSchema.safeParse(parsed);
    if (!result.success) {
      const issues = result.error.issues.map((i) => i.message).join(', ');
      throw new Error(`Missing or invalid payload properties: ${issues}`);
    }

    const expectedPrefix = `tenants/${result.data.tenantId}/transactions/`;
    if (
      !result.data.objectKey.startsWith(expectedPrefix) ||
      result.data.objectKey.includes('..')
    ) {
      throw new Error(
        `Missing or invalid payload properties: objectKey must start with "${expectedPrefix}"`,
      );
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

    if (this.channel) {
      try {
        await this.withTimeout(
          this.channel.close(),
          SHUTDOWN_TIMEOUT_MS,
          'Channel close timeout',
        );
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
        await this.withTimeout(
          this.connection.close(),
          SHUTDOWN_TIMEOUT_MS,
          'Connection close timeout',
        );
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

  private async withTimeout<T>(
    operation: Promise<T>,
    timeoutMs: number,
    timeoutMessage: string,
  ): Promise<T> {
    let timeoutId: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        operation,
        new Promise<never>((_, reject) => {
          timeoutId = setTimeout(
            () => reject(new Error(timeoutMessage)),
            timeoutMs,
          );
        }),
      ]);
    } finally {
      if (timeoutId) {
        clearTimeout(timeoutId);
      }
    }
  }

  private async waitForCurrentProcessing(): Promise<void> {
    const startTime = Date.now();

    while (this.isProcessing && Date.now() - startTime < SHUTDOWN_TIMEOUT_MS) {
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
