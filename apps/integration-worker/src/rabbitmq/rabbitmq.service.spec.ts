import { Readable } from 'node:stream';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { JobStatus } from '@prisma/client';
import { NoSuchBucket, NoSuchKey, NotFound } from '@aws-sdk/client-s3';
import type { ConsumeMessage } from 'amqplib';
import { ZodError } from 'zod';
import type { AppLogger } from '@enterprise-sync/shared';
import type { DatabaseService } from '../database/database.service';
import type { RedisLockService } from '../redis/redis-lock.service';
import type { S3ReaderService } from '../s3/s3-reader.service';
import type { TransactionProcessorService } from '../processor/transaction-processor.service';
import { RabbitMQConsumerService } from './rabbitmq.service';

describe('RabbitMQConsumerService', () => {
  let service: RabbitMQConsumerService;
  let ackMock: jest.Mock;
  let nackMock: jest.Mock;
  let cancelMock: jest.Mock;
  let channelCloseMock: jest.Mock;
  let connectionCloseMock: jest.Mock;
  let acquireLockMock: jest.Mock;
  let releaseLockMock: jest.Mock;
  let findActiveDuplicateJobMock: jest.Mock;
  let closeDuplicateJobMock: jest.Mock;
  let updateJobStatusMock: jest.Mock;
  let getStreamMock: jest.Mock;
  let deleteObjectMock: jest.Mock;
  let processFileWithStreamMock: jest.Mock;
  let runWithMock: jest.Mock;
  let warnMock: jest.Mock;
  let errorMock: jest.Mock;

  const validJobId = '11111111-1111-4111-8111-111111111111';
  const validPayload = {
    jobId: validJobId,
    objectKey: `tenants/tenant-a/transactions/${validJobId}/data.ndjson`,
    bucket: 'transactions-bucket',
    expectedHash: 'a'.repeat(64),
    correlationId: 'payload-corr-123',
    tenantId: 'tenant-a',
  };

  const makeMessage = (
    body: unknown,
    headers: Record<string, unknown> = {},
    redelivered = false,
  ): ConsumeMessage =>
    ({
      content: Buffer.from(JSON.stringify(body), 'utf-8'),
      fields: {
        deliveryTag: 1,
        redelivered,
        exchange: 'integration.events',
        routingKey: 'transaction.file.uploaded',
        consumerTag: 'consumer-1',
      },
      properties: {
        headers,
      },
    }) as unknown as ConsumeMessage;

  beforeEach(() => {
    ackMock = jest.fn();
    nackMock = jest.fn();
    cancelMock = jest.fn().mockResolvedValue({});
    channelCloseMock = jest.fn().mockResolvedValue(undefined);
    connectionCloseMock = jest.fn().mockResolvedValue(undefined);

    acquireLockMock = jest
      .fn()
      .mockResolvedValue({ status: 'ACQUIRED', token: 'lock-token-1' });
    releaseLockMock = jest.fn().mockResolvedValue(undefined);

    findActiveDuplicateJobMock = jest.fn().mockResolvedValue(null);
    closeDuplicateJobMock = jest.fn().mockResolvedValue(undefined);
    updateJobStatusMock = jest.fn().mockResolvedValue(undefined);

    const stream = Readable.from([]);
    getStreamMock = jest.fn().mockResolvedValue({
      lines: (async function* () {})(),
      stream,
    });
    deleteObjectMock = jest.fn().mockResolvedValue(undefined);

    processFileWithStreamMock = jest
      .fn()
      .mockResolvedValue({ processedCount: 5, skippedCount: 1 });

    runWithMock = jest
      .fn()
      .mockImplementation((_store: unknown, cb: () => Promise<unknown>) =>
        cb(),
      );

    warnMock = jest.fn();
    errorMock = jest.fn();

    const configService = {
      get: jest.fn((_k: string, def?: unknown) => def),
      getOrThrow: jest.fn().mockReturnValue('transactions-bucket'),
    } as unknown as ConfigService;

    const clsService = {
      runWith: runWithMock,
    } as unknown as ClsService<Record<string, unknown>>;

    const databaseService = {
      findActiveDuplicateJob: findActiveDuplicateJobMock,
      closeDuplicateJob: closeDuplicateJobMock,
      updateJobStatus: updateJobStatusMock,
    } as unknown as DatabaseService;

    const redisLockService = {
      acquireLock: acquireLockMock,
      releaseLock: releaseLockMock,
    } as unknown as RedisLockService;

    const s3ReaderService = {
      getStream: getStreamMock,
      deleteObject: deleteObjectMock,
    } as unknown as S3ReaderService;

    const transactionProcessor = {
      processFileWithStream: processFileWithStreamMock,
    } as unknown as TransactionProcessorService;

    const logger = {
      log: jest.fn(),
      warn: warnMock,
      error: errorMock,
    } as unknown as AppLogger;

    service = new RabbitMQConsumerService(
      configService,
      clsService,
      databaseService,
      redisLockService,
      s3ReaderService,
      transactionProcessor,
      logger,
    );

    Object.assign(service, {
      channel: {
        ack: ackMock,
        nack: nackMock,
        cancel: cancelMock,
        close: channelCloseMock,
      },
      connection: {
        close: connectionCloseMock,
      },
      consumerTag: 'consumer-1',
      isChannelClosed: false,
    });
  });

  const invokeProcessMessage = (msg: ConsumeMessage): Promise<void> =>
    (
      service as unknown as {
        processMessage: (m: ConsumeMessage) => Promise<void>;
      }
    ).processMessage(msg);

  it('should mark job FAILED and route message directly to DLQ when objectKey does not match tenant/jobId prefix', async () => {
    const msg = makeMessage({
      ...validPayload,
      objectKey: 'tenants/other-tenant/transactions/file/data.ndjson',
    });

    await invokeProcessMessage(msg);

    expect(acquireLockMock).not.toHaveBeenCalled();
    expect(updateJobStatusMock).toHaveBeenCalledWith(
      validJobId,
      'tenant-a',
      JobStatus.FAILED,
      undefined,
    );
    expect(nackMock).toHaveBeenCalledWith(msg, false, false);
  });

  it('should fall back from AMQP header to payload.correlationId and never use "unknown"', async () => {
    const msg = makeMessage(validPayload, {});

    await invokeProcessMessage(msg);

    expect(runWithMock).toHaveBeenCalledWith(
      { correlationId: 'payload-corr-123' },
      expect.any(Function),
    );
    expect(ackMock).toHaveBeenCalledWith(msg);
  });

  it('should log warn and NOT revert COMPLETED job to FAILED or DLQ when releaseLock fails after completion', async () => {
    releaseLockMock.mockRejectedValueOnce(new Error('Redis connection lost'));
    const msg = makeMessage(validPayload, {
      'x-correlation-id': 'header-corr-1',
    });

    await invokeProcessMessage(msg);

    expect(updateJobStatusMock).toHaveBeenCalledWith(
      validJobId,
      'tenant-a',
      JobStatus.COMPLETED,
      {
        expectedHash: validPayload.expectedHash,
        processedCount: 5,
        skippedCount: 1,
      },
    );
    expect(updateJobStatusMock).not.toHaveBeenCalledWith(
      expect.anything(),
      expect.anything(),
      JobStatus.FAILED,
      expect.anything(),
    );
    expect(nackMock).not.toHaveBeenCalled();
    expect(ackMock).toHaveBeenCalledWith(msg);
    expect(warnMock).toHaveBeenCalled();
  });

  it('should close duplicate job, delete redundant S3 object, and ack when parallel duplicate exists', async () => {
    findActiveDuplicateJobMock.mockResolvedValueOnce({
      id: 'canonical-job-id',
      status: JobStatus.COMPLETED,
    });
    const msg = makeMessage(validPayload, {
      'x-correlation-id': 'header-corr-2',
    });

    await invokeProcessMessage(msg);

    expect(closeDuplicateJobMock).toHaveBeenCalledWith(validJobId, 'tenant-a');
    expect(deleteObjectMock).toHaveBeenCalledWith(
      'transactions-bucket',
      validPayload.objectKey,
    );
    expect(getStreamMock).not.toHaveBeenCalled();
    expect(ackMock).toHaveBeenCalledWith(msg);
  });

  it('should cancel consumer and close channel/connection on beforeApplicationShutdown', async () => {
    await service.beforeApplicationShutdown();

    expect(cancelMock).toHaveBeenCalledWith('consumer-1');
    expect(channelCloseMock).toHaveBeenCalledTimes(1);
    expect(connectionCloseMock).toHaveBeenCalledTimes(1);
  });

  it('should mark job FAILED and route to DLQ immediately on NoSuchKey from S3', async () => {
    getStreamMock.mockRejectedValueOnce(
      new NoSuchKey({
        message: 'The specified key does not exist.',
        $metadata: { httpStatusCode: 404 },
      }),
    );
    const msg = makeMessage(validPayload, {
      'x-correlation-id': 'header-corr-nosuchkey',
    });

    await invokeProcessMessage(msg);

    expect(updateJobStatusMock).toHaveBeenCalledWith(
      validJobId,
      'tenant-a',
      JobStatus.FAILED,
      { expectedHash: validPayload.expectedHash },
    );
    expect(releaseLockMock).toHaveBeenCalledTimes(1);
    expect(nackMock).toHaveBeenCalledWith(msg, false, false);
  });

  it('should requeue message without calling DB or S3 on Redis lock COLLISION', async () => {
    acquireLockMock.mockResolvedValueOnce({ status: 'COLLISION' });
    const msg = makeMessage(validPayload);

    await invokeProcessMessage(msg);

    expect(updateJobStatusMock).not.toHaveBeenCalled();
    expect(getStreamMock).not.toHaveBeenCalled();
    expect(nackMock).toHaveBeenCalledWith(msg, false, true);
  });

  it('should mark job FAILED and route to DLQ on transient failure when message is already redelivered', async () => {
    getStreamMock.mockRejectedValueOnce(new Error('Temporary S3 timeout'));
    const msg = makeMessage(validPayload, {}, true);

    await invokeProcessMessage(msg);

    expect(updateJobStatusMock).toHaveBeenCalledWith(
      validJobId,
      'tenant-a',
      JobStatus.FAILED,
      { expectedHash: validPayload.expectedHash },
    );
    expect(releaseLockMock).toHaveBeenCalledTimes(1);
    expect(nackMock).toHaveBeenCalledWith(msg, false, false);
  });

  describe('parseAndValidatePayload', () => {
    const parsePayload = (msg: ConsumeMessage) =>
      (
        service as unknown as {
          parseAndValidatePayload: (m: ConsumeMessage) => unknown;
        }
      ).parseAndValidatePayload(msg);

    it('should parse valid SyncJobPayload with matching tenant objectKey prefix', () => {
      const msg = makeMessage(validPayload);
      expect(parsePayload(msg)).toEqual(validPayload);
    });

    it('should reject invalid JSON body', () => {
      const msg = {
        content: Buffer.from('{not-json', 'utf-8'),
        fields: {},
        properties: {},
      } as unknown as ConsumeMessage;

      expect(() => parsePayload(msg)).toThrow('Invalid JSON in message body');
    });

    it('should reject missing or invalid schema properties (e.g. non-UUID jobId)', () => {
      const msg = makeMessage({
        ...validPayload,
        jobId: 'not-a-uuid',
      });

      expect(() => parsePayload(msg)).toThrow(
        /Missing or invalid payload properties/,
      );
    });

    it('should reject objectKey with wrong tenant prefix or path traversal', () => {
      const wrongPrefixMsg = makeMessage({
        ...validPayload,
        objectKey: `uploads/${validJobId}/data.ndjson`,
      });
      expect(() => parsePayload(wrongPrefixMsg)).toThrow(
        `objectKey must start with "tenants/tenant-a/transactions/${validJobId}/"`,
      );

      const traversalMsg = makeMessage({
        ...validPayload,
        objectKey: `tenants/tenant-a/transactions/../other/data.ndjson`,
      });
      expect(() => parsePayload(traversalMsg)).toThrow(
        /Missing or invalid payload properties/,
      );
    });
  });

  describe('isFatalError', () => {
    const checkFatal = (err: unknown): boolean =>
      (
        service as unknown as {
          isFatalError: (error: unknown) => boolean;
        }
      ).isFatalError(err);

    it('should treat AWS SDK v3 NoSuchKey, NoSuchBucket, and NotFound as fatal', () => {
      expect(
        checkFatal(
          new NoSuchKey({
            message: 'Missing key',
            $metadata: { httpStatusCode: 404 },
          }),
        ),
      ).toBe(true);
      expect(
        checkFatal(
          new NoSuchBucket({
            message: 'Missing bucket',
            $metadata: { httpStatusCode: 404 },
          }),
        ),
      ).toBe(true);
      expect(
        checkFatal(
          new NotFound({
            message: 'Not found',
            $metadata: { httpStatusCode: 404 },
          }),
        ),
      ).toBe(true);
    });

    it('should treat S3 403/404 metadata, SyntaxError, ZodError, and validation errors as fatal', () => {
      expect(checkFatal(new SyntaxError('Unexpected token'))).toBe(true);
      expect(checkFatal(new ZodError([]))).toBe(true);
      expect(
        checkFatal(
          Object.assign(new Error('Access denied'), {
            $metadata: { httpStatusCode: 403 },
          }),
        ),
      ).toBe(true);
      expect(
        checkFatal(new Error('Missing or invalid payload properties')),
      ).toBe(true);
      expect(
        checkFatal(
          Object.assign(new Error('Validation error'), {
            name: 'PrismaClientValidationError',
          }),
        ),
      ).toBe(true);
    });

    it('should treat transient network errors and generic errors as non-fatal', () => {
      expect(
        checkFatal(
          Object.assign(new Error('connect ECONNREFUSED'), {
            code: 'ECONNREFUSED',
          }),
        ),
      ).toBe(false);
      expect(
        checkFatal(
          Object.assign(new Error('connect ETIMEDOUT'), {
            code: 'ETIMEDOUT',
          }),
        ),
      ).toBe(false);
      expect(checkFatal(new Error('Temporary database deadlock'))).toBe(false);
    });
  });
});
