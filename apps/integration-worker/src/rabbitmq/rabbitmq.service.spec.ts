import { Readable } from 'node:stream';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { JobStatus } from '@prisma/client';
import type { ConsumeMessage } from 'amqplib';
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

  const validFileId = '11111111-1111-4111-8111-111111111111';
  const validPayload = {
    fileId: validFileId,
    objectKey: `tenants/tenant-a/transactions/${validFileId}/data.ndjson`,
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

  it('should route message directly to DLQ when objectKey does not match tenant prefix', async () => {
    const msg = makeMessage({
      ...validPayload,
      objectKey: 'tenants/other-tenant/transactions/file/data.ndjson',
    });

    await invokeProcessMessage(msg);

    expect(acquireLockMock).not.toHaveBeenCalled();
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
      validFileId,
      validFileId,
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

    expect(closeDuplicateJobMock).toHaveBeenCalledWith(validFileId);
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
});
