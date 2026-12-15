import {
  ConflictException,
  NotFoundException,
  ServiceUnavailableException,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { S3Client, DeleteObjectCommand } from '@aws-sdk/client-s3';
import type { AppLogger } from '@enterprise-sync/shared';
import { AppService } from './app.service';
import type { RabbitMQService } from './rabbitmq.service';
import type { JobsRepository } from './jobs/jobs.repository';
import type { S3UploadResult } from './s3-upload-result.interface';

describe('AppService', () => {
  let appService: AppService;
  let s3SendMock: jest.Mock;
  let publishMock: jest.Mock;
  let createPendingJobMock: jest.Mock;
  let deletePendingJobMock: jest.Mock;
  let findJobByIdForTenantMock: jest.Mock;

  const uploadedFile: S3UploadResult = {
    status: 'accepted',
    fileId: '11111111-1111-4111-8111-111111111111',
    sha256: 'a'.repeat(64),
    message: 'File accepted',
    objectKey:
      'tenants/tenant-a/transactions/11111111-1111-4111-8111-111111111111/data.ndjson',
  };

  beforeEach(() => {
    s3SendMock = jest.fn().mockResolvedValue({});
    publishMock = jest.fn().mockResolvedValue(undefined);
    createPendingJobMock = jest.fn().mockResolvedValue({ created: true });
    deletePendingJobMock = jest.fn().mockResolvedValue(undefined);
    findJobByIdForTenantMock = jest.fn().mockResolvedValue(null);

    const s3Client = { send: s3SendMock } as unknown as S3Client;
    const configService = {
      getOrThrow: jest.fn().mockReturnValue('transactions-bucket'),
    } as unknown as ConfigService;
    const rabbitMQService = {
      publish: publishMock,
    } as unknown as RabbitMQService;
    const jobsRepository = {
      createPendingJob: createPendingJobMock,
      deletePendingJob: deletePendingJobMock,
      findJobByIdForTenant: findJobByIdForTenantMock,
    } as unknown as JobsRepository;
    const logger = {
      log: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
    } as unknown as AppLogger;

    appService = new AppService(
      s3Client,
      configService,
      rabbitMQService,
      jobsRepository,
      logger,
    );
  });

  it('should persist pending job, publish SyncJobPayload to RabbitMQ, and return jobId', async () => {
    const jobId = await appService.processSyncTransaction(
      uploadedFile,
      uploadedFile.sha256,
      'corr-123',
      'tenant-a',
    );

    expect(jobId).toBe(uploadedFile.fileId);
    expect(createPendingJobMock).toHaveBeenCalledWith(
      uploadedFile.fileId,
      'tenant-a',
      uploadedFile.sha256,
    );
    expect(publishMock).toHaveBeenCalledWith(
      expect.objectContaining({
        fileId: uploadedFile.fileId,
        objectKey: uploadedFile.objectKey,
        bucket: 'transactions-bucket',
        expectedHash: uploadedFile.sha256,
        correlationId: 'corr-123',
        tenantId: 'tenant-a',
      }),
      'corr-123',
    );
  });

  it('should rollback S3 object and throw 409 Conflict when createPendingJob hits a duplicate', async () => {
    createPendingJobMock.mockResolvedValueOnce({
      created: false,
      existingJobId: 'existing-job-999',
    });

    await expect(
      appService.processSyncTransaction(
        uploadedFile,
        uploadedFile.sha256,
        'corr-123',
        'tenant-a',
      ),
    ).rejects.toThrow(ConflictException);

    expect(publishMock).not.toHaveBeenCalled();
    expect(s3SendMock).toHaveBeenCalledWith(
      expect.any(DeleteObjectCommand),
      expect.objectContaining({
        abortSignal: expect.any(AbortSignal) as AbortSignal,
      }),
    );
  });

  it('should rollback S3 object and rethrow if createPendingJob fails unexpectedly', async () => {
    createPendingJobMock.mockRejectedValueOnce(
      new Error('PG connection error'),
    );

    await expect(
      appService.processSyncTransaction(
        uploadedFile,
        uploadedFile.sha256,
        'corr-123',
        'tenant-a',
      ),
    ).rejects.toThrow('PG connection error');

    expect(publishMock).not.toHaveBeenCalled();
    expect(s3SendMock).toHaveBeenCalledWith(
      expect.any(DeleteObjectCommand),
      expect.objectContaining({
        abortSignal: expect.any(AbortSignal) as AbortSignal,
      }),
    );
  });

  it('should rollback S3 object and delete pending job when RabbitMQ publish fails', async () => {
    publishMock.mockRejectedValueOnce(new Error('Broker down'));

    await expect(
      appService.processSyncTransaction(
        uploadedFile,
        uploadedFile.sha256,
        'corr-123',
        'tenant-a',
      ),
    ).rejects.toThrow(ServiceUnavailableException);

    expect(s3SendMock).toHaveBeenCalledWith(
      expect.any(DeleteObjectCommand),
      expect.objectContaining({
        abortSignal: expect.any(AbortSignal) as AbortSignal,
      }),
    );
    expect(deletePendingJobMock).toHaveBeenCalledWith(uploadedFile.fileId);
  });

  describe('getSyncJobStatus', () => {
    it('should return explicit SyncJobStatusDto without internal columns', async () => {
      const createdAt = new Date('2026-12-14T19:00:00.000Z');
      const updatedAt = new Date('2026-12-14T19:01:00.000Z');
      findJobByIdForTenantMock.mockResolvedValueOnce({
        id: uploadedFile.fileId,
        fileId: uploadedFile.fileId,
        tenantId: 'tenant-a',
        expectedHash: 'secret-internal-hash',
        status: 'COMPLETED',
        processedCount: 42,
        skippedCount: 3,
        createdAt,
        updatedAt,
      });

      const result = await appService.getSyncJobStatus(
        uploadedFile.fileId,
        'tenant-a',
      );

      expect(findJobByIdForTenantMock).toHaveBeenCalledWith(
        uploadedFile.fileId,
        'tenant-a',
      );
      expect(result).toEqual({
        jobId: uploadedFile.fileId,
        status: 'COMPLETED',
        processedCount: 42,
        skippedCount: 3,
        createdAt: '2026-12-14T19:00:00.000Z',
        updatedAt: '2026-12-14T19:01:00.000Z',
      });
      expect(Object.keys(result).sort()).toEqual([
        'createdAt',
        'jobId',
        'processedCount',
        'skippedCount',
        'status',
        'updatedAt',
      ]);
    });

    it('should throw NotFoundException when job does not exist or belongs to another tenant', async () => {
      findJobByIdForTenantMock.mockResolvedValueOnce(null);

      await expect(
        appService.getSyncJobStatus(uploadedFile.fileId, 'tenant-b'),
      ).rejects.toThrow(NotFoundException);
    });
  });
});
