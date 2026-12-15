import { Test, TestingModule } from '@nestjs/testing';
import {
  BadRequestException,
  NotFoundException,
  ServiceUnavailableException,
  UnauthorizedException,
} from '@nestjs/common';
import type { Request } from 'express';
import { ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { AppController } from './app.controller';
import { AppService, type SyncJobStatusDto } from './app.service';
import { S3_CLIENT_TOKEN } from './s3.module';
import type { S3UploadResult } from './s3-upload-result.interface';

describe('AppController', () => {
  let appController: AppController;
  let appService: jest.Mocked<AppService>;

  const mockClsService = {
    get: jest.fn().mockReturnValue('test-correlation-id'),
  };

  const mockAppService = {
    processSyncTransaction: jest.fn(),
    getSyncJobStatus: jest.fn(),
  };

  const mockS3Client = {
    send: jest.fn(),
  };

  const mockConfigService = {
    getOrThrow: jest.fn().mockReturnValue('transactions-bucket'),
  };

  const validMockFile: S3UploadResult = {
    status: 'accepted',
    fileId: '11111111-1111-4111-8111-111111111111',
    sha256: 'hash-123',
    message: 'File accepted',
    objectKey:
      'tenants/tenant-a/transactions/11111111-1111-4111-8111-111111111111/file.ndjson',
  };

  const validRequest = {
    user: { sub: 'tenant-a', tenantId: 'tenant-a', role: 'admin' },
  } as unknown as Request;

  beforeEach(async () => {
    const moduleRef: TestingModule = await Test.createTestingModule({
      controllers: [AppController],
      providers: [
        { provide: AppService, useValue: mockAppService },
        { provide: ClsService, useValue: mockClsService },
        { provide: S3_CLIENT_TOKEN, useValue: mockS3Client },
        { provide: ConfigService, useValue: mockConfigService },
      ],
    }).compile();

    appController = moduleRef.get<AppController>(AppController);
    appService = moduleRef.get(AppService);

    jest.clearAllMocks();
    mockClsService.get.mockReturnValue('test-correlation-id');
    mockAppService.processSyncTransaction.mockResolvedValue(
      validMockFile.fileId,
    );
  });

  describe('syncTransactions', () => {
    it('should throw BadRequestException if file was not uploaded', async () => {
      await expect(
        appController.syncTransactions(
          undefined as unknown as S3UploadResult,
          'valid-hash',
          validRequest,
        ),
      ).rejects.toThrow(BadRequestException);
    });

    it('should throw BadRequestException if x-expected-hash header is missing', async () => {
      await expect(
        appController.syncTransactions(validMockFile, undefined, validRequest),
      ).rejects.toThrow(BadRequestException);
    });

    it('should throw UnauthorizedException if authenticated tenant context is missing', async () => {
      await expect(
        appController.syncTransactions(
          validMockFile,
          'valid-hash',
          {} as Request,
        ),
      ).rejects.toThrow(UnauthorizedException);
    });

    it('should delegate to appService and return accepted status with jobId when request is valid', async () => {
      const result = await appController.syncTransactions(
        validMockFile,
        'valid-hash',
        validRequest,
      );

      expect(result).toEqual({
        status: 'accepted',
        jobId: validMockFile.fileId,
        correlationId: 'test-correlation-id',
      });

      expect(appService.processSyncTransaction).toHaveBeenCalledWith(
        validMockFile,
        'hash-123',
        'test-correlation-id',
        'tenant-a',
      );
    });

    it('should propagate ServiceUnavailableException from appService when downstream broker fails', async () => {
      appService.processSyncTransaction.mockRejectedValueOnce(
        new ServiceUnavailableException('Downstream broker unavailable'),
      );

      await expect(
        appController.syncTransactions(
          validMockFile,
          'valid-hash',
          validRequest,
        ),
      ).rejects.toThrow(ServiceUnavailableException);
    });
  });

  describe('getSyncJobStatus', () => {
    it('should return job status DTO for authenticated tenant', async () => {
      const dto: SyncJobStatusDto = {
        jobId: validMockFile.fileId,
        status: 'COMPLETED',
        processedCount: 10,
        skippedCount: 2,
        createdAt: '2026-12-14T20:00:00.000Z',
        updatedAt: '2026-12-14T20:01:00.000Z',
      };
      mockAppService.getSyncJobStatus.mockResolvedValueOnce(dto);

      const userRequest = {
        user: { sub: 'tenant-b', tenantId: 'tenant-b', role: 'user' },
      } as unknown as Request;

      const result = await appController.getSyncJobStatus(
        validMockFile.fileId,
        userRequest,
      );

      expect(result).toEqual(dto);
      expect(appService.getSyncJobStatus).toHaveBeenCalledWith(
        validMockFile.fileId,
        'tenant-b',
      );
    });

    it('should throw UnauthorizedException when tenant context is missing', async () => {
      await expect(
        appController.getSyncJobStatus(validMockFile.fileId, {} as Request),
      ).rejects.toThrow(UnauthorizedException);
    });

    it('should propagate NotFoundException when job does not exist for tenant', async () => {
      mockAppService.getSyncJobStatus.mockRejectedValueOnce(
        new NotFoundException('Job not found'),
      );

      await expect(
        appController.getSyncJobStatus(validMockFile.fileId, validRequest),
      ).rejects.toThrow(NotFoundException);
    });
  });
});
