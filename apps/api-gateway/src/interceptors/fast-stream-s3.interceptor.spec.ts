import {
  BadRequestException,
  ConflictException,
  type CallHandler,
  type ExecutionContext,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import type { S3Client } from '@aws-sdk/client-s3';
import { lastValueFrom, of } from 'rxjs';
import type { AppLogger } from '@enterprise-sync/shared';
import type { JobsRepository } from '../jobs/jobs.repository';
import { FastStreamToS3Interceptor } from './fast-stream-s3.interceptor';

describe('FastStreamToS3Interceptor', () => {
  let interceptor: FastStreamToS3Interceptor;
  let findActiveJobByHashMock: jest.Mock;

  beforeEach(() => {
    findActiveJobByHashMock = jest.fn().mockResolvedValue(null);
    const s3Client = { send: jest.fn() } as unknown as S3Client;
    const configService = {
      getOrThrow: jest.fn().mockReturnValue('transactions-bucket'),
    } as unknown as ConfigService;
    const jobsRepository = {
      findActiveJobByHash: findActiveJobByHashMock,
    } as unknown as JobsRepository;
    const logger = {
      log: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
    } as unknown as AppLogger;

    interceptor = new FastStreamToS3Interceptor(
      s3Client,
      configService,
      jobsRepository,
      logger,
    );
  });

  const createHttpContext = (
    headers: Record<string, string>,
  ): ExecutionContext =>
    ({
      switchToHttp: () => ({
        getRequest: () => ({
          headers,
          user: { sub: 'tenant-a', tenantId: 'tenant-a', role: 'admin' },
        }),
      }),
    }) as unknown as ExecutionContext;

  it('should reject invalid X-Expected-Hash format before starting Busboy', () => {
    const context = createHttpContext({
      'content-type': 'multipart/form-data; boundary=---123',
      'x-expected-hash': 'not-a-sha256-digest',
    });
    const next: CallHandler = { handle: () => of('ok') };

    expect(() => interceptor.intercept(context, next)).toThrow(
      BadRequestException,
    );
  });

  it('should throw 409 Conflict with existing jobId before uploading to S3 when duplicate hash exists', async () => {
    const validHash = 'A'.repeat(64);
    findActiveJobByHashMock.mockResolvedValueOnce({
      id: 'existing-job-id-1',
      fileId: 'existing-job-id-1',
      status: 'COMPLETED',
    });

    const context = createHttpContext({
      'content-type': 'multipart/form-data; boundary=---123',
      'x-expected-hash': `sha256:${validHash}`,
    });
    const next: CallHandler = { handle: () => of('ok') };

    let caughtError: unknown;
    try {
      await lastValueFrom(interceptor.intercept(context, next));
    } catch (error: unknown) {
      caughtError = error;
    }

    expect(caughtError).toBeInstanceOf(ConflictException);
    expect((caughtError as ConflictException).getResponse()).toMatchObject({
      jobId: 'existing-job-id-1',
    });
    expect(findActiveJobByHashMock).toHaveBeenCalledWith(
      'tenant-a',
      'a'.repeat(64),
    );
  });

  it('should sanitize path traversal and overly long filenames', () => {
    const sanitizer = interceptor as unknown as {
      sanitizeFilename: (name: string | undefined) => string;
    };

    const sanitizedTraversal = sanitizer.sanitizeFilename(
      '..\\..\\etc/passwd?name=test.ndjson',
    );
    expect(sanitizedTraversal).not.toContain('..');
    expect(sanitizedTraversal).not.toContain('/');
    expect(sanitizedTraversal).not.toContain('\\');

    const longName = `${'a'.repeat(150)}.ndjson`;
    expect(sanitizer.sanitizeFilename(longName).length).toBeLessThanOrEqual(
      100,
    );
  });
});
