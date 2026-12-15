import {
  ArgumentsHost,
  BadRequestException,
  ConflictException,
  HttpStatus,
  InternalServerErrorException,
  ServiceUnavailableException,
} from '@nestjs/common';
import type { ClsService } from 'nestjs-cls';
import type { AppLogger } from '@enterprise-sync/shared';
import { HttpExceptionFilter } from './http-exception.filter';

describe('HttpExceptionFilter (AllExceptionsFilter)', () => {
  let filter: HttpExceptionFilter;
  let clsService: { get: jest.Mock };
  let logger: { error: jest.Mock; warn: jest.Mock };
  let statusMock: jest.Mock;
  let jsonMock: jest.Mock<void, [unknown]>;

  const createHost = (overrides?: {
    headersSent?: boolean;
    headers?: Record<string, string>;
    user?: { tenantId?: string };
    url?: string;
  }): ArgumentsHost => {
    jsonMock = jest.fn<void, [unknown]>();
    statusMock = jest.fn().mockReturnValue({ json: jsonMock });

    const response = {
      headersSent: overrides?.headersSent ?? false,
      status: statusMock,
    };

    const request = {
      method: 'POST',
      url: overrides?.url ?? '/api/sync-transactions',
      headers: overrides?.headers ?? {},
      user: overrides?.user,
    };

    return {
      switchToHttp: () => ({
        getResponse: () => response,
        getRequest: () => request,
      }),
    } as unknown as ArgumentsHost;
  };

  beforeEach(() => {
    clsService = {
      get: jest.fn().mockReturnValue('cls-corr-123'),
    };
    logger = {
      error: jest.fn(),
      warn: jest.fn(),
    };
    filter = new HttpExceptionFilter(
      clsService as unknown as ClsService,
      logger as unknown as AppLogger,
    );
  });

  it('should mask unexpected non-HttpException errors as 500 Internal server error', () => {
    const host = createHost({ user: { tenantId: 'tenant-a' } });

    filter.catch(new Error('Database credentials: secret-pass'), host);

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(jsonMock).toHaveBeenCalledWith(
      expect.objectContaining({
        statusCode: 500,
        path: '/api/sync-transactions',
        error: 'Internal server error',
        correlationId: 'cls-corr-123',
        tenantId: 'tenant-a',
      }),
    );
    expect(JSON.stringify(jsonMock.mock.calls[0]?.[0])).not.toContain(
      'secret-pass',
    );
    expect(logger.error).toHaveBeenCalledTimes(1);
  });

  it('should mask 500 HttpException messages as Internal server error', () => {
    const host = createHost();

    filter.catch(
      new InternalServerErrorException('Sensitive internal stack detail'),
      host,
    );

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.INTERNAL_SERVER_ERROR);
    expect(jsonMock).toHaveBeenCalledWith(
      expect.objectContaining({
        statusCode: 500,
        error: 'Internal server error',
      }),
    );
    expect(JSON.stringify(jsonMock.mock.calls[0]?.[0])).not.toContain(
      'Sensitive internal stack detail',
    );
  });

  it('should preserve structured JSON payload for 503 readiness responses', () => {
    const host = createHost({ url: '/health/readiness' });
    const readinessPayload = {
      status: 'error',
      details: {
        rabbitmq: false,
        database: true,
        redis: true,
      },
      timestamp: '2026-12-14T20:00:00.000Z',
    };

    filter.catch(new ServiceUnavailableException(readinessPayload), host);

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.SERVICE_UNAVAILABLE);
    expect(jsonMock).toHaveBeenCalledWith(readinessPayload);
  });

  it('should mask non-readiness 503 exceptions as Internal server error', () => {
    const host = createHost();

    filter.catch(
      new ServiceUnavailableException({
        statusCode: 503,
        message: 'Broker temporarily unavailable',
        details: { internal: 'leak' },
      }),
      host,
    );

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.SERVICE_UNAVAILABLE);
    expect(jsonMock).toHaveBeenCalledWith(
      expect.objectContaining({
        statusCode: 503,
        error: 'Internal server error',
        correlationId: 'cls-corr-123',
      }),
    );
  });

  it('should preserve jobId on 409 ConflictException responses', () => {
    const host = createHost({ user: { tenantId: 'tenant-a' } });

    filter.catch(
      new ConflictException({
        statusCode: 409,
        message: 'Duplicate file upload',
        jobId: '11111111-1111-4111-8111-111111111111',
      }),
      host,
    );

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.CONFLICT);
    expect(jsonMock).toHaveBeenCalledWith(
      expect.objectContaining({
        statusCode: 409,
        error: 'Duplicate file upload',
        jobId: '11111111-1111-4111-8111-111111111111',
        tenantId: 'tenant-a',
      }),
    );
  });

  it('should join array validation messages and fall back to valid x-correlation-id header', () => {
    clsService.get.mockImplementation(() => {
      throw new Error('No CLS context');
    });
    const host = createHost({
      headers: { 'x-correlation-id': 'hdr-corr-456' },
    });

    filter.catch(
      new BadRequestException(['field1 invalid', 'field2 missing']),
      host,
    );

    expect(statusMock).toHaveBeenCalledWith(HttpStatus.BAD_REQUEST);
    expect(jsonMock).toHaveBeenCalledWith(
      expect.objectContaining({
        statusCode: 400,
        error: 'field1 invalid, field2 missing',
        correlationId: 'hdr-corr-456',
      }),
    );
  });

  it('should return early when response headers were already sent', () => {
    const host = createHost({ headersSent: true });

    filter.catch(new BadRequestException('Too late'), host);

    expect(statusMock).not.toHaveBeenCalled();
    expect(jsonMock).not.toHaveBeenCalled();
  });
});
