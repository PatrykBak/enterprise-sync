import {
  ArgumentsHost,
  Catch,
  ExceptionFilter,
  HttpException,
  HttpStatus,
  Optional,
} from '@nestjs/common';
import type { Request, Response } from 'express';
import { ClsService } from 'nestjs-cls';
import { AppLogger, isValidCorrelationId } from '@enterprise-sync/shared';
import type { JwtPayload } from '../auth/jwt.strategy';

@Catch()
export class HttpExceptionFilter implements ExceptionFilter {
  constructor(
    private readonly clsService: ClsService,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      clsService,
      HttpExceptionFilter.name,
    ),
  ) {}

  catch(exception: unknown, host: ArgumentsHost): void {
    const ctx = host.switchToHttp();
    const response = ctx.getResponse<Response>();
    const request = ctx.getRequest<Request>();

    if (response.headersSent) {
      return;
    }

    let correlationId: string | undefined;
    try {
      correlationId = this.clsService.get<string>('correlationId');
    } catch {
      correlationId = undefined;
    }

    if (!correlationId) {
      const headerCorrelation = request.headers['x-correlation-id'];
      const candidate = Array.isArray(headerCorrelation)
        ? headerCorrelation[0]
        : headerCorrelation;
      correlationId = isValidCorrelationId(candidate)
        ? candidate.trim()
        : 'not-provided';
    }

    const authenticatedUser = request.user as JwtPayload | undefined;
    const tenantId = authenticatedUser?.tenantId;

    if (!(exception instanceof HttpException)) {
      const stack =
        exception instanceof Error ? exception.stack : String(exception);
      this.logger.error(
        `Unhandled exception [${request.method} ${request.url}]`,
        stack,
      );

      response.status(HttpStatus.INTERNAL_SERVER_ERROR).json({
        statusCode: HttpStatus.INTERNAL_SERVER_ERROR,
        timestamp: new Date().toISOString(),
        path: request.url,
        error: 'Internal server error',
        correlationId,
        ...(tenantId ? { tenantId } : {}),
      });
      return;
    }

    const status = exception.getStatus();
    const exceptionResponse = exception.getResponse();

    // Preserve structured readiness probe payloads (e.g. 503 with dependency details).
    const requestPath = request.url.split('?')[0];
    if (
      requestPath === '/health/readiness' &&
      status === Number(HttpStatus.SERVICE_UNAVAILABLE) &&
      typeof exceptionResponse === 'object' &&
      exceptionResponse !== null &&
      'details' in exceptionResponse
    ) {
      response.status(status).json(exceptionResponse);
      return;
    }

    let errorMessages: string | string[] = 'Internal server error';

    if (typeof exceptionResponse === 'string') {
      errorMessages = exceptionResponse;
    } else if (
      typeof exceptionResponse === 'object' &&
      exceptionResponse !== null
    ) {
      if ('message' in exceptionResponse) {
        const resMessage = (exceptionResponse as { message: unknown }).message;
        errorMessages = Array.isArray(resMessage)
          ? (resMessage as string[])
          : String(resMessage);
      } else if ('error' in exceptionResponse) {
        errorMessages = String((exceptionResponse as { error: unknown }).error);
      }
    }

    const logMessage = `HTTP Status: ${status} [${request.method} ${request.url}] - Error: ${JSON.stringify(errorMessages)}`;

    if (status >= 500) {
      this.logger.error(logMessage, exception.stack);
    } else {
      this.logger.warn(logMessage);
    }

    // Never leak internal details for unexpected 5xx errors.
    const errorForResponse =
      status >= Number(HttpStatus.INTERNAL_SERVER_ERROR)
        ? 'Internal server error'
        : Array.isArray(errorMessages)
          ? errorMessages.join(', ')
          : errorMessages;

    const existingJobId =
      typeof exceptionResponse === 'object' &&
      exceptionResponse !== null &&
      'jobId' in exceptionResponse &&
      typeof (exceptionResponse as { jobId: unknown }).jobId === 'string'
        ? (exceptionResponse as { jobId: string }).jobId
        : undefined;

    response.status(status).json({
      statusCode: status,
      timestamp: new Date().toISOString(),
      path: request.url,
      error: errorForResponse,
      correlationId,
      ...(tenantId ? { tenantId } : {}),
      ...(existingJobId ? { jobId: existingJobId } : {}),
    });
  }
}
