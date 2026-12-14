import {
  Controller,
  Get,
  Optional,
  ServiceUnavailableException,
} from '@nestjs/common';
import { AppLogger } from '@enterprise-sync/shared';
import { RabbitMQConsumerService } from '../rabbitmq/rabbitmq.service';
import { DatabaseService } from '../database/database.service';

const READINESS_PROBE_TIMEOUT_MS = 2000;

export interface LivenessResponse {
  status: string;
  timestamp: string;
}

export interface ReadinessResponse {
  status: string;
  details: {
    rabbitmq: boolean;
    database: boolean;
  };
  timestamp: string;
}

@Controller('health')
export class HealthController {
  constructor(
    private readonly rabbitMQService: RabbitMQConsumerService,
    private readonly databaseService: DatabaseService,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      undefined,
      HealthController.name,
    ),
  ) {}

  @Get('liveness')
  getLiveness(): LivenessResponse {
    return {
      status: 'ok',
      timestamp: new Date().toISOString(),
    };
  }

  @Get('readiness')
  async getReadiness(): Promise<ReadinessResponse> {
    const rabbitmqConnected = this.rabbitMQService.isConnected();
    let databaseConnected = false;
    let timeoutId: NodeJS.Timeout | undefined;

    try {
      await Promise.race([
        this.databaseService.$queryRaw`SELECT 1`,
        new Promise<never>((_, reject) => {
          timeoutId = setTimeout(
            () => reject(new Error('Database readiness check timed out')),
            READINESS_PROBE_TIMEOUT_MS,
          );
        }),
      ]);
      databaseConnected = true;
    } catch (error: unknown) {
      this.logger.error(
        'Database readiness check failed',
        error instanceof Error ? error.stack : String(error),
      );
      databaseConnected = false;
    } finally {
      if (timeoutId) {
        clearTimeout(timeoutId);
      }
    }

    const isHealthy = rabbitmqConnected && databaseConnected;
    const responsePayload: ReadinessResponse = {
      status: isHealthy ? 'ok' : 'error',
      details: {
        rabbitmq: rabbitmqConnected,
        database: databaseConnected,
      },
      timestamp: new Date().toISOString(),
    };

    if (!isHealthy) {
      throw new ServiceUnavailableException(responsePayload);
    }

    return responsePayload;
  }
}
