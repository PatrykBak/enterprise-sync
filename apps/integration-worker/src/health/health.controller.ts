import {
  Controller,
  Get,
  Optional,
  ServiceUnavailableException,
} from '@nestjs/common';
import { AppLogger } from '@enterprise-sync/shared';
import { RabbitMQConsumerService } from '../rabbitmq/rabbitmq.service';
import { DatabaseService } from '../database/database.service';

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

    try {
      await this.databaseService.$queryRaw`SELECT 1`;
      databaseConnected = true;
    } catch (error: unknown) {
      this.logger.error(
        'Database readiness check failed',
        error instanceof Error ? error.stack : String(error),
      );
      databaseConnected = false;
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
