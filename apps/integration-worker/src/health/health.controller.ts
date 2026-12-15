import {
  Controller,
  Get,
  Inject,
  Optional,
  ServiceUnavailableException,
} from '@nestjs/common';
import type Redis from 'ioredis';
import { AppLogger } from '@enterprise-sync/shared';
import { RabbitMQConsumerService } from '../rabbitmq/rabbitmq.service';
import { DatabaseService } from '../database/database.service';
import { REDIS_CLIENT } from '../redis/redis.constants';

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
    redis: boolean;
  };
  timestamp: string;
}

@Controller('health')
export class HealthController {
  constructor(
    private readonly rabbitMQService: RabbitMQConsumerService,
    private readonly databaseService: DatabaseService,
    @Inject(REDIS_CLIENT) private readonly redisClient: Redis,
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
    const [databaseConnected, redisConnected] = await Promise.all([
      this.checkDatabaseReadiness(),
      this.checkRedisReadiness(),
    ]);

    const isHealthy = rabbitmqConnected && databaseConnected && redisConnected;
    const responsePayload: ReadinessResponse = {
      status: isHealthy ? 'ok' : 'error',
      details: {
        rabbitmq: rabbitmqConnected,
        database: databaseConnected,
        redis: redisConnected,
      },
      timestamp: new Date().toISOString(),
    };

    if (!isHealthy) {
      throw new ServiceUnavailableException(responsePayload);
    }

    return responsePayload;
  }

  private async checkDatabaseReadiness(): Promise<boolean> {
    try {
      await this.withTimeout(
        this.databaseService.$queryRaw`SELECT 1`,
        'Database readiness check timed out',
      );
      return true;
    } catch (error: unknown) {
      this.logger.error(
        'Database readiness check failed',
        error instanceof Error ? error.stack : String(error),
      );
      return false;
    }
  }

  private async checkRedisReadiness(): Promise<boolean> {
    try {
      const pong = await this.withTimeout(
        this.redisClient.ping(),
        'Redis readiness check timed out',
      );
      return pong === 'PONG';
    } catch (error: unknown) {
      this.logger.error(
        'Redis readiness check failed',
        error instanceof Error ? error.stack : String(error),
      );
      return false;
    }
  }

  private async withTimeout<T>(
    operation: Promise<T>,
    timeoutMessage: string,
  ): Promise<T> {
    let timeoutId: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        operation,
        new Promise<never>((_, reject) => {
          timeoutId = setTimeout(
            () => reject(new Error(timeoutMessage)),
            READINESS_PROBE_TIMEOUT_MS,
          );
        }),
      ]);
    } finally {
      if (timeoutId) {
        clearTimeout(timeoutId);
      }
    }
  }
}
