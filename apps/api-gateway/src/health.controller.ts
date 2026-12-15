import {
  Controller,
  Get,
  Inject,
  ServiceUnavailableException,
} from '@nestjs/common';
import { SkipThrottle } from '@nestjs/throttler';
import Redis from 'ioredis';
import { RabbitMQService } from './rabbitmq.service';
import { THROTTLER_REDIS_CLIENT } from './redis.module';
import { JobsRepository } from './jobs/jobs.repository';

const READINESS_PROBE_TIMEOUT_MS = 2000;

@Controller('health')
export class HealthController {
  constructor(
    private readonly rabbitMQService: RabbitMQService,
    @Inject(THROTTLER_REDIS_CLIENT) private readonly throttlerRedis: Redis,
    private readonly jobsRepository: JobsRepository,
  ) {}

  @Get('liveness')
  @SkipThrottle()
  checkLiveness(): { status: string } {
    return { status: 'ok' };
  }

  @Get('readiness')
  @SkipThrottle()
  async checkReadiness(): Promise<{
    status: string;
    details: { rabbitmq: boolean; database: boolean; redis: boolean };
    timestamp: string;
  }> {
    const rabbitConnected = this.rabbitMQService.isConnected();
    const [databaseConnected, redisConnected] = await Promise.all([
      this.checkDatabaseReadiness(),
      this.checkRedisReadiness(),
    ]);

    if (!rabbitConnected || !databaseConnected || !redisConnected) {
      throw new ServiceUnavailableException({
        status: 'error',
        details: {
          rabbitmq: rabbitConnected,
          database: databaseConnected,
          redis: redisConnected,
        },
        timestamp: new Date().toISOString(),
      });
    }

    return {
      status: 'ok',
      details: {
        rabbitmq: true,
        database: true,
        redis: true,
      },
      timestamp: new Date().toISOString(),
    };
  }

  private async checkDatabaseReadiness(): Promise<boolean> {
    try {
      await this.withTimeout(
        this.jobsRepository.ping(),
        'Database readiness check timed out',
      );
      return true;
    } catch {
      return false;
    }
  }

  private async checkRedisReadiness(): Promise<boolean> {
    try {
      const pong = await this.withTimeout(
        this.throttlerRedis.ping(),
        'Redis readiness check timed out',
      );
      return pong === 'PONG';
    } catch {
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
