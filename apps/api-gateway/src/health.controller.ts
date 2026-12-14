import {
  Controller,
  Get,
  Inject,
  ServiceUnavailableException,
} from '@nestjs/common';
import { SkipThrottle } from '@nestjs/throttler';
import Redis from 'ioredis';
import { RabbitMQService } from './rabbitmq.service';
import { THROTTLER_REDIS_CLIENT } from './throttler-redis.constants';

const READINESS_PROBE_TIMEOUT_MS = 2000;

@Controller('health')
export class HealthController {
  constructor(
    private readonly rabbitMQService: RabbitMQService,
    @Inject(THROTTLER_REDIS_CLIENT) private readonly throttlerRedis: Redis,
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
    details: { rabbitmq: boolean; redis: boolean };
    timestamp: string;
  }> {
    const rabbitConnected = this.rabbitMQService.isConnected();
    let redisConnected = false;
    let timeoutId: NodeJS.Timeout | undefined;

    try {
      const pong = await Promise.race([
        this.throttlerRedis.ping(),
        new Promise<never>((_, reject) => {
          timeoutId = setTimeout(
            () => reject(new Error('Redis readiness check timed out')),
            READINESS_PROBE_TIMEOUT_MS,
          );
        }),
      ]);
      redisConnected = pong === 'PONG';
    } catch {
      redisConnected = false;
    } finally {
      if (timeoutId) {
        clearTimeout(timeoutId);
      }
    }

    if (!rabbitConnected || !redisConnected) {
      throw new ServiceUnavailableException({
        status: 'error',
        details: {
          rabbitmq: rabbitConnected,
          redis: redisConnected,
        },
        timestamp: new Date().toISOString(),
      });
    }

    return {
      status: 'ok',
      details: {
        rabbitmq: true,
        redis: true,
      },
      timestamp: new Date().toISOString(),
    };
  }
}
