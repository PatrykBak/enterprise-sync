import { Inject, Module, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Redis from 'ioredis';
import { AppLogger } from '@enterprise-sync/shared';

export const THROTTLER_REDIS_CLIENT = 'THROTTLER_REDIS_CLIENT';

@Module({
  providers: [
    {
      provide: THROTTLER_REDIS_CLIENT,
      inject: [ConfigService, AppLogger],
      useFactory: (configService: ConfigService, logger: AppLogger): Redis => {
        const rawPassword = configService.get<string>('REDIS_PASSWORD');
        const password =
          rawPassword && rawPassword.trim().length > 0
            ? rawPassword
            : undefined;

        const client = new Redis({
          host: configService.get<string>('REDIS_HOST', 'localhost'),
          port: configService.get<number>('REDIS_PORT', 6379),
          password,
          db: configService.get<number>('REDIS_DB', 0),
          connectTimeout: 5000,
          commandTimeout: 3000,
          retryStrategy: (times: number): number => Math.min(times * 200, 5000),
          // Fail fast on Redis outage instead of buffering rate-limit commands in memory.
          enableOfflineQueue: false,
        });

        client.on('error', (err: Error) => {
          logger.error(`Throttler Redis error: ${err.message}`, err.stack);
        });

        return client;
      },
    },
  ],
  exports: [THROTTLER_REDIS_CLIENT],
})
export class RedisModule implements OnModuleDestroy {
  constructor(
    @Inject(THROTTLER_REDIS_CLIENT) private readonly throttlerRedis: Redis,
  ) {}

  async onModuleDestroy(): Promise<void> {
    try {
      await this.throttlerRedis.quit();
    } catch {
      this.throttlerRedis.disconnect();
    }
  }
}
