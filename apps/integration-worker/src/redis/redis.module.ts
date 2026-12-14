import { Module, Global, Provider } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import Redis from 'ioredis';
import { AppLogger } from '@enterprise-sync/shared';
import { REDIS_CLIENT } from './redis.constants';
import { RedisLockService } from './redis-lock.service';

const redisClientProvider: Provider = {
  provide: REDIS_CLIENT,
  inject: [ConfigService, AppLogger],
  useFactory: (configService: ConfigService, logger: AppLogger): Redis => {
    const rawPassword = configService.get<string>('REDIS_PASSWORD');
    const password =
      rawPassword && rawPassword.trim().length > 0 ? rawPassword : undefined;

    const client = new Redis({
      host: configService.get<string>('REDIS_HOST', 'localhost'),
      port: configService.get<number>('REDIS_PORT', 6379),
      password,
      db: configService.get<number>('REDIS_DB', 0),
      connectTimeout: 5000,
      commandTimeout: 3000,
      retryStrategy: (times: number): number => Math.min(times * 200, 5000),
      maxRetriesPerRequest: 3,
      enableReadyCheck: true,
      lazyConnect: true,
    });

    client.on('error', (err: Error) => {
      logger.error(`Worker Redis client error: ${err.message}`, err.stack);
    });

    return client;
  },
};

@Global()
@Module({
  providers: [redisClientProvider, RedisLockService],
  exports: [REDIS_CLIENT, RedisLockService],
})
export class RedisModule {}
