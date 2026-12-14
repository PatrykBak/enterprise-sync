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
    const client = new Redis({
      host: configService.get<string>('REDIS_HOST', 'localhost'),
      port: configService.get<number>('REDIS_PORT', 6379),
      password: configService.get<string>('REDIS_PASSWORD'),
      db: configService.get<number>('REDIS_DB', 0),
      retryStrategy: (times: number): number | void => {
        if (times > 10) return undefined;
        return Math.min(times * 100, 3000);
      },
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
