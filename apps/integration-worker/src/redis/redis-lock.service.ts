import { Injectable, Inject, OnApplicationShutdown } from '@nestjs/common';
import Redis from 'ioredis';
import { randomUUID } from 'crypto';
import { REDIS_CLIENT, LOCK_PREFIX, LOCK_TTL_SECONDS } from './redis.constants';
import { LockResult } from './redis.types';
import { AppLogger } from '@enterprise-sync/shared';

const RELEASE_LOCK_LUA = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
else
  return 0
end
`;

@Injectable()
export class RedisLockService implements OnApplicationShutdown {
  constructor(
    @Inject(REDIS_CLIENT) private readonly redisClient: Redis,
    private readonly logger: AppLogger,
  ) {}

  async acquireLock(
    tenantId: string,
    expectedHash: string,
  ): Promise<LockResult> {
    const key = `${LOCK_PREFIX}${tenantId}:${expectedHash}`;
    const token = randomUUID();

    try {
      const result = await this.redisClient.set(
        key,
        token,
        'EX',
        LOCK_TTL_SECONDS,
        'NX',
      );

      if (result === 'OK') {
        return { status: 'ACQUIRED', token };
      }

      return { status: 'COLLISION' };
    } catch (error: unknown) {
      const errorMessage = error instanceof Error ? error.stack : String(error);
      this.logger.error(
        `Failed to acquire lock for tenant: ${tenantId}, hash: ${expectedHash}`,
        errorMessage,
      );
      throw error;
    }
  }

  async releaseLock(
    tenantId: string,
    expectedHash: string,
    token: string,
  ): Promise<void> {
    const key = `${LOCK_PREFIX}${tenantId}:${expectedHash}`;

    try {
      await this.redisClient.eval(RELEASE_LOCK_LUA, 1, key, token);
    } catch (error: unknown) {
      const errorMessage = error instanceof Error ? error.stack : String(error);
      this.logger.warn(
        `Failed to release lock for tenant: ${tenantId}, hash: ${expectedHash}`,
        errorMessage,
      );
    }
  }

  async onApplicationShutdown(): Promise<void> {
    if (
      this.redisClient.status === 'wait' ||
      this.redisClient.status === 'end'
    ) {
      this.redisClient.disconnect();
      return;
    }

    try {
      await this.redisClient.quit();
    } catch {
      this.redisClient.disconnect();
    }
  }
}
