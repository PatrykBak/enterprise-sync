import type Redis from 'ioredis';
import type { AppLogger } from '@enterprise-sync/shared';
import { RedisLockService } from './redis-lock.service';
import { LOCK_PREFIX, LOCK_TTL_SECONDS } from './redis.constants';

describe('RedisLockService', () => {
  let service: RedisLockService;
  let redisClient: {
    set: jest.Mock;
    eval: jest.Mock;
    quit: jest.Mock;
    disconnect: jest.Mock;
    status: string;
  };
  let logger: {
    error: jest.Mock;
    warn: jest.Mock;
  };

  beforeEach(() => {
    redisClient = {
      set: jest.fn(),
      eval: jest.fn(),
      quit: jest.fn().mockResolvedValue('OK'),
      disconnect: jest.fn(),
      status: 'ready',
    };
    logger = {
      error: jest.fn(),
      warn: jest.fn(),
    };

    service = new RedisLockService(
      redisClient as unknown as Redis,
      logger as unknown as AppLogger,
    );
  });

  describe('acquireLock', () => {
    it('should acquire lock with NX and EX 300 and return token when Redis returns OK', async () => {
      redisClient.set.mockResolvedValueOnce('OK');

      const result = await service.acquireLock('tenant-a', 'hash-123');

      expect(result.status).toBe('ACQUIRED');
      expect(result).toHaveProperty('token');
      if (result.status === 'ACQUIRED') {
        expect(typeof result.token).toBe('string');
        expect(result.token.length).toBeGreaterThan(0);
        expect(redisClient.set).toHaveBeenCalledWith(
          `${LOCK_PREFIX}tenant-a:hash-123`,
          result.token,
          'EX',
          LOCK_TTL_SECONDS,
          'NX',
        );
      }
      expect(LOCK_TTL_SECONDS).toBe(300);
    });

    it('should return COLLISION when lock already exists (Redis returns null)', async () => {
      redisClient.set.mockResolvedValueOnce(null);

      const result = await service.acquireLock('tenant-a', 'hash-123');

      expect(result).toEqual({ status: 'COLLISION' });
    });

    it('should log error and rethrow when Redis set fails', async () => {
      redisClient.set.mockRejectedValueOnce(new Error('Redis down'));

      await expect(service.acquireLock('tenant-a', 'hash-123')).rejects.toThrow(
        'Redis down',
      );
      expect(logger.error).toHaveBeenCalledTimes(1);
    });
  });

  describe('releaseLock', () => {
    it('should execute Lua compare-and-delete script with key and owner token', async () => {
      redisClient.eval.mockResolvedValueOnce(1);

      await service.releaseLock('tenant-a', 'hash-123', 'owner-token-1');

      expect(redisClient.eval).toHaveBeenCalledTimes(1);
      const [luaScript, numKeys, key, token] = redisClient.eval.mock
        .calls[0] as [string, number, string, string];
      expect(luaScript).toContain('redis.call("get", KEYS[1]) == ARGV[1]');
      expect(luaScript).toContain('redis.call("del", KEYS[1])');
      expect(numKeys).toBe(1);
      expect(key).toBe(`${LOCK_PREFIX}tenant-a:hash-123`);
      expect(token).toBe('owner-token-1');
    });

    it('should log warning and not throw if Lua eval fails', async () => {
      redisClient.eval.mockRejectedValueOnce(new Error('Eval failed'));

      await expect(
        service.releaseLock('tenant-a', 'hash-123', 'owner-token-1'),
      ).resolves.toBeUndefined();
      expect(logger.warn).toHaveBeenCalledTimes(1);
    });
  });

  describe('onApplicationShutdown', () => {
    it('should disconnect directly when lazyConnect client is still in wait state', async () => {
      redisClient.status = 'wait';

      await service.onApplicationShutdown();

      expect(redisClient.disconnect).toHaveBeenCalledTimes(1);
      expect(redisClient.quit).not.toHaveBeenCalled();
    });

    it('should quit gracefully when client is connected and fall back to disconnect on error', async () => {
      redisClient.status = 'ready';
      await service.onApplicationShutdown();
      expect(redisClient.quit).toHaveBeenCalledTimes(1);

      redisClient.quit.mockRejectedValueOnce(new Error('Already closed'));
      await service.onApplicationShutdown();
      expect(redisClient.disconnect).toHaveBeenCalledTimes(1);
    });
  });
});
