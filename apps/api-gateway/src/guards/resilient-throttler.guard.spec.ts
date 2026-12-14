import type { ExecutionContext } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import {
  ThrottlerException,
  type ThrottlerRequest,
  type ThrottlerStorage,
} from '@nestjs/throttler';
import type { AppLogger } from '@enterprise-sync/shared';
import { ResilientThrottlerGuard } from './resilient-throttler.guard';

describe('ResilientThrottlerGuard', () => {
  const createContext = (): ExecutionContext => {
    const req = { ip: '127.0.0.1', headers: {} };
    const res = { header: jest.fn() };
    return {
      getClass: () => class TestController {},
      getHandler: () => function testHandler() {},
      switchToHttp: () => ({
        getRequest: () => req,
        getResponse: () => res,
      }),
    } as unknown as ExecutionContext;
  };

  const createRequestProps = (context: ExecutionContext): ThrottlerRequest => ({
    context,
    limit: 10,
    ttl: 60000,
    throttler: { name: 'default', limit: 10, ttl: 60000 },
    blockDuration: 60000,
    getTracker: () => Promise.resolve('127.0.0.1'),
    generateKey: (_ctx, suffix, name) => `${name}:${suffix}`,
  });

  class TestableResilientThrottlerGuard extends ResilientThrottlerGuard {
    runHandleRequest(props: ThrottlerRequest): Promise<boolean> {
      return this.handleRequest(props);
    }
  }

  it('should allow request when storage increment succeeds below limit', async () => {
    const storage: ThrottlerStorage = {
      increment: jest.fn().mockResolvedValue({
        totalHits: 1,
        timeToExpire: 60,
        isBlocked: false,
        timeToBlockExpire: 0,
      }),
    };
    const logger = { warn: jest.fn() } as unknown as AppLogger;
    const guard = new TestableResilientThrottlerGuard(
      { throttlers: [{ ttl: 60000, limit: 10 }] },
      storage,
      new Reflector(),
      logger,
    );
    await guard.onModuleInit();

    const allowed = await guard.runHandleRequest(
      createRequestProps(createContext()),
    );

    expect(allowed).toBe(true);
    expect(logger.warn).not.toHaveBeenCalled();
  });

  it('should rethrow ThrottlerException (429) when rate limit is exceeded', async () => {
    const storage: ThrottlerStorage = {
      increment: jest.fn().mockResolvedValue({
        totalHits: 11,
        timeToExpire: 60,
        isBlocked: true,
        timeToBlockExpire: 60,
      }),
    };
    const logger = { warn: jest.fn() } as unknown as AppLogger;
    const guard = new TestableResilientThrottlerGuard(
      { throttlers: [{ ttl: 60000, limit: 10 }] },
      storage,
      new Reflector(),
      logger,
    );
    await guard.onModuleInit();

    await expect(
      guard.runHandleRequest(createRequestProps(createContext())),
    ).rejects.toThrow(ThrottlerException);
  });

  it('should fail open, log warning, and allow request when Redis throws', async () => {
    const storage: ThrottlerStorage = {
      increment: jest
        .fn()
        .mockRejectedValue(new Error("Stream isn't writeable")),
    };
    const logger = { warn: jest.fn() } as unknown as AppLogger;
    const guard = new TestableResilientThrottlerGuard(
      { throttlers: [{ ttl: 60000, limit: 10 }] },
      storage,
      new Reflector(),
      logger,
    );
    await guard.onModuleInit();

    const allowed = await guard.runHandleRequest(
      createRequestProps(createContext()),
    );

    expect(allowed).toBe(true);
    expect(logger.warn).toHaveBeenCalledTimes(1);
  });
});
