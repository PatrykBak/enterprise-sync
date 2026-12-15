import { ServiceUnavailableException } from '@nestjs/common';
import type Redis from 'ioredis';
import type { AppLogger } from '@enterprise-sync/shared';
import { HealthController } from './health.controller';
import type { RabbitMQConsumerService } from '../rabbitmq/rabbitmq.service';
import type { DatabaseService } from '../database/database.service';

describe('HealthController (integration-worker)', () => {
  let controller: HealthController;
  let isConnectedMock: jest.Mock;
  let queryRawMock: jest.Mock;
  let pingMock: jest.Mock;
  let loggerErrorMock: jest.Mock;

  beforeEach(() => {
    isConnectedMock = jest.fn().mockReturnValue(true);
    queryRawMock = jest.fn().mockResolvedValue([{ '?column?': 1 }]);
    pingMock = jest.fn().mockResolvedValue('PONG');
    loggerErrorMock = jest.fn();

    const rabbitMQService = {
      isConnected: isConnectedMock,
    } as unknown as RabbitMQConsumerService;

    const databaseService = {
      $queryRaw: queryRawMock,
    } as unknown as DatabaseService;

    const redisClient = {
      ping: pingMock,
    } as unknown as Redis;

    const logger = {
      error: loggerErrorMock,
    } as unknown as AppLogger;

    controller = new HealthController(
      rabbitMQService,
      databaseService,
      redisClient,
      logger,
    );
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('should return liveness ok with timestamp', () => {
    const result = controller.getLiveness();
    expect(result.status).toBe('ok');
    expect(typeof result.timestamp).toBe('string');
  });

  it('should return readiness ok when RabbitMQ, PostgreSQL, and Redis are healthy', async () => {
    const result = await controller.getReadiness();

    expect(result.status).toBe('ok');
    expect(result.details).toEqual({
      rabbitmq: true,
      database: true,
      redis: true,
    });
    expect(pingMock).toHaveBeenCalledTimes(1);
    expect(queryRawMock).toHaveBeenCalledTimes(1);
  });

  it('should throw 503 when Redis ping fails', async () => {
    pingMock.mockRejectedValueOnce(new Error('ECONNREFUSED'));

    let caught: unknown;
    try {
      await controller.getReadiness();
    } catch (error: unknown) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: {
          rabbitmq: true,
          database: true,
          redis: false,
        },
      },
    );
    expect(loggerErrorMock).toHaveBeenCalled();
  });

  it('should throw 503 and clear timeout when Redis ping hangs past 2000ms', async () => {
    jest.useFakeTimers();
    const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout');
    pingMock.mockImplementation(() => new Promise<string>(() => {}));

    const readinessPromise = controller
      .getReadiness()
      .catch((error: unknown) => error);
    await jest.advanceTimersByTimeAsync(2000);

    const caught = await readinessPromise;

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: {
          rabbitmq: true,
          database: true,
          redis: false,
        },
      },
    );
    expect(clearTimeoutSpy).toHaveBeenCalled();
    clearTimeoutSpy.mockRestore();
  });

  it('should throw 503 when database or RabbitMQ is unhealthy', async () => {
    isConnectedMock.mockReturnValue(false);
    queryRawMock.mockRejectedValueOnce(new Error('DB unreachable'));

    let caught: unknown;
    try {
      await controller.getReadiness();
    } catch (error: unknown) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: {
          rabbitmq: false,
          database: false,
          redis: true,
        },
      },
    );
  });
});
