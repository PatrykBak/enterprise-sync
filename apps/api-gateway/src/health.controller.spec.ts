import { ServiceUnavailableException } from '@nestjs/common';
import type Redis from 'ioredis';
import { HealthController } from './health.controller';
import type { RabbitMQService } from './rabbitmq.service';

describe('HealthController (api-gateway)', () => {
  let controller: HealthController;
  let isConnectedMock: jest.Mock;
  let pingMock: jest.Mock;

  beforeEach(() => {
    isConnectedMock = jest.fn().mockReturnValue(true);
    pingMock = jest.fn().mockResolvedValue('PONG');

    const rabbitMQService = {
      isConnected: isConnectedMock,
    } as unknown as RabbitMQService;

    const redisClient = {
      ping: pingMock,
    } as unknown as Redis;

    controller = new HealthController(rabbitMQService, redisClient);
  });

  afterEach(() => {
    jest.useRealTimers();
  });

  it('should return liveness ok', () => {
    expect(controller.checkLiveness()).toEqual({ status: 'ok' });
  });

  it('should return readiness ok when RabbitMQ and Redis are healthy', async () => {
    const result = await controller.checkReadiness();

    expect(result.status).toBe('ok');
    expect(result.details).toEqual({ rabbitmq: true, redis: true });
    expect(typeof result.timestamp).toBe('string');
  });

  it('should throw 503 ServiceUnavailableException when RabbitMQ is disconnected', async () => {
    isConnectedMock.mockReturnValue(false);

    let caught: unknown;
    try {
      await controller.checkReadiness();
    } catch (error: unknown) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: { rabbitmq: false, redis: true },
      },
    );
  });

  it('should throw 503 ServiceUnavailableException when Redis ping fails', async () => {
    pingMock.mockRejectedValueOnce(new Error('Redis connection refused'));

    let caught: unknown;
    try {
      await controller.checkReadiness();
    } catch (error: unknown) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: { rabbitmq: true, redis: false },
      },
    );
  });

  it('should throw 503 and clear timeout when Redis ping hangs past 2000ms', async () => {
    jest.useFakeTimers();
    const clearTimeoutSpy = jest.spyOn(global, 'clearTimeout');
    pingMock.mockImplementation(() => new Promise<string>(() => {}));

    const readinessPromise = controller
      .checkReadiness()
      .catch((error: unknown) => error);
    await jest.advanceTimersByTimeAsync(2000);

    const caught = await readinessPromise;

    expect(caught).toBeInstanceOf(ServiceUnavailableException);
    expect((caught as ServiceUnavailableException).getResponse()).toMatchObject(
      {
        status: 'error',
        details: { rabbitmq: true, redis: false },
      },
    );
    expect(clearTimeoutSpy).toHaveBeenCalled();
    clearTimeoutSpy.mockRestore();
  });
});
