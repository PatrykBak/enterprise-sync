import { Module } from '@nestjs/common';
import { APP_FILTER, APP_GUARD } from '@nestjs/core';
import { ConfigModule } from '@nestjs/config';
import { ClsModule } from 'nestjs-cls';
import { ThrottlerModule } from '@nestjs/throttler';
import type { ThrottlerModuleOptions } from '@nestjs/throttler';
import { ThrottlerStorageRedisService } from '@nest-lab/throttler-storage-redis';
import Redis from 'ioredis';
import { randomUUID } from 'crypto';
import { Request, Response } from 'express';
import { AppController } from './app.controller';
import { AppService } from './app.service';
import { HealthController } from './health.controller';
import { S3Module } from './s3.module';
import { RedisModule, THROTTLER_REDIS_CLIENT } from './redis.module';
import { RabbitMQModule } from './rabbitmq.module';
import { HttpExceptionFilter } from './filters/http-exception.filter';
import { AppLoggerModule, isValidCorrelationId } from '@enterprise-sync/shared';
import { AuthModule } from './auth/auth.module';
import { JobsModule } from './jobs/jobs.module';
import { validateEnv } from './config/env.validation';
import { ResilientThrottlerGuard } from './guards/resilient-throttler.guard';

@Module({
  imports: [
    ClsModule.forRoot({
      global: true,
      middleware: {
        mount: true,
        generateId: true,
        idGenerator: (): string => randomUUID(),
        setup: (cls, req: Request, res: Response): void => {
          const rawHeader = req.headers['x-correlation-id'];
          const candidate = Array.isArray(rawHeader) ? rawHeader[0] : rawHeader;
          const correlationId = isValidCorrelationId(candidate)
            ? candidate.trim()
            : cls.getId();
          cls.set('correlationId', correlationId);
          if (res && typeof res.setHeader === 'function') {
            res.setHeader('x-correlation-id', correlationId);
          }
        },
      },
    }),
    ConfigModule.forRoot({
      isGlobal: true,
      envFilePath: ['.env', '../../.env'],
      validate: validateEnv,
    }),
    AppLoggerModule,
    RedisModule,
    ThrottlerModule.forRootAsync({
      imports: [RedisModule],
      inject: [THROTTLER_REDIS_CLIENT],
      useFactory: (redis: Redis): ThrottlerModuleOptions => {
        return {
          throttlers: [
            {
              ttl: 60000,
              limit: 10,
            },
          ],
          storage: new ThrottlerStorageRedisService(redis),
        };
      },
    }),
    S3Module,
    JobsModule,
    RabbitMQModule,
    AuthModule,
  ],
  controllers: [AppController, HealthController],
  providers: [
    AppService,
    { provide: APP_FILTER, useClass: HttpExceptionFilter },
    {
      provide: APP_GUARD,
      useClass: ResilientThrottlerGuard,
    },
  ],
})
export class AppModule {}
