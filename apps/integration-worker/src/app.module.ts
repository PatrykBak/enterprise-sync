import { Module } from '@nestjs/common';
import { ClsModule } from 'nestjs-cls';
import { ConfigModule } from '@nestjs/config';
import { AppLoggerModule } from '@enterprise-sync/shared';
import { DatabaseModule } from './database/database.module';
import { RabbitMQModule } from './rabbitmq/rabbitmq.module';
import { HealthModule } from './health/health.module';
import { RedisModule } from './redis/redis.module';
import { S3Module } from './s3/s3.module';
import { validateEnv } from './config/env.validation';

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      envFilePath: ['.env', '../../.env'],
      validate: validateEnv,
    }),
    ClsModule.forRoot({
      global: true,
    }),
    AppLoggerModule,
    DatabaseModule,
    S3Module,
    RedisModule,
    RabbitMQModule,
    HealthModule,
  ],
  controllers: [],
  providers: [],
})
export class AppModule {}
