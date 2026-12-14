import { Module, DynamicModule, Provider } from '@nestjs/common';
import { ConfigModule, ConfigService } from '@nestjs/config';
import { ClsService } from 'nestjs-cls';
import { RabbitMQService } from './rabbitmq.service';
import {
  AppLogger,
  INTEGRATION_EVENTS_EXCHANGE,
  TX_SYNC_ROUTING_KEY,
} from '@enterprise-sync/shared';

interface RabbitMQModuleOptions {
  exchange?: string;
  routingKey?: string;
}

@Module({})
export class RabbitMQModule {
  static forRoot(options: RabbitMQModuleOptions = {}): DynamicModule {
    const exchange = options.exchange ?? INTEGRATION_EVENTS_EXCHANGE;
    const routingKey = options.routingKey ?? TX_SYNC_ROUTING_KEY;

    if (!exchange || !routingKey) {
      throw new Error('Exchange and routingKey must be non-empty strings');
    }

    const rabbitMQServiceProvider: Provider = {
      provide: RabbitMQService,
      inject: [ConfigService, ClsService],
      useFactory: (configService: ConfigService, clsService: ClsService) => {
        return new RabbitMQService(
          configService,
          { exchange, routingKey },
          clsService,
          new AppLogger(clsService, RabbitMQService.name),
        );
      },
    };

    return {
      module: RabbitMQModule,
      imports: [ConfigModule],
      providers: [rabbitMQServiceProvider],
      exports: [RabbitMQService],
    };
  }
}
