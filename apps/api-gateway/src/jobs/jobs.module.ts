import { Module } from '@nestjs/common';
import { ConfigModule } from '@nestjs/config';
import { AppLogger } from '@enterprise-sync/shared';
import { JobsRepository } from './jobs.repository';

@Module({
  imports: [ConfigModule],
  providers: [JobsRepository, AppLogger],
  exports: [JobsRepository],
})
export class JobsModule {}
