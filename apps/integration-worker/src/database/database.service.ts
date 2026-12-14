import {
  Injectable,
  OnModuleInit,
  OnModuleDestroy,
  Optional,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PrismaClient, Prisma, JobStatus } from '@prisma/client';
import { PrismaPg } from '@prisma/adapter-pg';
import type { Pool } from 'pg';
import pg from 'pg';
import { AppLogger } from '@enterprise-sync/shared';

@Injectable()
export class DatabaseService
  extends PrismaClient
  implements OnModuleInit, OnModuleDestroy
{
  private pool: Pool;

  constructor(
    private readonly configService: ConfigService,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      undefined,
      DatabaseService.name,
    ),
  ) {
    const connectionString = configService.getOrThrow<string>('DATABASE_URL');

    const pool = new pg.Pool({
      connectionString,
      max: 10,
    });
    const adapter = new PrismaPg(pool);

    super({ adapter });
    this.pool = pool;
    this.pool.on('error', (err: Error) => {
      this.logger.error(
        `PostgreSQL idle pool client error: ${err.message}`,
        err.stack,
      );
    });
  }

  async onModuleInit(): Promise<void> {
    await this.$connect();
  }

  async onModuleDestroy(): Promise<void> {
    await this.$disconnect();
    await this.pool.end();
  }

  async saveTransactionsBatch(
    transactions: Prisma.TransactionLogCreateManyInput[],
  ): Promise<void> {
    if (transactions.length === 0) {
      return;
    }

    await this.transactionLog.createMany({
      data: transactions,
      skipDuplicates: true,
    });
  }

  async updateJobStatus(
    jobId: string,
    fileId: string,
    tenantId: string,
    status: JobStatus,
  ): Promise<void> {
    const existing = await this.integrationJob.findUnique({
      where: { id: jobId },
      select: { status: true },
    });

    // Prevent redelivered or out-of-order messages from regressing a completed job.
    if (existing?.status === JobStatus.COMPLETED) {
      return;
    }

    await this.integrationJob.upsert({
      where: { id: jobId },
      update: { status },
      create: { id: jobId, fileId, tenantId, status },
    });
  }
}
