import {
  Injectable,
  OnModuleInit,
  OnApplicationShutdown,
  Optional,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PrismaClient, Prisma, JobStatus } from '@prisma/client';
import { PrismaPg } from '@prisma/adapter-pg';
import type { Pool } from 'pg';
import pg from 'pg';
import { AppLogger } from '@enterprise-sync/shared';

export interface JobStatusMetadata {
  expectedHash?: string;
  processedCount?: number;
  skippedCount?: number;
}

export class DuplicateJobError extends Error {
  constructor(
    message: string,
    public readonly existingJobId?: string,
  ) {
    super(message);
    this.name = 'DuplicateJobError';
  }
}

@Injectable()
export class DatabaseService
  extends PrismaClient
  implements OnModuleInit, OnApplicationShutdown
{
  private readonly pool: Pool;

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
      connectionTimeoutMillis: 5000,
      idleTimeoutMillis: 30000,
      statement_timeout: 30000,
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

  async onApplicationShutdown(): Promise<void> {
    try {
      await this.$disconnect();
    } finally {
      await this.pool.end();
    }
  }

  async saveTransactionsBatch(
    transactions: Prisma.TransactionLogCreateManyInput[],
  ): Promise<number> {
    if (transactions.length === 0) {
      return 0;
    }

    const result = await this.transactionLog.createMany({
      data: transactions,
      skipDuplicates: true,
    });
    return result.count;
  }

  async countTransactionsByJobId(jobId: string): Promise<number> {
    return this.transactionLog.count({
      where: { jobId },
    });
  }

  async findActiveDuplicateJob(
    tenantId: string,
    expectedHash: string,
    excludeJobId: string,
  ): Promise<{ id: string; status: JobStatus } | null> {
    return this.integrationJob.findFirst({
      where: {
        tenantId,
        expectedHash,
        id: { not: excludeJobId },
        status: {
          in: [JobStatus.PENDING, JobStatus.PROCESSING, JobStatus.COMPLETED],
        },
      },
      select: { id: true, status: true },
    });
  }

  async closeDuplicateJob(jobId: string, tenantId: string): Promise<void> {
    await this.integrationJob.updateMany({
      where: {
        id: jobId,
        tenantId,
        status: { in: [JobStatus.PENDING, JobStatus.PROCESSING] },
      },
      data: { status: JobStatus.FAILED },
    });
  }

  async updateJobStatus(
    jobId: string,
    tenantId: string,
    status: JobStatus,
    metadata?: JobStatusMetadata,
  ): Promise<void> {
    try {
      await this.pool.query(
        `INSERT INTO "IntegrationJob" (
           id, "tenantId", "expectedHash", status, "processedCount", "skippedCount", "createdAt", "updatedAt"
         )
         VALUES ($1::uuid, $2, $3, $4::"JobStatus", COALESCE($5::int, 0), COALESCE($6::int, 0), NOW(), NOW())
         ON CONFLICT (id) DO UPDATE SET
           status = EXCLUDED.status,
           "expectedHash" = COALESCE($3, "IntegrationJob"."expectedHash"),
           "processedCount" = COALESCE($5::int, "IntegrationJob"."processedCount"),
           "skippedCount" = COALESCE($6::int, "IntegrationJob"."skippedCount"),
           "updatedAt" = NOW()
         WHERE "IntegrationJob"."tenantId" = $2
           AND "IntegrationJob".status <> 'COMPLETED'`,
        [
          jobId,
          tenantId,
          metadata?.expectedHash ?? null,
          status,
          metadata?.processedCount ?? null,
          metadata?.skippedCount ?? null,
        ],
      );
    } catch (error: unknown) {
      const isUniqueViolation =
        (error instanceof Prisma.PrismaClientKnownRequestError &&
          error.code === 'P2002') ||
        (error as { code?: string } | null)?.code === '23505';

      if (isUniqueViolation && metadata?.expectedHash) {
        const duplicate = await this.findActiveDuplicateJob(
          tenantId,
          metadata.expectedHash,
          jobId,
        );
        if (duplicate) {
          throw new DuplicateJobError(
            `Active or completed job already exists for tenant=${tenantId}`,
            duplicate.id,
          );
        }
      }
      throw error;
    }
  }
}
