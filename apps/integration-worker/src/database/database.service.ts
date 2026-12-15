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
    await this.$disconnect();
    await this.pool.end();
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

  async closeDuplicateJob(jobId: string): Promise<void> {
    await this.integrationJob.updateMany({
      where: {
        id: jobId,
        status: { in: [JobStatus.PENDING, JobStatus.PROCESSING] },
      },
      data: { status: JobStatus.FAILED },
    });
  }

  async updateJobStatus(
    jobId: string,
    fileId: string,
    tenantId: string,
    status: JobStatus,
    metadata?: JobStatusMetadata,
  ): Promise<void> {
    const existing = await this.integrationJob.findUnique({
      where: { id: jobId },
      select: { status: true },
    });

    // Prevent redelivered or out-of-order messages from regressing a completed job.
    if (existing?.status === JobStatus.COMPLETED) {
      return;
    }

    const updateData: Prisma.IntegrationJobUpdateInput = {
      status,
      ...(metadata?.expectedHash !== undefined
        ? { expectedHash: metadata.expectedHash }
        : {}),
      ...(metadata?.processedCount !== undefined
        ? { processedCount: metadata.processedCount }
        : {}),
      ...(metadata?.skippedCount !== undefined
        ? { skippedCount: metadata.skippedCount }
        : {}),
    };

    const createData: Prisma.IntegrationJobCreateInput = {
      id: jobId,
      fileId,
      tenantId,
      status,
      ...(metadata?.expectedHash !== undefined
        ? { expectedHash: metadata.expectedHash }
        : {}),
      ...(metadata?.processedCount !== undefined
        ? { processedCount: metadata.processedCount }
        : {}),
      ...(metadata?.skippedCount !== undefined
        ? { skippedCount: metadata.skippedCount }
        : {}),
    };

    try {
      await this.integrationJob.upsert({
        where: { id: jobId },
        update: updateData,
        create: createData,
      });
    } catch (error: unknown) {
      if (
        error instanceof Prisma.PrismaClientKnownRequestError &&
        error.code === 'P2002'
      ) {
        const duplicate = metadata?.expectedHash
          ? await this.findActiveDuplicateJob(
              tenantId,
              metadata.expectedHash,
              jobId,
            )
          : null;
        throw new DuplicateJobError(
          `Active or completed job already exists for tenant=${tenantId}`,
          duplicate?.id,
        );
      }
      throw error;
    }
  }
}
