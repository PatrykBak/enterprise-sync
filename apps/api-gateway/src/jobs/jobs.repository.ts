import { Injectable, OnModuleDestroy, Optional } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import pg from 'pg';
import { AppLogger } from '@enterprise-sync/shared';

export interface ActiveJobRecord {
  id: string;
  status: 'PENDING' | 'PROCESSING' | 'COMPLETED';
}

export interface JobStatusRecord {
  id: string;
  status: 'PENDING' | 'PROCESSING' | 'COMPLETED' | 'FAILED';
  processedCount: number;
  skippedCount: number;
  createdAt: Date;
  updatedAt: Date;
}

export type CreatePendingJobResult =
  | { created: true }
  | { created: false; existingJobId: string };

@Injectable()
export class JobsRepository implements OnModuleDestroy {
  private readonly pool: pg.Pool;

  constructor(
    private readonly configService: ConfigService,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      undefined,
      JobsRepository.name,
    ),
  ) {
    const connectionString =
      this.configService.getOrThrow<string>('DATABASE_URL');

    this.pool = new pg.Pool({
      connectionString,
      max: 10,
      connectionTimeoutMillis: 5000,
      idleTimeoutMillis: 30000,
      statement_timeout: 30000,
    });

    this.pool.on('error', (err: Error) => {
      this.logger.error(
        `PostgreSQL idle pool client error: ${err.message}`,
        err.stack,
      );
    });
  }

  async onModuleDestroy(): Promise<void> {
    await this.pool.end();
  }

  async findActiveJobByHash(
    tenantId: string,
    expectedHash: string,
  ): Promise<ActiveJobRecord | null> {
    const result = await this.pool.query<ActiveJobRecord>(
      `SELECT id, status
       FROM "IntegrationJob"
       WHERE "tenantId" = $1
         AND "expectedHash" = $2
         AND status IN ('PENDING', 'PROCESSING', 'COMPLETED')
       ORDER BY "createdAt" DESC
       LIMIT 1`,
      [tenantId, expectedHash],
    );

    return result.rows[0] ?? null;
  }

  async createPendingJob(
    jobId: string,
    tenantId: string,
    expectedHash: string,
  ): Promise<CreatePendingJobResult> {
    try {
      await this.pool.query(
        `INSERT INTO "IntegrationJob" (id, "tenantId", "expectedHash", status, "createdAt", "updatedAt")
         VALUES ($1, $2, $3, 'PENDING', NOW(), NOW())`,
        [jobId, tenantId, expectedHash],
      );
      return { created: true };
    } catch (error: unknown) {
      const pgCode = (error as { code?: string } | null)?.code;
      if (pgCode === '23505') {
        const existing = await this.findActiveJobByHash(tenantId, expectedHash);
        return {
          created: false,
          existingJobId: existing?.id ?? jobId,
        };
      }
      throw error;
    }
  }

  async ping(): Promise<void> {
    await this.pool.query('SELECT 1');
  }

  async deletePendingJob(jobId: string, tenantId: string): Promise<void> {
    await this.pool.query(
      `DELETE FROM "IntegrationJob"
       WHERE id = $1 AND "tenantId" = $2 AND status = 'PENDING'`,
      [jobId, tenantId],
    );
  }

  async findJobByIdForTenant(
    jobId: string,
    tenantId: string,
  ): Promise<JobStatusRecord | null> {
    const result = await this.pool.query<JobStatusRecord>(
      `SELECT id, status, "processedCount", "skippedCount", "createdAt", "updatedAt"
       FROM "IntegrationJob"
       WHERE id = $1 AND "tenantId" = $2
       LIMIT 1`,
      [jobId, tenantId],
    );

    return result.rows[0] ?? null;
  }
}
