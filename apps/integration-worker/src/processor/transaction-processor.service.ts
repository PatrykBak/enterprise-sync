import { Injectable } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { AppLogger } from '@enterprise-sync/shared';
import { DatabaseService } from '../database/database.service';
import { Prisma } from '@prisma/client';
import { z } from 'zod';

const POSITIVE_DECIMAL_REGEX = /^\d{1,16}(\.\d{1,2})?$/;

export const RawTransactionSchema = z.object({
  transactionId: z.string().trim().min(1),
  amount: z
    .string()
    .trim()
    .regex(
      POSITIVE_DECIMAL_REGEX,
      'Amount must be a positive decimal with up to 16 integer digits and 2 decimal places',
    )
    .refine(
      (val) =>
        POSITIVE_DECIMAL_REGEX.test(val) && new Prisma.Decimal(val).gt(0),
      {
        message: 'Amount must be greater than zero',
      },
    ),
  currency: z
    .string()
    .trim()
    .regex(/^[A-Z]{3}$/, 'Currency must be a 3-letter ISO code'),
  senderName: z.string().optional().default(''),
  receiverName: z.string().optional().default(''),
  senderAccount: z.string().trim().min(1),
  receiverAccount: z.string().trim().min(1),
  timestamp: z.string().datetime({
    offset: true,
    message: 'Invalid ISO timestamp string',
  }),
});

export type RawTransaction = z.infer<typeof RawTransactionSchema>;

export interface ProcessStreamResult {
  processedCount: number;
  skippedCount: number;
}

@Injectable()
export class TransactionProcessorService {
  constructor(
    private readonly configService: ConfigService,
    private readonly databaseService: DatabaseService,
    private readonly appLogger: AppLogger,
  ) {}

  async processFileWithStream(
    jobId: string,
    lines: AsyncIterable<string>,
  ): Promise<ProcessStreamResult> {
    const batchSize = this.resolveBatchSize();
    const buffer: Prisma.TransactionLogCreateManyInput[] = [];
    let lineNumber = 0;
    let skippedCount = 0;

    for await (const line of lines) {
      lineNumber += 1;
      let parsed: unknown;

      try {
        parsed = JSON.parse(line) as unknown;
      } catch {
        skippedCount += 1;
        this.appLogger.warn(
          `Skipping invalid NDJSON record at line ${lineNumber}: malformed JSON or schema mismatch`,
          'TransactionProcessorService',
        );
        continue;
      }

      const validationResult = RawTransactionSchema.safeParse(parsed);
      if (!validationResult.success) {
        skippedCount += 1;
        this.appLogger.warn(
          `Skipping invalid NDJSON record at line ${lineNumber}: malformed JSON or schema mismatch`,
          'TransactionProcessorService',
        );
        continue;
      }

      const masked = this.maskPii(validationResult.data, jobId);
      buffer.push(masked);

      if (buffer.length >= batchSize) {
        // Copy before clearing so the in-place reset cannot mutate the pending batch.
        const batch = [...buffer];
        buffer.length = 0;
        const inserted =
          await this.databaseService.saveTransactionsBatch(batch);
        const persisted =
          typeof inserted === 'number' ? inserted : batch.length;
        skippedCount += Math.max(0, batch.length - persisted);
      }
    }

    if (buffer.length > 0) {
      const batch = [...buffer];
      buffer.length = 0;
      const inserted = await this.databaseService.saveTransactionsBatch(batch);
      const persisted = typeof inserted === 'number' ? inserted : batch.length;
      skippedCount += Math.max(0, batch.length - persisted);
    }

    const processedCount =
      await this.databaseService.countTransactionsByJobId(jobId);

    return { processedCount, skippedCount };
  }

  private resolveBatchSize(): number {
    const rawBatchSize = this.configService.get<number | string>(
      'BATCH_SIZE',
      1000,
    );
    const parsedBatchSize =
      typeof rawBatchSize === 'number'
        ? rawBatchSize
        : Number.parseInt(String(rawBatchSize), 10);

    return Number.isInteger(parsedBatchSize) && parsedBatchSize > 0
      ? parsedBatchSize
      : 1000;
  }

  private maskPii(
    raw: RawTransaction,
    jobId: string,
  ): Prisma.TransactionLogCreateManyInput {
    return {
      jobId,
      transactionId: raw.transactionId,
      amount: new Prisma.Decimal(raw.amount),
      currency: raw.currency,
      senderAccount: this.maskAccount(raw.senderAccount),
      receiverAccount: this.maskAccount(raw.receiverAccount),
      timestamp: new Date(raw.timestamp),
    };
  }

  private maskAccount(account: string): string {
    const normalized = account.replace(/\s+/g, '');
    if (normalized.length <= 8) {
      return '******';
    }

    if (normalized.length <= 11) {
      return `******${normalized.slice(-4)}`;
    }

    return `${normalized.slice(0, 2)}******${normalized.slice(-4)}`;
  }
}
