import { Test, TestingModule } from '@nestjs/testing';
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { AppModule } from '../src/app.module';
import { PrismaClient, JobStatus } from '@prisma/client';
import { PrismaPg } from '@prisma/adapter-pg';
import pg from 'pg';
import {
  S3Client,
  PutObjectCommand,
  CreateBucketCommand,
} from '@aws-sdk/client-s3';
import { connect, ConfirmChannel, ChannelModel } from 'amqplib';
import { Redis } from 'ioredis';
import request from 'supertest';
import crypto from 'node:crypto';

describe('IntegrationWorker E2E (Docker Compose)', () => {
  let app: INestApplication;
  let prisma: PrismaClient;
  let pgPool: pg.Pool;
  let s3Client: S3Client;
  let rabbitChannel: ConfirmChannel;
  let rabbitConnection: ChannelModel;
  let redisClient: Redis;

  const TEST_TENANT_ID = 'test-tenant-001';
  const TEST_JOB_ID = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11';
  const TEST_CORRELATION_ID = 'corr-e2e-001';
  const TEST_BUCKET = process.env.S3_BUCKET_NAME ?? 'transactions-bucket';
  const TEST_OBJECT_KEY = `tenants/${TEST_TENANT_ID}/transactions/${TEST_JOB_ID}/test-data.ndjson`;

  beforeAll(async () => {
    process.env.DATABASE_URL ??=
      'postgresql://admin:password@localhost:5432/enterprise_db';
    process.env.RABBITMQ_DEFAULT_USER ??= 'admin';
    process.env.RABBITMQ_DEFAULT_PASS ??= 'password';
    process.env.RABBITMQ_HOST ??= 'localhost';
    process.env.RABBITMQ_PORT ??= '5672';
    process.env.RABBITMQ_URL ??= `amqp://${encodeURIComponent(process.env.RABBITMQ_DEFAULT_USER)}:${encodeURIComponent(process.env.RABBITMQ_DEFAULT_PASS)}@${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}`;
    process.env.REDIS_HOST ??= 'localhost';
    process.env.REDIS_PORT ??= '6379';
    process.env.REDIS_PASSWORD ??= '';
    process.env.REDIS_DB ??= '0';
    process.env.S3_ENDPOINT_URL ??= 'http://localhost:9000';
    process.env.S3_REGION ??= 'eu-central-1';
    process.env.AWS_ACCESS_KEY_ID ??= 'admin';
    process.env.AWS_SECRET_ACCESS_KEY ??= 'password';
    process.env.MINIO_ROOT_USER ??= process.env.AWS_ACCESS_KEY_ID;
    process.env.MINIO_ROOT_PASSWORD ??= process.env.AWS_SECRET_ACCESS_KEY;
    process.env.S3_BUCKET_NAME ??= TEST_BUCKET;

    s3Client = new S3Client({
      region: process.env.S3_REGION,
      endpoint: process.env.S3_ENDPOINT_URL,
      credentials: {
        accessKeyId:
          process.env.AWS_ACCESS_KEY_ID || process.env.MINIO_ROOT_USER,
        secretAccessKey:
          process.env.AWS_SECRET_ACCESS_KEY || process.env.MINIO_ROOT_PASSWORD,
      },
      forcePathStyle: true,
      requestChecksumCalculation: 'WHEN_REQUIRED',
      responseChecksumValidation: 'WHEN_REQUIRED',
    });

    try {
      await s3Client.send(new CreateBucketCommand({ Bucket: TEST_BUCKET }));
    } catch (error: unknown) {
      void error;
    }

    const moduleFixture: TestingModule = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    app = moduleFixture.createNestApplication();
    app.useGlobalPipes(new ValidationPipe({ whitelist: true }));
    await app.init();

    pgPool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
    const adapter = new PrismaPg(pgPool);
    prisma = new PrismaClient({ adapter });
    await prisma.$connect();

    rabbitConnection = (await connect(process.env.RABBITMQ_URL, {
      heartbeat: 30,
      timeout: 10000,
    })) as unknown as ChannelModel;
    rabbitChannel = await rabbitConnection.createConfirmChannel();

    redisClient = new Redis({
      host: process.env.REDIS_HOST,
      port: Number(process.env.REDIS_PORT),
      db: Number(process.env.REDIS_DB),
    });
  }, 120_000);

  afterAll(async () => {
    if (app) {
      try {
        await app.close();
      } catch (cleanupError: unknown) {
        console.error('Error closing app during E2E teardown:', cleanupError);
      }
    }
    if (prisma) {
      try {
        await prisma.$disconnect();
      } catch (cleanupError: unknown) {
        console.error(
          'Error disconnecting Prisma during E2E teardown:',
          cleanupError,
        );
      }
    }
    if (pgPool) {
      try {
        await pgPool.end();
      } catch (cleanupError: unknown) {
        console.error(
          'Error closing pgPool during E2E teardown:',
          cleanupError,
        );
      }
    }
    if (rabbitChannel) {
      try {
        await rabbitChannel.close();
      } catch (cleanupError: unknown) {
        console.error(
          'Error closing rabbitChannel during E2E teardown:',
          cleanupError,
        );
      }
    }
    if (rabbitConnection) {
      try {
        await rabbitConnection.close();
      } catch (cleanupError: unknown) {
        console.error(
          'Error closing rabbitConnection during E2E teardown:',
          cleanupError,
        );
      }
    }
    if (redisClient) {
      try {
        await redisClient.quit();
      } catch {
        redisClient.disconnect();
      }
    }
    if (s3Client) {
      try {
        s3Client.destroy();
      } catch (cleanupError: unknown) {
        console.error(
          'Error destroying s3Client during E2E teardown:',
          cleanupError,
        );
      }
    }
  }, 30_000);

  beforeEach(async () => {
    await prisma.transactionLog.deleteMany();
    await prisma.integrationJob.deleteMany();
    await redisClient.flushdb();

    try {
      await rabbitChannel.purgeQueue('tx-sync-jobs-v2');
      await rabbitChannel.purgeQueue('tx-sync-jobs-dlq');
    } catch (error: unknown) {
      void error;
    }
  });

  const waitForJobStatus = async (
    jobId: string,
    targetStatus: JobStatus,
    timeoutMs = 15_000,
  ) => {
    const startTime = Date.now();
    while (Date.now() - startTime < timeoutMs) {
      const job = await prisma.integrationJob.findUnique({
        where: { id: jobId },
      });
      if (job && job.status === targetStatus) {
        return job;
      }
      await new Promise<void>((resolve) => {
        setTimeout(resolve, 150);
      });
    }
    return null;
  };

  const publishJob = async (
    jobId: string,
    objectKey: string,
    expectedHash: string,
    correlationId = TEST_CORRELATION_ID,
  ): Promise<void> => {
    await prisma.integrationJob.create({
      data: {
        id: jobId,
        tenantId: TEST_TENANT_ID,
        expectedHash,
        status: JobStatus.PENDING,
      },
    });

    const payload = {
      jobId,
      objectKey,
      bucket: TEST_BUCKET,
      expectedHash,
      correlationId,
      tenantId: TEST_TENANT_ID,
    };

    rabbitChannel.publish(
      'integration.events',
      'transaction.file.uploaded',
      Buffer.from(JSON.stringify(payload), 'utf-8'),
      {
        headers: { 'x-correlation-id': correlationId },
        persistent: true,
      },
    );
    await rabbitChannel.waitForConfirms();
  };

  describe('Active Polling & PII Masking', () => {
    it('should process NDJSON file from MinIO, persist counts, and mask PII in senderAccount', async () => {
      const testTransactions = [
        {
          transactionId: 'txn-001',
          amount: '1500.50',
          currency: 'PLN',
          senderName: 'John Doe',
          receiverName: 'Jane Smith',
          senderAccount: 'PL12345678901234567890123456',
          receiverAccount: 'PL98765432109876543210987654',
          timestamp: '2026-06-26T10:00:00.000Z',
        },
        {
          transactionId: 'txn-002',
          amount: '2500.75',
          currency: 'EUR',
          senderName: 'Alice Brown',
          receiverName: 'Bob White',
          senderAccount: 'DE89370400440532013000',
          receiverAccount: 'FR7630006000011234567890123',
          timestamp: '2026-06-26T10:05:00.000Z',
        },
        {
          transactionId: 'txn-003',
          amount: '500.00',
          currency: 'USD',
          senderName: 'Charlie Day',
          receiverName: 'Diana Prince',
          senderAccount: 'US12345678901234567890',
          receiverAccount: 'GB29NWBK60161331926819',
          timestamp: '2026-06-26T10:10:00.000Z',
        },
        {
          transactionId: 'txn-004',
          amount: '750.25',
          currency: 'GBP',
          senderName: 'Edward Lee',
          receiverName: 'Fiona Gallagher',
          senderAccount: 'GB12BARC20658244971655',
          receiverAccount: 'IE29AIBK93115212345678',
          timestamp: '2026-06-26T10:15:00.000Z',
        },
        {
          transactionId: 'txn-005',
          amount: '300.00',
          currency: 'CHF',
          senderName: 'George Martin',
          receiverName: 'Hannah Baker',
          senderAccount: 'CH93007620116238529576',
          receiverAccount: 'AT611904300234573201',
          timestamp: '2026-06-26T10:20:00.000Z',
        },
      ];

      const ndjsonContent = testTransactions
        .map((tx) => JSON.stringify(tx))
        .join('\n');
      const computedHash = crypto
        .createHash('sha256')
        .update(ndjsonContent)
        .digest('hex');

      await s3Client.send(
        new PutObjectCommand({
          Bucket: TEST_BUCKET,
          Key: TEST_OBJECT_KEY,
          Body: ndjsonContent,
          ContentType: 'application/x-ndjson',
        }),
      );

      await publishJob(TEST_JOB_ID, TEST_OBJECT_KEY, computedHash);

      const completedJob = await waitForJobStatus(
        TEST_JOB_ID,
        JobStatus.COMPLETED,
      );

      expect(completedJob).not.toBeNull();
      expect(completedJob?.status).toBe(JobStatus.COMPLETED);
      expect(completedJob?.processedCount).toBe(5);
      expect(completedJob?.skippedCount).toBe(0);

      const transactionLogs = await prisma.transactionLog.findMany({
        where: { jobId: TEST_JOB_ID },
        orderBy: { transactionId: 'asc' },
      });

      expect(transactionLogs).toHaveLength(5);

      const expectedMaskedAccounts = [
        'PL******3456',
        'DE******3000',
        'US******7890',
        'GB******1655',
        'CH******9576',
      ];

      transactionLogs.forEach((log, index) => {
        expect(log.senderAccount).toBe(expectedMaskedAccounts[index]);
        expect(log.transactionId).toBe(`txn-00${index + 1}`);
      });

      transactionLogs.forEach((log) => {
        expect(log.receiverAccount).toMatch(/^[A-Z]{2}\*{6}\d{4}$/);
      });
    }, 20_000);

    it('should complete empty NDJSON file with processedCount=0 and skippedCount=0', async () => {
      const emptyFileId = 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a22';
      const emptyKey = `tenants/${TEST_TENANT_ID}/transactions/${emptyFileId}/empty.ndjson`;
      const emptyContent = '\n\n';
      const emptyHash = crypto
        .createHash('sha256')
        .update(emptyContent)
        .digest('hex');

      await s3Client.send(
        new PutObjectCommand({
          Bucket: TEST_BUCKET,
          Key: emptyKey,
          Body: emptyContent,
          ContentType: 'application/x-ndjson',
        }),
      );

      await publishJob(emptyFileId, emptyKey, emptyHash, 'corr-e2e-empty');

      const completedJob = await waitForJobStatus(
        emptyFileId,
        JobStatus.COMPLETED,
      );

      expect(completedJob?.status).toBe(JobStatus.COMPLETED);
      expect(completedJob?.processedCount).toBe(0);
      expect(completedJob?.skippedCount).toBe(0);

      const logs = await prisma.transactionLog.findMany({
        where: { jobId: emptyFileId },
      });
      expect(logs).toHaveLength(0);
    }, 20_000);

    it('should skip corrupted JSON lines (poison pills) without failing the job', async () => {
      const poisonFileId = 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a33';
      const poisonKey = `tenants/${TEST_TENANT_ID}/transactions/${poisonFileId}/poison.ndjson`;
      const lines = [
        '{corrupted-json-line',
        JSON.stringify({
          transactionId: 'txn-ok-1',
          amount: '100.00',
          currency: 'USD',
          senderAccount: 'US123456789012',
          receiverAccount: 'US987654321098',
          timestamp: '2026-12-14T20:00:00.000Z',
        }),
        JSON.stringify({
          transactionId: 'txn-bad-schema',
          amount: '-50.00',
          currency: 'USD',
          senderAccount: 'US123456789012',
          receiverAccount: 'US987654321098',
          timestamp: '2026-12-14T20:00:00.000Z',
        }),
        JSON.stringify({
          transactionId: 'txn-ok-2',
          amount: '200.00',
          currency: 'EUR',
          senderAccount: 'DE123456789012',
          receiverAccount: 'DE987654321098',
          timestamp: '2026-12-14T20:01:00.000Z',
        }),
      ].join('\n');
      const poisonHash = crypto
        .createHash('sha256')
        .update(lines)
        .digest('hex');

      await s3Client.send(
        new PutObjectCommand({
          Bucket: TEST_BUCKET,
          Key: poisonKey,
          Body: lines,
          ContentType: 'application/x-ndjson',
        }),
      );

      await publishJob(poisonFileId, poisonKey, poisonHash, 'corr-e2e-poison');

      const completedJob = await waitForJobStatus(
        poisonFileId,
        JobStatus.COMPLETED,
      );

      expect(completedJob?.status).toBe(JobStatus.COMPLETED);
      expect(completedJob?.processedCount).toBe(2);
      expect(completedJob?.skippedCount).toBe(2);

      const logs = await prisma.transactionLog.findMany({
        where: { jobId: poisonFileId },
        orderBy: { transactionId: 'asc' },
      });
      expect(logs.map((l) => l.transactionId)).toEqual([
        'txn-ok-1',
        'txn-ok-2',
      ]);
    }, 20_000);

    it('should skip duplicate transactionId entries within the same file via skipDuplicates', async () => {
      const dupFileId = 'd0eebc99-9c0b-4ef8-bb6d-6bb9bd380a44';
      const dupKey = `tenants/${TEST_TENANT_ID}/transactions/${dupFileId}/dups.ndjson`;
      const tx1 = {
        transactionId: 'txn-dup-1',
        amount: '50.00',
        currency: 'PLN',
        senderAccount: 'PL123456789012',
        receiverAccount: 'PL987654321098',
        timestamp: '2026-12-14T20:00:00.000Z',
      };
      const tx2 = {
        transactionId: 'txn-dup-2',
        amount: '75.00',
        currency: 'PLN',
        senderAccount: 'PL123456789012',
        receiverAccount: 'PL987654321098',
        timestamp: '2026-12-14T20:01:00.000Z',
      };
      const content = [tx1, tx1, tx2].map((t) => JSON.stringify(t)).join('\n');
      const dupHash = crypto.createHash('sha256').update(content).digest('hex');

      await s3Client.send(
        new PutObjectCommand({
          Bucket: TEST_BUCKET,
          Key: dupKey,
          Body: content,
          ContentType: 'application/x-ndjson',
        }),
      );

      await publishJob(dupFileId, dupKey, dupHash, 'corr-e2e-dup-tx');

      const completedJob = await waitForJobStatus(
        dupFileId,
        JobStatus.COMPLETED,
      );

      expect(completedJob?.status).toBe(JobStatus.COMPLETED);
      expect(completedJob?.processedCount).toBe(2);
      expect(completedJob?.skippedCount).toBe(1);

      const logs = await prisma.transactionLog.findMany({
        where: { jobId: dupFileId },
        orderBy: { transactionId: 'asc' },
      });
      expect(logs).toHaveLength(2);
    }, 20_000);

    it('should mark job FAILED and route message to tx-sync-jobs-dlq on missing S3 object (NoSuchKey)', async () => {
      const missingJobId = 'e0eebc99-9c0b-4ef8-bb6d-6bb9bd380a55';
      const missingKey = `tenants/${TEST_TENANT_ID}/transactions/${missingJobId}/missing.ndjson`;
      const missingHash = crypto
        .createHash('sha256')
        .update('missing-file')
        .digest('hex');

      await publishJob(
        missingJobId,
        missingKey,
        missingHash,
        'corr-e2e-missing',
      );

      const failedJob = await waitForJobStatus(missingJobId, JobStatus.FAILED);
      expect(failedJob?.status).toBe(JobStatus.FAILED);

      const dlqStart = Date.now();
      let dlqMessageContent: { jobId?: string } | null = null;
      while (Date.now() - dlqStart < 10_000) {
        const dlqMsg = await rabbitChannel.get('tx-sync-jobs-dlq', {
          noAck: true,
        });
        if (dlqMsg) {
          dlqMessageContent = JSON.parse(dlqMsg.content.toString('utf-8')) as {
            jobId?: string;
          };
          break;
        }
        await new Promise<void>((resolve) => {
          setTimeout(resolve, 150);
        });
      }

      expect(dlqMessageContent).not.toBeNull();
      expect(dlqMessageContent?.jobId).toBe(missingJobId);
    }, 20_000);
  });

  describe('Health Check (Docker Compose)', () => {
    it('should return readiness status ok when RabbitMQ, PostgreSQL, and Redis are connected', async () => {
      const server = app.getHttpServer() as unknown as Parameters<
        typeof request
      >[0];
      const response = await request(server)
        .get('/health/readiness')
        .expect(200);

      const body = response.body as {
        status: string;
        details: {
          rabbitmq: boolean;
          database: boolean;
          redis: boolean;
        };
      };
      expect(body).toHaveProperty('status', 'ok');
      expect(body).toHaveProperty('details');
      expect(body.details).toHaveProperty('rabbitmq', true);
      expect(body.details).toHaveProperty('database', true);
      expect(body.details).toHaveProperty('redis', true);
    });

    it('should return liveness status ok', async () => {
      const server = app.getHttpServer() as unknown as Parameters<
        typeof request
      >[0];
      const response = await request(server)
        .get('/health/liveness')
        .expect(200);

      const body = response.body as {
        status: string;
        timestamp: string;
      };
      expect(body).toHaveProperty('status', 'ok');
      expect(body).toHaveProperty('timestamp');
    });
  });
});
