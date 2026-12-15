import { Test, TestingModule } from '@nestjs/testing';
import { INestApplication, ValidationPipe } from '@nestjs/common';
import { CreateBucketCommand, S3Client } from '@aws-sdk/client-s3';
import { connect, type ChannelModel, type ConfirmChannel } from 'amqplib';
import Redis from 'ioredis';
import pg from 'pg';
import crypto from 'node:crypto';
import request from 'supertest';
import { App } from 'supertest/types';
import { AppModule } from '../src/app.module';

describe('API Gateway (e2e)', () => {
  let app: INestApplication<App>;
  let pgPool: pg.Pool;
  let redisClient: Redis;
  let s3Client: S3Client;
  let rabbitConnection: ChannelModel;
  let rabbitChannel: ConfirmChannel;

  const TEST_BUCKET = 'transactions-bucket';

  const computeSha256 = (content: string): string =>
    crypto.createHash('sha256').update(content, 'utf-8').digest('hex');

  const loginAs = async (
    clientId: string,
    clientSecret = clientId === 'tenant-b'
      ? process.env.DEV_USER_SECRET_TOKEN
      : process.env.DEV_SECRET_TOKEN,
  ): Promise<string> => {
    const response = await request(app.getHttpServer())
      .post('/auth/login')
      .send({
        clientId,
        clientSecret,
      })
      .expect(200);

    return (response.body as { accessToken: string }).accessToken;
  };

  beforeAll(async () => {
    process.env.DATABASE_URL ??=
      'postgresql://admin:password@localhost:5432/enterprise_db';
    process.env.RABBITMQ_HOST ??= 'localhost';
    process.env.RABBITMQ_PORT ??= '5672';
    process.env.RABBITMQ_DEFAULT_USER ??= 'admin';
    process.env.RABBITMQ_DEFAULT_PASS ??= 'password';
    process.env.REDIS_HOST ??= 'localhost';
    process.env.REDIS_PORT ??= '6379';
    process.env.REDIS_DB ??= '0';
    process.env.S3_ENDPOINT_URL ??= 'http://localhost:9000';
    process.env.S3_REGION ??= 'eu-central-1';
    process.env.S3_BUCKET_NAME = TEST_BUCKET;
    process.env.AWS_ACCESS_KEY_ID ??= 'admin';
    process.env.AWS_SECRET_ACCESS_KEY ??= 'password';
    process.env.JWT_SECRET = 'super-secret-jwt-key-dev';
    process.env.DEV_SECRET_TOKEN = 'dev-secret-token';
    process.env.DEV_USER_SECRET_TOKEN = 'dev-user-secret-token';
    process.env.EXPECTED_CLIENT_ID = 'client-test';

    s3Client = new S3Client({
      region: process.env.S3_REGION,
      endpoint: process.env.S3_ENDPOINT_URL,
      credentials: {
        accessKeyId: process.env.AWS_ACCESS_KEY_ID,
        secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY,
      },
      forcePathStyle: true,
    });

    try {
      await s3Client.send(new CreateBucketCommand({ Bucket: TEST_BUCKET }));
    } catch {
      // Bucket already exists in MinIO.
    }

    pgPool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
    redisClient = new Redis({
      host: process.env.REDIS_HOST,
      port: Number(process.env.REDIS_PORT),
      db: Number(process.env.REDIS_DB),
    });

    const rabbitUrl = `amqp://${encodeURIComponent(process.env.RABBITMQ_DEFAULT_USER)}:${encodeURIComponent(process.env.RABBITMQ_DEFAULT_PASS)}@${process.env.RABBITMQ_HOST}:${process.env.RABBITMQ_PORT}`;
    rabbitConnection = (await connect(rabbitUrl, {
      heartbeat: 30,
      timeout: 10000,
    })) as unknown as ChannelModel;
    rabbitChannel = await rabbitConnection.createConfirmChannel();

    const moduleFixture: TestingModule = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    app = moduleFixture.createNestApplication();

    app.useGlobalPipes(
      new ValidationPipe({
        whitelist: true,
        transform: true,
        forbidNonWhitelisted: true,
      }),
    );

    await app.init();
  }, 60_000);

  beforeEach(async () => {
    await pgPool.query('DELETE FROM "IntegrationJob"');
    await redisClient.flushdb();
    try {
      await rabbitChannel.purgeQueue('tx-sync-jobs-v2');
      await rabbitChannel.purgeQueue('tx-sync-jobs-dlq');
    } catch {
      // Queues may not exist before first assertion.
    }
  });

  afterAll(async () => {
    if (app) {
      try {
        await app.close();
      } catch (err) {
        console.error('Error closing app:', err);
      }
    }
    if (pgPool) {
      try {
        await pgPool.end();
      } catch (err) {
        console.error('Error closing pgPool:', err);
      }
    }
    if (rabbitChannel) {
      try {
        await rabbitChannel.close();
      } catch (err) {
        console.error('Error closing rabbitChannel:', err);
      }
    }
    if (rabbitConnection) {
      try {
        await rabbitConnection.close();
      } catch (err) {
        console.error('Error closing rabbitConnection:', err);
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
      } catch (err) {
        console.error('Error destroying s3Client:', err);
      }
    }
  }, 30_000);

  describe('Health Probes', () => {
    it('/health/liveness (GET) should return 200 OK', () => {
      return request(app.getHttpServer())
        .get('/health/liveness')
        .expect(200)
        .expect({ status: 'ok' });
    });

    it('/health/readiness (GET) should return 200 OK with RabbitMQ, PostgreSQL, and Redis up', async () => {
      const response = await request(app.getHttpServer())
        .get('/health/readiness')
        .expect(200);

      expect(response.body).toMatchObject({
        status: 'ok',
        details: {
          rabbitmq: true,
          database: true,
          redis: true,
        },
      });
    });
  });

  describe('Authentication & RBAC', () => {
    it('/auth/login (POST) should reject invalid client secret and cross-tenant secret with 401 Unauthorized', async () => {
      await request(app.getHttpServer())
        .post('/auth/login')
        .send({
          clientId: 'client-test',
          clientSecret: 'invalid-secret',
        })
        .expect(401);

      await request(app.getHttpServer())
        .post('/auth/login')
        .send({
          clientId: 'tenant-b',
          clientSecret: process.env.DEV_SECRET_TOKEN,
        })
        .expect(401);
    });

    it('/api/sync-transactions (POST) should reject unauthenticated requests with 401', () => {
      return request(app.getHttpServer())
        .post('/api/sync-transactions')
        .expect(401);
    });

    it('/api/sync-transactions/:jobId (GET) should reject unauthenticated requests with 401', () => {
      return request(app.getHttpServer())
        .get('/api/sync-transactions/11111111-1111-4111-8111-111111111111')
        .expect(401);
    });

    it('/api/sync-transactions (POST) should return 403 Forbidden when tenant-b (role user) attempts upload', async () => {
      const tenantBToken = await loginAs('tenant-b');

      await request(app.getHttpServer())
        .post('/api/sync-transactions')
        .set('Authorization', `Bearer ${tenantBToken}`)
        .expect(403);
    });
  });

  describe('Sync Transactions Lifecycle, BOLA Isolation & Deduplication', () => {
    it('should complete POST -> GET job status cycle (including COMPLETED counts) and enforce BOLA 404 isolation', async () => {
      const tenantAToken = await loginAs('tenant-a');
      const tenantBToken = await loginAs('tenant-b');

      const ndjson = [
        JSON.stringify({
          transactionId: 'e2e-gw-1',
          amount: '120.50',
          currency: 'PLN',
          senderAccount: 'PL1234567890123456',
          receiverAccount: 'PL6543210987654321',
          timestamp: '2026-12-14T20:00:00.000Z',
        }),
      ].join('\n');
      const hash = computeSha256(ndjson);

      const uploadResponse = await request(app.getHttpServer())
        .post('/api/sync-transactions')
        .set('Authorization', `Bearer ${tenantAToken}`)
        .set('X-Expected-Hash', hash)
        .attach('file', Buffer.from(ndjson, 'utf-8'), {
          filename: 'cycle.ndjson',
          contentType: 'application/x-ndjson',
        })
        .expect(202);

      const uploadBody = uploadResponse.body as {
        status: string;
        jobId: string;
        correlationId: string;
      };

      expect(uploadBody.status).toBe('accepted');
      expect(uploadBody.jobId).toMatch(
        /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
      );
      expect(typeof uploadBody.correlationId).toBe('string');

      const pendingStatus = await request(app.getHttpServer())
        .get(`/api/sync-transactions/${uploadBody.jobId}`)
        .set('Authorization', `Bearer ${tenantAToken}`)
        .expect(200);

      expect(pendingStatus.body).toMatchObject({
        jobId: uploadBody.jobId,
        status: 'PENDING',
        processedCount: 0,
        skippedCount: 0,
      });

      await pgPool.query(
        `UPDATE "IntegrationJob"
         SET status = 'COMPLETED', "processedCount" = 4, "skippedCount" = 1, "updatedAt" = NOW()
         WHERE id = $1`,
        [uploadBody.jobId],
      );

      const completedStatus = await request(app.getHttpServer())
        .get(`/api/sync-transactions/${uploadBody.jobId}`)
        .set('Authorization', `Bearer ${tenantAToken}`)
        .expect(200);

      const completedBody = completedStatus.body as Record<string, unknown>;
      expect(completedBody).toMatchObject({
        jobId: uploadBody.jobId,
        status: 'COMPLETED',
        processedCount: 4,
        skippedCount: 1,
      });
      expect(completedBody).toHaveProperty('createdAt');
      expect(completedBody).toHaveProperty('updatedAt');
      expect(completedBody).not.toHaveProperty('expectedHash');
      expect(completedBody).not.toHaveProperty('tenantId');
      expect(completedBody).not.toHaveProperty('fileId');

      // BOLA check: tenant-b must receive 404 (not 403) for tenant-a's jobId
      await request(app.getHttpServer())
        .get(`/api/sync-transactions/${uploadBody.jobId}`)
        .set('Authorization', `Bearer ${tenantBToken}`)
        .expect(404);

      // ParseUUIDPipe validation check
      await request(app.getHttpServer())
        .get('/api/sync-transactions/not-a-valid-uuid')
        .set('Authorization', `Bearer ${tenantAToken}`)
        .expect(400);
    });

    it('should reject duplicate file upload for the same tenant with 409 Conflict', async () => {
      const tenantAToken = await loginAs('tenant-a');
      const ndjson = JSON.stringify({
        transactionId: 'e2e-dup-1',
        amount: '99.00',
        currency: 'EUR',
        senderAccount: 'DE1234567890123456',
        receiverAccount: 'DE6543210987654321',
        timestamp: '2026-12-14T20:05:00.000Z',
      });
      const hash = computeSha256(ndjson);

      const firstResponse = await request(app.getHttpServer())
        .post('/api/sync-transactions')
        .set('Authorization', `Bearer ${tenantAToken}`)
        .set('X-Expected-Hash', hash)
        .attach('file', Buffer.from(ndjson, 'utf-8'), {
          filename: 'dup.ndjson',
          contentType: 'application/x-ndjson',
        })
        .expect(202);

      const firstJobId = (firstResponse.body as { jobId: string }).jobId;

      const duplicateResponse = await request(app.getHttpServer())
        .post('/api/sync-transactions')
        .set('Authorization', `Bearer ${tenantAToken}`)
        .set('X-Expected-Hash', hash)
        .attach('file', Buffer.from(ndjson, 'utf-8'), {
          filename: 'dup.ndjson',
          contentType: 'application/x-ndjson',
        })
        .expect(409);

      expect(duplicateResponse.body).toMatchObject({
        statusCode: 409,
        jobId: firstJobId,
      });
    });
  });
});
