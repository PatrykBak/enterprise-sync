import { validateEnv } from './env.validation';

describe('Worker validateEnv', () => {
  const validEnv = {
    NODE_ENV: 'development',
    WORKER_PORT: '3001',
    DATABASE_URL: 'postgresql://admin:password@localhost:5432/enterprise_db',
    RABBITMQ_HOST: 'localhost',
    RABBITMQ_PORT: '5672',
    RABBITMQ_DEFAULT_USER: 'admin',
    RABBITMQ_DEFAULT_PASS: 'password',
    REDIS_HOST: 'localhost',
    REDIS_PORT: '6379',
    REDIS_DB: '0',
    BATCH_SIZE: '500',
    S3_ENDPOINT_URL: 'http://localhost:9000',
    S3_REGION: 'eu-central-1',
    S3_BUCKET_NAME: 'transactions-bucket',
    AWS_ACCESS_KEY_ID: 'admin',
    AWS_SECRET_ACCESS_KEY: 'password',
  };

  it('should coerce WORKER_PORT, RABBITMQ_PORT, REDIS_PORT, REDIS_DB, and BATCH_SIZE', () => {
    const parsed = validateEnv(validEnv);

    expect(parsed.WORKER_PORT).toBe(3001);
    expect(parsed.RABBITMQ_PORT).toBe(5672);
    expect(parsed.REDIS_PORT).toBe(6379);
    expect(parsed.REDIS_DB).toBe(0);
    expect(parsed.BATCH_SIZE).toBe(500);
  });

  it('should reject invalid BATCH_SIZE or WORKER_PORT', () => {
    expect(() => validateEnv({ ...validEnv, BATCH_SIZE: '0' })).toThrow();
    expect(() => validateEnv({ ...validEnv, WORKER_PORT: '-5' })).toThrow();
  });

  it('should fail fast when DATABASE_URL is missing', () => {
    const { DATABASE_URL, ...withoutDb } = validEnv;
    void DATABASE_URL;

    expect(() => validateEnv(withoutDb)).toThrow(
      /Worker environment validation failed/,
    );
  });
});
