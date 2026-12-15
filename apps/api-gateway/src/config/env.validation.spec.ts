import { validateEnv } from './env.validation';

describe('Gateway validateEnv', () => {
  const validEnv = {
    NODE_ENV: 'development',
    PORT: '3000',
    DATABASE_URL: 'postgresql://admin:password@localhost:5432/enterprise_db',
    RABBITMQ_HOST: 'localhost',
    RABBITMQ_PORT: '5672',
    RABBITMQ_DEFAULT_USER: 'admin',
    RABBITMQ_DEFAULT_PASS: 'password',
    REDIS_HOST: 'localhost',
    REDIS_PORT: '6379',
    REDIS_DB: '0',
    S3_ENDPOINT_URL: 'http://localhost:9000',
    S3_REGION: 'eu-central-1',
    S3_BUCKET_NAME: 'transactions-bucket',
    MINIO_ROOT_USER: 'admin',
    MINIO_ROOT_PASSWORD: 'password',
    DEV_SECRET_TOKEN: 'dev-secret-token',
    JWT_SECRET: 'super-secret-jwt-key-dev',
  };

  it('should coerce numeric ports and REDIS_DB from strings', () => {
    const parsed = validateEnv(validEnv);

    expect(parsed.PORT).toBe(3000);
    expect(parsed.RABBITMQ_PORT).toBe(5672);
    expect(parsed.REDIS_PORT).toBe(6379);
    expect(parsed.REDIS_DB).toBe(0);
  });

  it('should reject missing required variables', () => {
    const { DATABASE_URL, ...withoutDb } = validEnv;
    void DATABASE_URL;

    expect(() => validateEnv(withoutDb)).toThrow(
      /Gateway environment validation failed/,
    );
  });

  it('should reject negative REDIS_DB or non-positive PORT', () => {
    expect(() => validateEnv({ ...validEnv, REDIS_DB: '-1' })).toThrow();
    expect(() => validateEnv({ ...validEnv, PORT: '0' })).toThrow();
    expect(() => validateEnv({ ...validEnv, RABBITMQ_PORT: 'abc' })).toThrow();
  });

  it('should enforce JWT_SECRET >= 32 characters and DEV_USER_SECRET_TOKEN in production', () => {
    expect(() =>
      validateEnv({
        ...validEnv,
        NODE_ENV: 'production',
        JWT_SECRET: 'short-dev-jwt-secret-key',
        DEV_USER_SECRET_TOKEN: 'prod-user-secret-token',
      }),
    ).toThrow(/32 characters in production/);

    expect(() =>
      validateEnv({
        ...validEnv,
        NODE_ENV: 'production',
        JWT_SECRET: 'enterprise-sync-jwt-secret-key-change-in-production',
      }),
    ).toThrow(/DEV_USER_SECRET_TOKEN is required in production/);

    const prodValid = validateEnv({
      ...validEnv,
      NODE_ENV: 'production',
      JWT_SECRET: 'enterprise-sync-jwt-secret-key-change-in-production',
      DEV_USER_SECRET_TOKEN: 'prod-user-secret-token',
    });
    expect(prodValid.NODE_ENV).toBe('production');
    expect(prodValid.DEV_USER_SECRET_TOKEN).toBe('prod-user-secret-token');
  });

  it('should default DEV_USER_SECRET_TOKEN in development/test when omitted', () => {
    const parsed = validateEnv(validEnv);
    expect(parsed.DEV_USER_SECRET_TOKEN).toBe('dev-user-secret-token');
  });

  it('should require non-empty S3 credentials even when AWS keys are empty strings', () => {
    expect(() =>
      validateEnv({
        ...validEnv,
        AWS_ACCESS_KEY_ID: '',
        AWS_SECRET_ACCESS_KEY: '',
        MINIO_ROOT_USER: '',
        MINIO_ROOT_PASSWORD: '',
      }),
    ).toThrow(/MINIO_ROOT_USER/);
  });
});
