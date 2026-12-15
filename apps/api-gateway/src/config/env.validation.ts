import { z } from 'zod';

const nonEmptyTrimmed = (label: string) =>
  z.string().trim().min(1, `${label} must not be empty`);

export const gatewayEnvSchema = z
  .object({
    NODE_ENV: z
      .enum(['development', 'production', 'test'])
      .default('development'),
    PORT: z.coerce.number().int().positive().max(65535).default(3000),
    DATABASE_URL: nonEmptyTrimmed('DATABASE_URL'),
    RABBITMQ_HOST: nonEmptyTrimmed('RABBITMQ_HOST').default('localhost'),
    RABBITMQ_PORT: z.coerce.number().int().positive().max(65535).default(5672),
    RABBITMQ_DEFAULT_USER: nonEmptyTrimmed('RABBITMQ_DEFAULT_USER'),
    RABBITMQ_DEFAULT_PASS: nonEmptyTrimmed('RABBITMQ_DEFAULT_PASS'),
    RABBITMQ_VHOST: z.string().trim().min(1).default('/'),
    REDIS_HOST: nonEmptyTrimmed('REDIS_HOST').default('localhost'),
    REDIS_PORT: z.coerce.number().int().positive().max(65535).default(6379),
    REDIS_PASSWORD: z.string().optional(),
    REDIS_DB: z.coerce.number().int().min(0).default(0),
    S3_ENDPOINT_URL: nonEmptyTrimmed('S3_ENDPOINT_URL'),
    S3_REGION: nonEmptyTrimmed('S3_REGION'),
    S3_BUCKET_NAME: nonEmptyTrimmed('S3_BUCKET_NAME'),
    AWS_ACCESS_KEY_ID: z.string().optional(),
    AWS_SECRET_ACCESS_KEY: z.string().optional(),
    MINIO_ROOT_USER: z.string().optional(),
    MINIO_ROOT_PASSWORD: z.string().optional(),
    DEV_SECRET_TOKEN: nonEmptyTrimmed('DEV_SECRET_TOKEN'),
    DEV_USER_SECRET_TOKEN: z
      .string()
      .trim()
      .min(1, 'DEV_USER_SECRET_TOKEN must not be empty')
      .optional(),
    JWT_SECRET: z
      .string()
      .trim()
      .min(16, 'JWT_SECRET must be at least 16 characters long'),
    EXPECTED_CLIENT_ID: z.string().trim().min(1).optional(),
    CORS_ORIGINS: z.string().optional(),
  })
  .superRefine((env, ctx) => {
    if (env.NODE_ENV === 'production' && env.JWT_SECRET.length < 32) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['JWT_SECRET'],
        message: 'JWT_SECRET must be at least 32 characters in production',
      });
    }

    if (env.NODE_ENV === 'production' && !env.DEV_USER_SECRET_TOKEN) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['DEV_USER_SECRET_TOKEN'],
        message: 'DEV_USER_SECRET_TOKEN is required in production',
      });
    }

    const accessKey =
      env.AWS_ACCESS_KEY_ID?.trim() || env.MINIO_ROOT_USER?.trim();
    const secretKey =
      env.AWS_SECRET_ACCESS_KEY?.trim() || env.MINIO_ROOT_PASSWORD?.trim();

    if (!accessKey) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['AWS_ACCESS_KEY_ID'],
        message:
          'Either AWS_ACCESS_KEY_ID or MINIO_ROOT_USER must be non-empty',
      });
    }

    if (!secretKey) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        path: ['AWS_SECRET_ACCESS_KEY'],
        message:
          'Either AWS_SECRET_ACCESS_KEY or MINIO_ROOT_PASSWORD must be non-empty',
      });
    }
  });

export type GatewayEnv = z.infer<typeof gatewayEnvSchema>;

export function validateEnv(config: Record<string, unknown>): GatewayEnv {
  const result = gatewayEnvSchema.safeParse(config);
  if (!result.success) {
    const details = result.error.issues
      .map((issue) => `${issue.path.join('.') || 'env'}: ${issue.message}`)
      .join('; ');
    throw new Error(`Gateway environment validation failed: ${details}`);
  }

  return {
    ...result.data,
    DEV_USER_SECRET_TOKEN:
      result.data.DEV_USER_SECRET_TOKEN ?? 'dev-user-secret-token',
  };
}
