import { Inject, Module, OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { S3Client } from '@aws-sdk/client-s3';

export const S3_CLIENT_TOKEN = Symbol('S3_CLIENT');

function resolveNonEmptyCredential(
  primary: string | undefined,
  fallback: string | undefined,
  credentialLabel: string,
): string {
  const primaryTrimmed = primary?.trim();
  if (primaryTrimmed) {
    return primaryTrimmed;
  }

  const fallbackTrimmed = fallback?.trim();
  if (fallbackTrimmed) {
    return fallbackTrimmed;
  }

  throw new Error(
    `Missing required non-empty S3 credential: ${credentialLabel}`,
  );
}

@Module({
  providers: [
    {
      provide: S3_CLIENT_TOKEN,
      inject: [ConfigService],
      useFactory: (configService: ConfigService): S3Client => {
        const accessKeyId = resolveNonEmptyCredential(
          configService.get<string>('AWS_ACCESS_KEY_ID'),
          configService.get<string>('MINIO_ROOT_USER'),
          'AWS_ACCESS_KEY_ID / MINIO_ROOT_USER',
        );
        const secretAccessKey = resolveNonEmptyCredential(
          configService.get<string>('AWS_SECRET_ACCESS_KEY'),
          configService.get<string>('MINIO_ROOT_PASSWORD'),
          'AWS_SECRET_ACCESS_KEY / MINIO_ROOT_PASSWORD',
        );

        return new S3Client({
          region: configService.getOrThrow<string>('S3_REGION'),
          endpoint: configService.getOrThrow<string>('S3_ENDPOINT_URL'),
          credentials: {
            accessKeyId,
            secretAccessKey,
          },
          forcePathStyle: true,
          requestHandler: {
            connectionTimeout: 5000,
            requestTimeout: 30000,
            socketTimeout: 30000,
            throwOnRequestTimeout: true,
          },
        });
      },
    },
  ],
  exports: [S3_CLIENT_TOKEN],
})
export class S3Module implements OnModuleDestroy {
  constructor(@Inject(S3_CLIENT_TOKEN) private readonly s3Client: S3Client) {}

  onModuleDestroy(): void {
    this.s3Client.destroy();
  }
}
