import {
  Injectable,
  Inject,
  ConflictException,
  HttpStatus,
  ServiceUnavailableException,
  Optional,
} from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { S3Client, DeleteObjectCommand } from '@aws-sdk/client-s3';
import { RabbitMQService } from './rabbitmq.service';
import { S3_CLIENT_TOKEN } from './s3.module';
import { S3UploadResult } from './s3-upload-result.interface';
import { AppLogger, type SyncJobPayload } from '@enterprise-sync/shared';
import { randomUUID } from 'crypto';
import { JobsRepository } from './jobs/jobs.repository';

@Injectable()
export class AppService {
  private readonly bucketName: string;

  constructor(
    @Inject(S3_CLIENT_TOKEN) private readonly s3Client: S3Client,
    private readonly configService: ConfigService,
    private readonly rabbitMQService: RabbitMQService,
    @Optional() private readonly jobsRepository?: JobsRepository,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      undefined,
      AppService.name,
    ),
  ) {
    this.bucketName = this.configService.getOrThrow<string>('S3_BUCKET_NAME');
  }

  async processSyncTransaction(
    uploadedFile: S3UploadResult,
    expectedHash: string,
    correlationId: string,
    tenantId: string,
  ): Promise<void> {
    if (this.jobsRepository) {
      const createResult = await this.jobsRepository.createPendingJob(
        uploadedFile.fileId,
        tenantId,
        expectedHash,
      );

      if (!createResult.created) {
        await this.rollbackS3Object(uploadedFile.objectKey);
        throw new ConflictException({
          statusCode: HttpStatus.CONFLICT,
          message:
            'Duplicate file upload: an active or completed job already exists for this tenant and file hash.',
          jobId: createResult.existingJobId,
        });
      }
    }

    const payload: SyncJobPayload = {
      messageId: randomUUID(),
      fileId: uploadedFile.fileId,
      objectKey: uploadedFile.objectKey,
      bucket: this.bucketName,
      expectedHash,
      correlationId,
      tenantId,
      uploadedAt: new Date().toISOString(),
    };

    try {
      await this.rabbitMQService.publish(payload, correlationId);
      this.logger.log(
        `Event successfully published to the broker for file: ${uploadedFile.fileId}`,
      );
    } catch (error: unknown) {
      this.logger.error(
        `Failed to publish event for file ${uploadedFile.fileId}:`,
        error instanceof Error ? error.stack : String(error),
      );

      await this.rollbackS3Object(uploadedFile.objectKey);

      if (this.jobsRepository) {
        try {
          await this.jobsRepository.deletePendingJob(uploadedFile.fileId);
        } catch (dbErr: unknown) {
          this.logger.error(
            `Failed to delete pending job ${uploadedFile.fileId} during rollback:`,
            dbErr instanceof Error ? dbErr.stack : String(dbErr),
          );
        }
      }

      throw new ServiceUnavailableException(
        'System temporarily unavailable. File rejected.',
      );
    }
  }

  private async rollbackS3Object(objectKey: string): Promise<void> {
    try {
      await this.s3Client.send(
        new DeleteObjectCommand({
          Bucket: this.bucketName,
          Key: objectKey,
        }),
        { abortSignal: AbortSignal.timeout(5000) },
      );
      this.logger.warn(
        `Successfully rolled back S3 object for key: ${objectKey}`,
      );
    } catch (s3Error: unknown) {
      this.logger.error(
        `Failed to delete S3 file ${objectKey} during rollback:`,
        s3Error instanceof Error ? s3Error.stack : String(s3Error),
      );
    }
  }
}
