import {
  CallHandler,
  ExecutionContext,
  Injectable,
  NestInterceptor,
  BadRequestException,
  ConflictException,
  PayloadTooLargeException,
  InternalServerErrorException,
  UnauthorizedException,
  HttpException,
  HttpStatus,
  Inject,
  Optional,
} from '@nestjs/common';
import type { Request } from 'express';
import * as path from 'path';
import busboy from 'busboy';
import { Upload } from '@aws-sdk/lib-storage';
import { S3Client, DeleteObjectCommand } from '@aws-sdk/client-s3';
import { Observable, from, switchMap } from 'rxjs';
import { PassThrough, Transform, type TransformCallback } from 'stream';
import { pipeline } from 'stream/promises';
import { createHash, randomUUID, type BinaryLike } from 'crypto';
import { S3_CLIENT_TOKEN } from '../s3.module';
import { ConfigService } from '@nestjs/config';
import { S3UploadResult } from '../s3-upload-result.interface';
import { AppLogger } from '@enterprise-sync/shared';
import type { JwtPayload } from '../auth/jwt.strategy';
import { JobsRepository } from '../jobs/jobs.repository';

const MAX_FILE_SIZE_BYTES = 2 * 1024 * 1024 * 1024; // 2 GB
const S3_UPLOAD_QUEUE_SIZE = 4;
const S3_UPLOAD_PART_SIZE_BYTES = 5 * 1024 * 1024; // 5 MB
const SHA256_HEX_REGEX = /^[a-f0-9]{64}$/;
const MAX_FILENAME_LENGTH = 100;

@Injectable()
export class FastStreamToS3Interceptor implements NestInterceptor {
  private readonly bucketName: string;
  private readonly ALLOWED_MIME_TYPES = [
    'application/x-ndjson',
    'application/octet-stream',
    'application/json',
  ];

  constructor(
    @Inject(S3_CLIENT_TOKEN) private readonly s3Client: S3Client,
    private readonly configService: ConfigService,
    @Optional() private readonly jobsRepository?: JobsRepository,
    @Optional()
    private readonly logger: AppLogger = new AppLogger(
      undefined,
      FastStreamToS3Interceptor.name,
    ),
  ) {
    this.bucketName = this.configService.getOrThrow<string>('S3_BUCKET_NAME');
  }

  intercept(context: ExecutionContext, next: CallHandler): Observable<unknown> {
    const req = context.switchToHttp().getRequest<Request>();

    const contentType = req.headers['content-type'];
    if (!contentType?.includes('multipart/form-data')) {
      throw new BadRequestException(
        'Expected Content-Type: multipart/form-data header.',
      );
    }

    const user = req.user as JwtPayload | undefined;
    if (!user?.tenantId || user.tenantId.trim().length === 0) {
      throw new UnauthorizedException('Missing authenticated tenant context.');
    }

    const expectedHash = this.extractExpectedHash(req);

    return from(
      this.checkDuplicateAndUpload(req, expectedHash, user.tenantId),
    ).pipe(
      switchMap((uploadResult: S3UploadResult) => {
        Object.assign(req, { uploadedFile: uploadResult });
        return next.handle();
      }),
    );
  }

  private async checkDuplicateAndUpload(
    req: Request,
    expectedHash: string,
    tenantId: string,
  ): Promise<S3UploadResult> {
    if (this.jobsRepository) {
      const existingJob = await this.jobsRepository.findActiveJobByHash(
        tenantId,
        expectedHash,
      );
      if (existingJob) {
        throw new ConflictException({
          statusCode: HttpStatus.CONFLICT,
          message:
            'Duplicate file upload: an active or completed job already exists for this tenant and file hash.',
          jobId: existingJob.id,
        });
      }
    }

    return this.processUpload(req, expectedHash, tenantId);
  }

  private extractExpectedHash(req: Request): string {
    const expectedHashRaw = req.headers['x-expected-hash'];
    const expectedHash = Array.isArray(expectedHashRaw)
      ? expectedHashRaw[0]
      : expectedHashRaw;

    if (!expectedHash || expectedHash.trim().length === 0) {
      throw new BadRequestException(
        'Missing required checksum header: X-Expected-Hash.',
      );
    }

    const normalized = expectedHash
      .trim()
      .toLowerCase()
      .replace(/^sha256:/, '');

    if (!SHA256_HEX_REGEX.test(normalized)) {
      throw new BadRequestException(
        'Invalid X-Expected-Hash format: expected 64-character SHA-256 hex digest.',
      );
    }

    return normalized;
  }

  private sanitizeFilename(rawFilename: string | undefined): string {
    const baseName = path.posix
      .basename((rawFilename ?? 'data.ndjson').replace(/\\/g, '/'))
      .replace(/\.\./g, '_')
      .replace(/[^a-zA-Z0-9._-]/g, '_')
      .slice(0, MAX_FILENAME_LENGTH);

    if (baseName.length === 0 || baseName === '.' || baseName === '..') {
      return 'data.ndjson';
    }

    return baseName;
  }

  private async safeAbortUpload(
    uploadTask: Upload | undefined,
    uploadObjectKey: string,
  ): Promise<void> {
    if (!uploadTask) {
      return;
    }

    try {
      await uploadTask.abort();
    } catch (err: unknown) {
      this.logger.error(
        `Failed to abort S3 upload task for key ${uploadObjectKey}`,
        err instanceof Error ? err.stack : String(err),
      );
    }
  }

  private async safeDeleteObject(uploadObjectKey: string): Promise<void> {
    if (uploadObjectKey === 'unknown') {
      return;
    }

    try {
      await this.s3Client.send(
        new DeleteObjectCommand({
          Bucket: this.bucketName,
          Key: uploadObjectKey,
        }),
        { abortSignal: AbortSignal.timeout(5000) },
      );
    } catch (cleanupError: unknown) {
      this.logger.error(
        `Failed to delete partial or corrupted S3 object for key ${uploadObjectKey}:`,
        cleanupError instanceof Error
          ? cleanupError.stack
          : String(cleanupError),
      );
    }
  }

  private async processUpload(
    req: Request,
    expectedHash: string,
    tenantId: string,
  ): Promise<S3UploadResult> {
    if (req.destroyed || req.readableEnded) {
      throw new BadRequestException('Request stream is already closed.');
    }

    return new Promise((resolve, reject) => {
      const bb = busboy({
        headers: req.headers,
        limits: { fileSize: MAX_FILE_SIZE_BYTES, files: 1 },
      });

      let isFileDetected = false;
      let aborted = false;
      let settled = false;
      let uploadTask: Upload | undefined;
      let uploadObjectKey = 'unknown';
      let activePassThrough: PassThrough | undefined;

      const stopBusboy = () => {
        req.unpipe(bb);
        if (!bb.destroyed) {
          bb.destroy();
        }
      };

      const cleanupListeners = () => {
        req.off('close', onReqClose);
        req.off('error', onReqError);
      };

      const finishResolve = (result: S3UploadResult) => {
        if (settled) return;
        settled = true;
        cleanupListeners();
        resolve(result);
      };

      const finishReject = (err: Error) => {
        if (settled) return;
        settled = true;
        cleanupListeners();
        reject(err);
      };

      const cleanupFailedUpload = async () => {
        stopBusboy();
        await this.safeAbortUpload(uploadTask, uploadObjectKey);
        await this.safeDeleteObject(uploadObjectKey);
      };

      const onReqClose = () => {
        if (req.complete || settled) {
          return;
        }
        this.logger.warn(
          'Client closed HTTP connection before upload completed. Terminating upload...',
        );
        aborted = true;
        stopBusboy();
        const abortErr = new BadRequestException(
          'Connection closed by the client.',
        );
        if (activePassThrough && !activePassThrough.destroyed) {
          activePassThrough.destroy(abortErr);
        } else {
          void cleanupFailedUpload().finally(() => {
            finishReject(abortErr);
          });
        }
      };

      const onReqError = (err: Error) => {
        this.logger.error('Request stream error during upload', err.stack);
        aborted = true;
        stopBusboy();
        const streamErr = new BadRequestException('Request stream error.');
        if (activePassThrough && !activePassThrough.destroyed) {
          activePassThrough.destroy(streamErr);
        } else {
          void cleanupFailedUpload().finally(() => {
            finishReject(streamErr);
          });
        }
      };

      req.on('close', onReqClose);
      req.on('error', onReqError);

      bb.on('file', (_name, fileStream, info) => {
        isFileDetected = true;
        const { filename, mimeType } = info;

        if (!this.ALLOWED_MIME_TYPES.includes(mimeType)) {
          fileStream.resume();
          finishReject(
            new BadRequestException(
              `Invalid file type: ${mimeType}. Allowed types: ${this.ALLOWED_MIME_TYPES.join(
                ', ',
              )}`,
            ),
          );
          stopBusboy();
          return;
        }

        const jobId = randomUUID();
        const safeName = this.sanitizeFilename(filename);
        uploadObjectKey = `tenants/${tenantId}/transactions/${jobId}/${safeName}`;

        const hasher = createHash('sha256');

        const hashTransform = new Transform({
          transform(chunk: Buffer, _encoding: string, cb: TransformCallback) {
            hasher.update(chunk as BinaryLike);
            cb(null, chunk);
          },
        });

        const passThrough = new PassThrough();
        activePassThrough = passThrough;

        uploadTask = new Upload({
          client: this.s3Client,
          params: {
            Bucket: this.bucketName,
            Key: uploadObjectKey,
            Body: passThrough,
            ContentType: mimeType,
          },
          queueSize: S3_UPLOAD_QUEUE_SIZE,
          partSize: S3_UPLOAD_PART_SIZE_BYTES,
        });

        const uploadPromise = uploadTask.done();
        // Immediately destroy passThrough on early S3 failure so pipeline() unblocks instead of deadlocking on backpressure.
        uploadPromise.catch((uploadErr: unknown) => {
          stopBusboy();
          const err =
            uploadErr instanceof Error
              ? uploadErr
              : new Error(String(uploadErr));
          if (!passThrough.destroyed) {
            passThrough.destroy(err);
          }
        });

        const pipelinePromise = pipeline(
          fileStream,
          hashTransform,
          passThrough,
        );

        fileStream.on('limit', () => {
          stopBusboy();
          fileStream.resume();
          const limitErr = new PayloadTooLargeException(
            `File exceeded the allowed size limit (${MAX_FILE_SIZE_BYTES} bytes).`,
          );
          if (!passThrough.destroyed) {
            passThrough.destroy(limitErr);
          }
        });

        void this.handleUploadCompletion(
          pipelinePromise,
          uploadPromise,
          hasher,
          expectedHash,
          uploadObjectKey,
          jobId,
          cleanupFailedUpload,
          finishResolve,
          finishReject,
        );
      });

      bb.on('close', () => {
        if (!aborted && !isFileDetected && !settled) {
          finishReject(
            new BadRequestException('No file found in the request.'),
          );
        }
      });

      bb.on('error', (err: Error) => {
        this.logger.error(
          'Busboy parsing error. Terminating upload...',
          err.stack,
        );
        aborted = true;
        stopBusboy();
        const parseErr = new BadRequestException(
          'Invalid multipart upload payload.',
        );
        if (activePassThrough && !activePassThrough.destroyed) {
          activePassThrough.destroy(parseErr);
        } else {
          void cleanupFailedUpload().finally(() => {
            finishReject(parseErr);
          });
        }
      });

      req.pipe(bb);
    });
  }

  private async handleUploadCompletion(
    pipelinePromise: Promise<void>,
    uploadPromise: Promise<unknown>,
    hasher: ReturnType<typeof createHash>,
    expectedHash: string,
    uploadObjectKey: string,
    jobId: string,
    cleanupFailedUpload: () => Promise<void>,
    finishResolve: (value: S3UploadResult) => void,
    finishReject: (error: Error) => void,
  ): Promise<void> {
    try {
      await Promise.all([pipelinePromise, uploadPromise]);
      const calculatedHash = hasher.digest('hex');

      if (calculatedHash !== expectedHash) {
        this.logger.warn(
          `[Integrity Error] Hash mismatch for key ${uploadObjectKey}. Expected: ${expectedHash}, Got: ${calculatedHash}. Aborting upload.`,
        );
        await cleanupFailedUpload();
        finishReject(new BadRequestException('Checksum mismatch'));
        return;
      }

      this.logger.log(
        `Hash and S3 upload completed for key ${uploadObjectKey}.`,
      );

      const result: S3UploadResult = {
        jobId,
        sha256: calculatedHash,
        objectKey: uploadObjectKey,
      };

      finishResolve(result);
    } catch (error: unknown) {
      await cleanupFailedUpload();

      if (error instanceof HttpException) {
        finishReject(error);
        return;
      }

      this.logger.error(
        `Streaming or upload failed for key ${uploadObjectKey}. Aborted.`,
        error instanceof Error ? error.stack : String(error),
      );
      finishReject(new InternalServerErrorException('File upload failed'));
    }
  }
}
