import {
  Controller,
  Get,
  Post,
  Param,
  ParseUUIDPipe,
  UseInterceptors,
  UseGuards,
  BadRequestException,
  UnauthorizedException,
  HttpCode,
  HttpStatus,
  Headers,
  Req,
} from '@nestjs/common';
import type { Request } from 'express';
import { AppService, type SyncJobStatusDto } from './app.service';
import { FastStreamToS3Interceptor } from './interceptors/fast-stream-s3.interceptor';
import { UploadedS3File } from './uploaded-s3-file.decorator';
import type { S3UploadResult } from './s3-upload-result.interface';
import { JwtAuthGuard } from './auth/jwt-auth.guard';
import type { JwtPayload } from './auth/jwt.strategy';
import { RolesGuard } from './auth/roles.guard';
import { Roles } from './auth/roles.decorator';
import { ClsService } from 'nestjs-cls';

@Controller('api')
export class AppController {
  constructor(
    private readonly appService: AppService,
    private readonly clsService: ClsService,
  ) {}

  @Post('sync-transactions')
  @HttpCode(HttpStatus.ACCEPTED)
  @UseGuards(JwtAuthGuard, RolesGuard)
  @Roles('admin')
  @UseInterceptors(FastStreamToS3Interceptor)
  async syncTransactions(
    @UploadedS3File() uploadedFile: S3UploadResult,
    @Headers('x-expected-hash') expectedHash: string | undefined,
    @Req() req: Request,
  ): Promise<{ status: 'accepted'; jobId: string; correlationId: string }> {
    if (!uploadedFile) {
      throw new BadRequestException('File was not uploaded');
    }

    if (!expectedHash) {
      throw new BadRequestException('Missing required header: X-Expected-Hash');
    }

    const user = req.user as JwtPayload | undefined;
    if (!user?.tenantId) {
      throw new UnauthorizedException('Missing authenticated tenant context');
    }

    const correlationId =
      this.clsService.get<string>('correlationId') ?? 'not-provided';

    const jobId = await this.appService.processSyncTransaction(
      uploadedFile,
      uploadedFile.sha256,
      correlationId,
      user.tenantId,
    );

    return {
      status: 'accepted',
      jobId,
      correlationId,
    };
  }

  @Get('sync-transactions/:jobId')
  @UseGuards(JwtAuthGuard)
  async getSyncJobStatus(
    @Param('jobId', new ParseUUIDPipe()) jobId: string,
    @Req() req: Request,
  ): Promise<SyncJobStatusDto> {
    const user = req.user as JwtPayload | undefined;
    if (!user?.tenantId) {
      throw new UnauthorizedException('Missing authenticated tenant context');
    }

    return this.appService.getSyncJobStatus(jobId, user.tenantId);
  }
}
