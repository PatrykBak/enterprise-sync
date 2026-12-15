export interface SyncJobPayload {
  messageId?: string;
  jobId: string;
  objectKey: string;
  bucket?: string;
  expectedHash: string;
  correlationId: string;
  tenantId: string;
  uploadedAt?: string;
}

export const CORRELATION_ID_REGEX = /^[a-zA-Z0-9._-]{1,128}$/;
export const TENANT_ID_REGEX = /^[a-zA-Z0-9._-]{1,128}$/;

export function isValidCorrelationId(value: unknown): value is string {
  return typeof value === 'string' && CORRELATION_ID_REGEX.test(value.trim());
}
