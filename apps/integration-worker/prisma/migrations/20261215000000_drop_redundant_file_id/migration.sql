-- Drop redundant IntegrationJob.fileId column and its unique index; IntegrationJob.id (UUID) is the sole job identifier.
DROP INDEX IF EXISTS "IntegrationJob_fileId_key";

ALTER TABLE "IntegrationJob" DROP COLUMN IF EXISTS "fileId";
