-- CreateSchema
CREATE SCHEMA IF NOT EXISTS "public";

-- CreateEnum
CREATE TYPE "JobStatus" AS ENUM ('PENDING', 'PROCESSING', 'COMPLETED', 'FAILED');

-- CreateTable
CREATE TABLE "IntegrationJob" (
    "id" UUID NOT NULL,
    "fileId" TEXT NOT NULL,
    "tenantId" TEXT NOT NULL,
    "expectedHash" TEXT,
    "status" "JobStatus" NOT NULL DEFAULT 'PENDING',
    "processedCount" INTEGER NOT NULL DEFAULT 0,
    "skippedCount" INTEGER NOT NULL DEFAULT 0,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "IntegrationJob_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "TransactionLog" (
    "id" UUID NOT NULL,
    "jobId" UUID NOT NULL,
    "transactionId" TEXT NOT NULL,
    "amount" DECIMAL(18,2) NOT NULL,
    "currency" TEXT NOT NULL,
    "senderAccount" TEXT NOT NULL,
    "receiverAccount" TEXT NOT NULL,
    "timestamp" TIMESTAMP(3) NOT NULL,

    CONSTRAINT "TransactionLog_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "IntegrationJob_fileId_key" ON "IntegrationJob"("fileId");

-- CreateIndex
CREATE INDEX "IntegrationJob_tenantId_createdAt_idx" ON "IntegrationJob"("tenantId", "createdAt");

-- CreateIndex
CREATE UNIQUE INDEX "IntegrationJob_tenantId_expectedHash_active_key"
ON "IntegrationJob" ("tenantId", "expectedHash")
WHERE "expectedHash" IS NOT NULL AND status IN ('PENDING', 'PROCESSING', 'COMPLETED');

-- CreateIndex
CREATE UNIQUE INDEX "TransactionLog_jobId_transactionId_key" ON "TransactionLog"("jobId", "transactionId");

-- AddForeignKey
ALTER TABLE "TransactionLog" ADD CONSTRAINT "TransactionLog_jobId_fkey" FOREIGN KEY ("jobId") REFERENCES "IntegrationJob"("id") ON DELETE CASCADE ON UPDATE CASCADE;
