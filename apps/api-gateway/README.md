# API Gateway

HTTP entry point for the Enterprise Sync system. The gateway authenticates clients, enforces RBAC and tenant isolation via JWT, deduplicates uploads in PostgreSQL, streams NDJSON files directly to MinIO, verifies SHA-256 checksums on the fly, publishes processing events to RabbitMQ, and exposes tenant-scoped job status queries.

## Responsibilities

- Authenticating clients and issuing JWT access tokens (`tenant-a` as `admin`, `tenant-b` as `user`).
- Authorizing upload requests with the `admin` role (`RolesGuard`).
- Streaming multipart uploads to MinIO with Busboy without buffering whole files in memory.
- Calculating SHA-256 checksums while streaming and rejecting mismatched uploads.
- Enforcing per-tenant file deduplication in PostgreSQL (`IntegrationJob`) before and during upload.
- Publishing persistent events to the `integration.events` topic exchange via a confirm channel.
- Rolling back S3 objects and `PENDING` DB rows if broker publication fails.
- Exposing tenant-scoped job status (`GET /api/sync-transactions/:jobId`) with BOLA protection (`404` across tenants).
- Applying resilient Redis-backed rate limiting and exposing health probes.

## API endpoints

| Method | Endpoint | Access | Description |
| --- | --- | --- | --- |
| `POST` | `/auth/login` | Public | Exchanges client credentials for a JWT valid for 1 hour. |
| `POST` | `/api/sync-transactions` | JWT with `admin` role | Streams an NDJSON file to MinIO, creates a `PENDING` job, and publishes an event. |
| `GET` | `/api/sync-transactions/:jobId` | Authenticated JWT | Returns job status and counts scoped to the caller's `tenantId` (`404` otherwise). |
| `GET` | `/health/liveness` | Public | Checks HTTP process availability. |
| `GET` | `/health/readiness` | Public | Checks RabbitMQ connection state, PostgreSQL `SELECT 1`, and Redis `PING`. |

For a complete upload example, see the [end-to-end walkthrough](../../README.md#end-to-end-upload-walkthrough) in the root README.

## Authentication & RBAC

`AuthService` validates `clientSecret` using `crypto.timingSafeEqual` over SHA-256 digests (`DEV_SECRET_TOKEN` for `tenant-a` / `EXPECTED_CLIENT_ID`, and `DEV_USER_SECRET_TOKEN` for `tenant-b`) and signs a JWT containing `{ sub, tenantId, role }`:

| `clientId` | `tenantId` | `role` | Upload (`POST`) | Status (`GET`) |
| --- | --- | --- | --- | --- |
| `tenant-a` (or `EXPECTED_CLIENT_ID`, default `admin-client`) | `tenant-a` | `admin` | Allowed (`202`) | Own jobs (`200`) / others (`404`) |
| `tenant-b` | `tenant-b` | `user` | Denied (`403 Forbidden`) | Own jobs (`200`) / others (`404`) |

## Upload flow

```text
Client ─ multipart/form-data ─▶ API Gateway ─ stream (Busboy) ─▶ MinIO (S3)
                                    │
                                    ├─▶ PostgreSQL (IntegrationJob deduplication)
                                    ├─▶ SHA-256 integrity check
                                    │
                                    ▼
                       RabbitMQ: integration.events
                       routing key: transaction.file.uploaded
```

1. Validate JWT (`JwtAuthGuard`), role (`RolesGuard` requires `admin`), `Content-Type: multipart/form-data`, and `X-Expected-Hash` (64-char hex, optional `sha256:` prefix).
2. Extract `tenantId` strictly from the verified JWT payload (`req.user.tenantId`).
3. Check PostgreSQL for an existing `PENDING`, `PROCESSING`, or `COMPLETED` job with the same `(tenantId, expectedHash)`. If found, fail fast with `409 Conflict` and the existing `jobId`.
4. Accept one file up to 2 GB with MIME type `application/x-ndjson`, `application/json`, or `application/octet-stream`.
5. Generate UUID `jobId`, sanitize the filename, and stream to `tenants/<tenantId>/transactions/<jobId>/<safeName>` while computing SHA-256.
6. Verify the computed hash matches `X-Expected-Hash` (aborts and deletes the S3 object on mismatch).
7. Insert a `PENDING` row in `IntegrationJob` (handling concurrent `23505` unique violation with `409 Conflict` + S3 rollback).
8. Publish a persistent event to RabbitMQ (`confirmChannel` with 5s timeout). On failure, delete the S3 object and `PENDING` DB row and return `503`.
9. Return `202 Accepted`:

```json
{
  "status": "accepted",
  "jobId": "11111111-1111-4111-8111-111111111111",
  "correlationId": "123e4567-e89b-12d3-a456-426614174000"
}
```

The `X-Correlation-ID` request header is optional. When omitted or invalid, the gateway generates a UUID and returns it in both the response body and the `X-Correlation-ID` response header.

### Published event (`SyncJobPayload`)

| Field | Description |
| --- | --- |
| `messageId` | Generated event UUID. |
| `jobId` | Generated job UUID (also the `IntegrationJob.id` primary key). |
| `objectKey` | S3 object key: `tenants/<tenantId>/transactions/<jobId>/<safeName>`. |
| `bucket` | Bucket configured through `S3_BUCKET_NAME`. |
| `expectedHash` | Normalized SHA-256 computed during streaming. |
| `correlationId` | Correlation ID propagated to logs and the worker. |
| `tenantId` | Verified tenant identifier from the JWT payload. |
| `uploadedAt` | ISO 8601 publication timestamp. |

### Failure handling

| Situation | Response | Cleanup behavior |
| --- | --- | --- |
| Missing or invalid authentication | `401 Unauthorized` | No upload starts. |
| Authenticated user without `admin` role (`tenant-b`) | `403 Forbidden` | No upload starts. |
| Missing headers, file, or unsupported MIME type | `400 Bad Request` | No event is published. |
| Duplicate `(tenantId, expectedHash)` active/completed job | `409 Conflict` | Rejects before upload (or rolls back S3 on race). |
| Job missing or owned by another tenant (`GET`) | `404 Not Found` | Enforces BOLA isolation. |
| File larger than 2 GB | `413 Payload Too Large` | Multipart upload is aborted and partial S3 object removed. |
| SHA-256 mismatch | `400 Bad Request` | Uploaded S3 object is aborted/deleted. |
| RabbitMQ publication failure | `503 Service Unavailable` | S3 object and `PENDING` DB row are rolled back. |
| Rate limit exceeded | `429 Too Many Requests` | Rejected before processing (fails open if Redis is down). |

The global throttler (`ResilientThrottlerGuard`) allows 10 requests per 60 seconds and stores its state in Redis. Health probes are excluded from throttling.

## Configuration

Variables are loaded from `.env` in the service directory or the repository root and validated with Zod (`src/config/env.validation.ts`). See the [root configuration table](../../README.md#configuration) for the full shared list.

| Variable | Required | Default | Notes |
| --- | --- | --- | --- |
| `NODE_ENV` | no | `development` | `development`, `production`, or `test`. |
| `PORT` | no | `3000` | HTTP server port. |
| `DATABASE_URL` | **yes** | — | PostgreSQL connection string for `JobsRepository` and readiness checks. |
| `DEV_SECRET_TOKEN` | **yes** | — | Secret compared with `clientSecret` for `tenant-a` (`admin`) and `EXPECTED_CLIENT_ID`. |
| `DEV_USER_SECRET_TOKEN` | conditional | `dev-user-secret-token` | Secret compared with `clientSecret` for `tenant-b` (`user`); **required** in `production`. |
| `EXPECTED_CLIENT_ID` | no | `admin-client` | Optional admin client ID alias for `tenant-a`. |
| `JWT_SECRET` | **yes** | — | Min 16 chars (min 32 chars in `production`). |
| `CORS_ORIGINS` | no | empty | Comma-separated allowed CORS origins. |
| `RABBITMQ_HOST` / `RABBITMQ_PORT` | no | `localhost` / `5672` | RabbitMQ address. |
| `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` | **yes** | — | RabbitMQ credentials. |
| `RABBITMQ_VHOST` | no | `/` | RabbitMQ virtual host. |
| `REDIS_HOST` / `REDIS_PORT` | no | `localhost` / `6379` | Redis address for rate limiting and readiness checks. |
| `REDIS_PASSWORD` | no | empty | Optional Redis password. |
| `REDIS_DB` | no | `0` | Redis database index. |
| `S3_ENDPOINT_URL` | **yes** | — | MinIO or S3 endpoint. |
| `S3_REGION` | **yes** | — | S3 region identifier. |
| `S3_BUCKET_NAME` | **yes** | — | Existing destination bucket. |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | no | empty | Fall back to `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`. |
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | conditional | — | Required when AWS credentials are not set. |

## Running locally

Start the full stack with `bash start-dev.sh`, as described in the [root README](../../README.md#quick-start). To run only the gateway after Docker infrastructure and migrations are ready:

```bash
pnpm --filter "@enterprise-sync/shared" build
pnpm --filter api-gateway start:dev
```

PostgreSQL, RabbitMQ, Redis, and MinIO (with `S3_BUCKET_NAME` created by `minio-init`) must be reachable.

## Health probes

| Endpoint | Success response | Dependency checks |
| --- | --- | --- |
| `GET /health/liveness` | `200 OK` with `{ "status": "ok" }` | None. |
| `GET /health/readiness` | `200 OK` with dependency details | RabbitMQ connection state, PostgreSQL `SELECT 1` (`2 s` timeout), and Redis `PING` (`2 s` timeout); returns `503 Service Unavailable` when any check fails. |

## Tests

```bash
# Typecheck and lint
pnpm --filter api-gateway exec tsc --noEmit
pnpm --filter api-gateway lint

# Unit tests
pnpm --filter api-gateway test

# Coverage report
pnpm --filter api-gateway test:cov

# E2E tests (requires PostgreSQL, RabbitMQ, Redis, MinIO)
pnpm --filter api-gateway test:e2e
```

- Unit tests cover `AppController`, `AppService`, `AuthService`, `JobsRepository`, `FastStreamToS3Interceptor`, `ResilientThrottlerGuard`, `HttpExceptionFilter`, `HealthController`, and `validateEnv` in isolation.
- E2E tests cover health probes, JWT login, `401` unauthorized checks, `403` RBAC (`tenant-b` upload rejection), `POST -> GET` job status cycle, `404` cross-tenant BOLA isolation, and `409` duplicate file upload rejection.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Startup fails with validation error | Check the required variables in `.env`; see `.env.example`. |
| `401 Invalid client credentials` | Use `tenant-a` or `EXPECTED_CLIENT_ID` with `DEV_SECRET_TOKEN`, or `tenant-b` with `DEV_USER_SECRET_TOKEN`. |
| `403 Forbidden` on upload | Token belongs to `tenant-b` (`role: user`); use `tenant-a` (`role: admin`). |
| `409 Conflict` on upload | Same file hash already has an active or completed job for this tenant. |
| `400 Checksum mismatch` | Recalculate the SHA-256 hash of the exact uploaded bytes. |
| `NoSuchBucket` or an S3 upload error | Verify `minio-init` created `S3_BUCKET_NAME` and check S3 credentials. |
| Readiness returns `503` | Check RabbitMQ, PostgreSQL (`DATABASE_URL`), and Redis connectivity and credentials. |
| `503 System temporarily unavailable` | RabbitMQ publication failed; S3 object and `PENDING` DB row were rolled back. |
| `EADDRINUSE` | Port `3000` is already in use; stop the other process or change `PORT`. |
