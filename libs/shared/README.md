# @enterprise-sync/shared

Shared TypeScript library used by `api-gateway` and `integration-worker`.

## Exports

| Export | Description |
| --- | --- |
| `AppLogger` | NestJS `ConsoleLogger` subclass that prefixes every message with the current correlation ID from `nestjs-cls`. |
| `AppLoggerModule` | `@Global()` NestJS module providing and exporting `AppLogger`. |
| `SyncJobPayload` | Shared event contract published by `api-gateway` and consumed by `integration-worker`. |
| `CORRELATION_ID_REGEX` / `TENANT_ID_REGEX` / `isValidCorrelationId` | Validation regexes (`^[a-zA-Z0-9._-]{1,128}$`) and guard for `x-correlation-id` and `tenantId` values. |
| `assertTransactionSyncTopology` | Shared amqplib helper asserting `integration.events`, `integration.events.dlx`, `tx-sync-jobs-v2`, `tx-sync-jobs-dlq`, and bindings. |
| `INTEGRATION_EVENTS_EXCHANGE`, `INTEGRATION_EVENTS_DLX`, `TX_SYNC_QUEUE`, `TX_SYNC_DLQ`, `TX_SYNC_ROUTING_KEY` | RabbitMQ topology constants shared by publisher and consumer. |

## AppLogger & AppLoggerModule

`AppLogger` reads `correlationId` from the injected `ClsService` and prefixes string, `Error`, and object messages:

```text
[Correlation-ID: 123e4567-e89b-12d3-a456-426614174000] Job completed successfully
```

Both `api-gateway` and `integration-worker` import `AppLoggerModule` in their root `AppModule` so injection picks up the global `ClsService` automatically without needing local wrapper modules. When no correlation ID is present in the CLS context, messages are logged unchanged.

## Build

```bash
pnpm --filter "@enterprise-sync/shared" build
```

Watch mode:

```bash
pnpm --filter "@enterprise-sync/shared" start:dev
```

The package compiles to `dist/` (`main` = `dist/index.js`, `types` = `dist/index.d.ts`). Both services import it as the workspace dependency `@enterprise-sync/shared`, so run the build (or the watcher) before starting them from a clean checkout. `start-dev.sh` does this automatically.

## Notes

- The package is `private` and is not published to a registry.
- It uses the same Node.js/TypeScript versions as the rest of the workspace.
