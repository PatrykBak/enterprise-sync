export const INTEGRATION_EVENTS_EXCHANGE = 'integration.events';
export const INTEGRATION_EVENTS_DLX = 'integration.events.dlx';
export const TX_SYNC_QUEUE = 'tx-sync-jobs-v2';
export const TX_SYNC_DLQ = 'tx-sync-jobs-dlq';
export const TX_SYNC_ROUTING_KEY = 'transaction.file.uploaded';

export interface AmqpTopologyChannel {
  assertExchange(
    exchange: string,
    type: string,
    options?: { durable?: boolean },
  ): Promise<unknown>;
  assertQueue(
    queue: string,
    options?: {
      durable?: boolean;
      arguments?: Record<string, unknown>;
    },
  ): Promise<unknown>;
  bindQueue(
    queue: string,
    source: string,
    pattern: string,
  ): Promise<unknown>;
}

/**
 * Declares the shared exchanges, DLX/DLQ, main queue, and bindings idempotently
 * so both gateway and worker can safely bootstrap in any order.
 */
export async function assertTransactionSyncTopology(
  channel: AmqpTopologyChannel,
): Promise<void> {
  await channel.assertExchange(INTEGRATION_EVENTS_EXCHANGE, 'topic', {
    durable: true,
  });

  await channel.assertExchange(INTEGRATION_EVENTS_DLX, 'topic', {
    durable: true,
  });

  await channel.assertQueue(TX_SYNC_DLQ, {
    durable: true,
  });

  await channel.bindQueue(
    TX_SYNC_DLQ,
    INTEGRATION_EVENTS_DLX,
    TX_SYNC_ROUTING_KEY,
  );

  await channel.assertQueue(TX_SYNC_QUEUE, {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': INTEGRATION_EVENTS_DLX,
      'x-dead-letter-routing-key': TX_SYNC_ROUTING_KEY,
    },
  });

  await channel.bindQueue(
    TX_SYNC_QUEUE,
    INTEGRATION_EVENTS_EXCHANGE,
    TX_SYNC_ROUTING_KEY,
  );
}
