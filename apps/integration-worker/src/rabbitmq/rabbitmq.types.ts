export type { SyncJobPayload } from '@enterprise-sync/shared';

export interface RabbitMQStatus {
  isConnected: boolean;
  isChannelOpen: boolean;
  consumerTag: string | null;
  isProcessing: boolean;
  isShuttingDown: boolean;
}
