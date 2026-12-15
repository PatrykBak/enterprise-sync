import { Readable } from 'node:stream';
import { Test, TestingModule } from '@nestjs/testing';
import {
  RawTransactionSchema,
  TransactionProcessorService,
} from './transaction-processor.service';
import { ConfigService } from '@nestjs/config';
import { DatabaseService } from '../database/database.service';
import { AppLogger } from '@enterprise-sync/shared';

describe('TransactionProcessorService', () => {
  let service: TransactionProcessorService;
  let databaseService: jest.Mocked<DatabaseService>;

  beforeEach(async () => {
    let persistedCount = 0;
    const mockDatabaseService = {
      saveTransactionsBatch: jest.fn((batch: unknown[]) => {
        persistedCount += batch.length;
        return Promise.resolve(batch.length);
      }),
      countTransactionsByJobId: jest.fn(() => Promise.resolve(persistedCount)),
    };

    const mockAppLogger = {
      warn: jest.fn(),
      log: jest.fn(),
    };

    const mockConfigService = {
      get: jest
        .fn()
        .mockImplementation((key: string, defaultValue?: unknown) => {
          if (key === 'BATCH_SIZE') return 2;
          return defaultValue;
        }),
    };

    const module: TestingModule = await Test.createTestingModule({
      providers: [
        TransactionProcessorService,
        { provide: ConfigService, useValue: mockConfigService },
        { provide: DatabaseService, useValue: mockDatabaseService },
        { provide: AppLogger, useValue: mockAppLogger },
      ],
    }).compile();

    service = module.get<TransactionProcessorService>(
      TransactionProcessorService,
    );
    databaseService = module.get(DatabaseService);
  });

  it('should correctly mask PII in bank account numbers', async () => {
    const validLines = [
      JSON.stringify({
        transactionId: 'tx-1',
        amount: '100.50',
        currency: 'USD',
        senderAccount: 'PL1234567890123456',
        receiverAccount: 'PL9876543210987654',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
    ];

    await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from(validLines),
    );

    expect(databaseService.saveTransactionsBatch.mock.calls).toHaveLength(1);
    const savedBatch = databaseService.saveTransactionsBatch.mock.calls[0][0];
    expect(savedBatch[0].senderAccount).toBe('PL******3456');
    expect(savedBatch[0].receiverAccount).toBe('PL******7654');
  });

  it('should skip corrupted json lines (poison pills) without crashing', async () => {
    const mixedLines = [
      '{ invalid-json }',
      JSON.stringify({
        transactionId: 'tx-valid',
        amount: '50.00',
        currency: 'USD',
        senderAccount: 'PL1111222233334444',
        receiverAccount: 'PL5555666677778888',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
      JSON.stringify({
        transactionId: 'tx-bad-amount',
        amount: '-10.00',
        currency: 'USD',
        senderAccount: 'PL1111222233334444',
        receiverAccount: 'PL5555666677778888',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
    ];

    const result = await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from(mixedLines),
    );

    expect(result).toEqual({ processedCount: 1, skippedCount: 2 });
    expect(databaseService.saveTransactionsBatch.mock.calls).toHaveLength(1);
    const savedBatch = databaseService.saveTransactionsBatch.mock.calls[0][0];
    expect(savedBatch).toHaveLength(1);
    expect(savedBatch[0].transactionId).toBe('tx-valid');
  });

  it('should mask accounts strictly by trimmed length (<=8, 9-11, >=12)', async () => {
    const lines = [
      JSON.stringify({
        transactionId: 'tx-short',
        amount: '10.00',
        currency: 'USD',
        senderAccount: '  12345678  ',
        receiverAccount: '123456789',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
      JSON.stringify({
        transactionId: 'tx-medium-long',
        amount: '20.00',
        currency: 'USD',
        senderAccount: '12345678901',
        receiverAccount: '123456789012',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
    ];

    const result = await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from(lines),
    );

    expect(result).toEqual({ processedCount: 2, skippedCount: 0 });
    const savedBatch = databaseService.saveTransactionsBatch.mock.calls[0][0];
    expect(savedBatch[0].senderAccount).toBe('******');
    expect(savedBatch[0].receiverAccount).toBe('******6789');
    expect(savedBatch[1].senderAccount).toBe('******8901');
    expect(savedBatch[1].receiverAccount).toBe('12******9012');
  });

  it('should flush batches in chunks matching configured BATCH_SIZE', async () => {
    const lines = [
      JSON.stringify({
        transactionId: 'tx-1',
        amount: '10.00',
        currency: 'USD',
        senderAccount: 'PL1111111111',
        receiverAccount: 'PL2222222222',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
      JSON.stringify({
        transactionId: 'tx-2',
        amount: '20.00',
        currency: 'USD',
        senderAccount: 'PL3333333333',
        receiverAccount: 'PL4444444444',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
      JSON.stringify({
        transactionId: 'tx-3',
        amount: '30.00',
        currency: 'USD',
        senderAccount: 'PL5555555555',
        receiverAccount: 'PL6666666666',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
    ];

    await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from(lines),
    );

    expect(databaseService.saveTransactionsBatch.mock.calls).toHaveLength(2);
    expect(databaseService.saveTransactionsBatch.mock.calls[0][0]).toHaveLength(
      2,
    );
    expect(databaseService.saveTransactionsBatch.mock.calls[1][0]).toHaveLength(
      1,
    );
  });

  it('should return zero counts and skip DB calls for an empty NDJSON stream', async () => {
    const result = await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from([]),
    );

    expect(result).toEqual({ processedCount: 0, skippedCount: 0 });
    expect(databaseService.saveTransactionsBatch.mock.calls).toHaveLength(0);
  });

  it('should count duplicate rows skipped by saveTransactionsBatch in skippedCount', async () => {
    databaseService.saveTransactionsBatch.mockResolvedValueOnce(1);
    databaseService.countTransactionsByJobId.mockResolvedValueOnce(1);

    const lines = [
      JSON.stringify({
        transactionId: 'tx-dup',
        amount: '10.00',
        currency: 'USD',
        senderAccount: 'PL1111111111',
        receiverAccount: 'PL2222222222',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
      JSON.stringify({
        transactionId: 'tx-dup',
        amount: '10.00',
        currency: 'USD',
        senderAccount: 'PL1111111111',
        receiverAccount: 'PL2222222222',
        timestamp: '2026-06-26T10:00:00.000Z',
      }),
    ];

    const result = await service.processFileWithStream(
      '00000000-0000-0000-0000-000000000001',
      Readable.from(lines),
    );

    expect(result).toEqual({ processedCount: 1, skippedCount: 1 });
  });

  describe('maskAccount edge cases', () => {
    const mask = (account: string): string =>
      (
        service as unknown as {
          maskAccount: (value: string) => string;
        }
      ).maskAccount(account);

    it('should mask accounts of length 1..8 as ******', () => {
      expect(mask('1')).toBe('******');
      expect(mask('12345678')).toBe('******');
      expect(mask('  12345678  ')).toBe('******');
    });

    it('should mask accounts of length 9..11 preserving only last 4 chars', () => {
      expect(mask('123456789')).toBe('******6789');
      expect(mask('12345678901')).toBe('******8901');
    });

    it('should normalize internal whitespace before evaluating length and masking', () => {
      expect(mask('1234 5678')).toBe('******');
      expect(mask('PL 1234 5678 9012 3456')).toBe('PL******3456');
    });
  });

  describe('RawTransactionSchema edge cases', () => {
    const baseTx = {
      transactionId: 'tx-edge-1',
      amount: '0.01',
      currency: 'PLN',
      senderAccount: 'PL123456789012',
      receiverAccount: 'PL987654321098',
      timestamp: '2026-12-14T20:00:00.000Z',
    };

    it('should accept boundary valid decimals (0.01 and 16 integer digits + 2 decimals)', () => {
      expect(RawTransactionSchema.safeParse(baseTx).success).toBe(true);
      expect(
        RawTransactionSchema.safeParse({
          ...baseTx,
          amount: '9999999999999999.99',
        }).success,
      ).toBe(true);
    });

    it('should reject zero, negative, >2 decimal places, and >16 integer digits', () => {
      for (const badAmount of [
        '0',
        '0.00',
        '-5.00',
        '10.123',
        '12345678901234567.00',
        'abc',
      ]) {
        expect(
          RawTransactionSchema.safeParse({ ...baseTx, amount: badAmount })
            .success,
        ).toBe(false);
      }
    });

    it('should reject invalid currency, empty accounts, empty transactionId, and timestamp without offset', () => {
      expect(
        RawTransactionSchema.safeParse({ ...baseTx, currency: 'pln' }).success,
      ).toBe(false);
      expect(
        RawTransactionSchema.safeParse({ ...baseTx, currency: 'PL' }).success,
      ).toBe(false);
      expect(
        RawTransactionSchema.safeParse({ ...baseTx, senderAccount: '   ' })
          .success,
      ).toBe(false);
      expect(
        RawTransactionSchema.safeParse({ ...baseTx, receiverAccount: '' })
          .success,
      ).toBe(false);
      expect(
        RawTransactionSchema.safeParse({ ...baseTx, transactionId: '' })
          .success,
      ).toBe(false);
      expect(
        RawTransactionSchema.safeParse({
          ...baseTx,
          timestamp: '2026-12-14T20:00:00',
        }).success,
      ).toBe(false);
    });
  });
});
