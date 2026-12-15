import { ConfigService } from '@nestjs/config';
import type { AppLogger } from '@enterprise-sync/shared';
import { JobsRepository } from './jobs.repository';

const mockQuery = jest.fn();
const mockEnd = jest.fn().mockResolvedValue(undefined);
const mockOn = jest.fn();

jest.mock('pg', () => ({
  __esModule: true,
  default: {
    Pool: jest.fn().mockImplementation(() => ({
      query: mockQuery,
      end: mockEnd,
      on: mockOn,
    })),
  },
}));

describe('JobsRepository', () => {
  let repository: JobsRepository;

  beforeEach(() => {
    jest.clearAllMocks();
    const configService = {
      getOrThrow: jest
        .fn()
        .mockReturnValue('postgresql://admin:password@localhost:5432/db'),
    } as unknown as ConfigService;
    const logger = {
      error: jest.fn(),
    } as unknown as AppLogger;

    repository = new JobsRepository(configService, logger);
  });

  it('should return active job record when matching tenantId and expectedHash exists', async () => {
    mockQuery.mockResolvedValueOnce({
      rows: [{ id: 'job-123', status: 'PROCESSING' }],
    });

    const result = await repository.findActiveJobByHash(
      'tenant-a',
      'a'.repeat(64),
    );

    expect(result).toEqual({
      id: 'job-123',
      status: 'PROCESSING',
    });
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('FROM "IntegrationJob"'),
      ['tenant-a', 'a'.repeat(64)],
    );
  });

  it('should return existingJobId on PostgreSQL 23505 unique_violation', async () => {
    mockQuery
      .mockRejectedValueOnce(
        Object.assign(new Error('duplicate'), { code: '23505' }),
      )
      .mockResolvedValueOnce({
        rows: [{ id: 'existing-job-1', status: 'PENDING' }],
      });

    const result = await repository.createPendingJob(
      'new-job-2',
      'tenant-a',
      'b'.repeat(64),
    );

    expect(result).toEqual({
      created: false,
      existingJobId: 'existing-job-1',
    });
  });

  it('should find job by id scoped to tenantId', async () => {
    const row = {
      id: 'job-123',
      status: 'COMPLETED',
      processedCount: 5,
      skippedCount: 1,
      createdAt: new Date('2026-12-14T20:00:00.000Z'),
      updatedAt: new Date('2026-12-14T20:01:00.000Z'),
    };
    mockQuery.mockResolvedValueOnce({ rows: [row] });

    const result = await repository.findJobByIdForTenant('job-123', 'tenant-a');

    expect(result).toEqual(row);
    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('WHERE id = $1 AND "tenantId" = $2'),
      ['job-123', 'tenant-a'],
    );
  });

  it('should return null when job does not exist for tenant', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [] });

    const result = await repository.findJobByIdForTenant('job-123', 'tenant-b');

    expect(result).toBeNull();
  });

  it('should delete only PENDING job scoped to tenantId during rollback', async () => {
    mockQuery.mockResolvedValueOnce({ rowCount: 1 });

    await repository.deletePendingJob('job-123', 'tenant-a');

    expect(mockQuery).toHaveBeenCalledWith(
      expect.stringContaining('AND "tenantId" = $2'),
      ['job-123', 'tenant-a'],
    );
  });

  it('should execute SELECT 1 on ping', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ '?column?': 1 }] });

    await repository.ping();

    expect(mockQuery).toHaveBeenCalledWith('SELECT 1');
  });

  it('should close pg.Pool on module destroy', async () => {
    await repository.onModuleDestroy();
    expect(mockEnd).toHaveBeenCalledTimes(1);
  });
});
