import { ConsoleLogger } from '@nestjs/common';
import type { ClsService } from 'nestjs-cls';
import { AppLogger } from '@enterprise-sync/shared';

describe('AppLogger', () => {
  afterEach(() => {
    jest.restoreAllMocks();
  });

  it('should not pass undefined to ConsoleLogger methods when optional params are omitted', () => {
    const superLogSpy = jest
      .spyOn(ConsoleLogger.prototype, 'log')
      .mockImplementation(() => undefined);
    const superWarnSpy = jest
      .spyOn(ConsoleLogger.prototype, 'warn')
      .mockImplementation(() => undefined);
    const superErrorSpy = jest
      .spyOn(ConsoleLogger.prototype, 'error')
      .mockImplementation(() => undefined);
    const superDebugSpy = jest
      .spyOn(ConsoleLogger.prototype, 'debug')
      .mockImplementation(() => undefined);
    const superVerboseSpy = jest
      .spyOn(ConsoleLogger.prototype, 'verbose')
      .mockImplementation(() => undefined);
    const superFatalSpy = jest
      .spyOn(ConsoleLogger.prototype, 'fatal')
      .mockImplementation(() => undefined);

    const logger = new AppLogger(undefined, 'TestContext');

    logger.log('plain message');
    logger.warn('warn message');
    logger.error('error message');
    logger.debug('debug message');
    logger.verbose('verbose message');
    logger.fatal('fatal message');

    expect(superLogSpy).toHaveBeenCalledWith('plain message');
    expect(superLogSpy.mock.calls[0]).toHaveLength(1);
    expect(superWarnSpy).toHaveBeenCalledWith('warn message');
    expect(superWarnSpy.mock.calls[0]).toHaveLength(1);
    expect(superErrorSpy).toHaveBeenCalledWith('error message');
    expect(superErrorSpy.mock.calls[0]).toHaveLength(1);
    expect(superDebugSpy).toHaveBeenCalledWith('debug message');
    expect(superDebugSpy.mock.calls[0]).toHaveLength(1);
    expect(superVerboseSpy).toHaveBeenCalledWith('verbose message');
    expect(superVerboseSpy.mock.calls[0]).toHaveLength(1);
    expect(superFatalSpy).toHaveBeenCalledWith('fatal message');
    expect(superFatalSpy.mock.calls[0]).toHaveLength(1);
  });

  it('should never print "undefined" to stdout when formatting logs without context params', () => {
    const stdoutSpy = jest
      .spyOn(process.stdout, 'write')
      .mockImplementation(() => true);

    const logger = new AppLogger(undefined, 'WorkerBoot');
    logger.log('Started cleanly');

    const output = stdoutSpy.mock.calls.map((c) => String(c[0])).join('');
    expect(output).toContain('Started cleanly');
    expect(output).not.toContain('undefined');
  });

  it('should prefix Correlation-ID from CLS for strings, Errors, and objects', () => {
    const superLogSpy = jest
      .spyOn(ConsoleLogger.prototype, 'log')
      .mockImplementation(() => undefined);
    const clsService = {
      get: jest.fn().mockReturnValue('corr-xyz-999'),
    } as unknown as ClsService;

    const logger = new AppLogger(clsService, 'CorrelationTest');

    logger.log('hello');
    expect(superLogSpy).toHaveBeenLastCalledWith(
      '[Correlation-ID: corr-xyz-999] hello',
    );

    const err = new Error('boom');
    logger.log(err);
    expect(superLogSpy.mock.calls[1][0]).toContain(
      '[Correlation-ID: corr-xyz-999]',
    );
    expect(superLogSpy.mock.calls[1][0]).toContain('boom');

    logger.log({ event: 'synced', count: 3 });
    expect(superLogSpy).toHaveBeenLastCalledWith(
      '[Correlation-ID: corr-xyz-999] {"event":"synced","count":3}',
    );
  });

  it('should handle CLS lookup errors outside request scope gracefully', () => {
    const superWarnSpy = jest
      .spyOn(ConsoleLogger.prototype, 'warn')
      .mockImplementation(() => undefined);
    const clsService = {
      get: jest.fn(() => {
        throw new Error('CLS outside scope');
      }),
    } as unknown as ClsService;

    const logger = new AppLogger(clsService, 'OutOfScopeTest');
    logger.warn('shutdown warning');

    expect(superWarnSpy).toHaveBeenCalledWith('shutdown warning');
  });
});
