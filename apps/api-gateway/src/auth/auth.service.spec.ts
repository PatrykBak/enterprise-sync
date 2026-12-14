import { UnauthorizedException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { JwtService } from '@nestjs/jwt';
import { AuthService } from './auth.service';

describe('AuthService', () => {
  let authService: AuthService;
  let jwtService: jest.Mocked<JwtService>;

  beforeEach(() => {
    jwtService = {
      sign: jest.fn().mockReturnValue('signed-jwt-token'),
    } as unknown as jest.Mocked<JwtService>;

    const configService = {
      get: jest.fn().mockReturnValue('admin-client'),
      getOrThrow: jest.fn().mockReturnValue('dev-secret-token'),
    } as unknown as ConfigService;

    authService = new AuthService(jwtService, configService);
  });

  it('should issue a signed JWT token for valid client credentials', () => {
    const result = authService.login({
      clientId: 'admin-client',
      clientSecret: 'dev-secret-token',
    });

    expect(result).toEqual({ accessToken: 'signed-jwt-token' });
    expect(jwtService.sign).toHaveBeenCalledWith({
      sub: 'admin-client',
      tenantId: 'tenant-a',
      role: 'admin',
    });
  });

  it('should throw UnauthorizedException for unknown clientId', () => {
    expect(() =>
      authService.login({
        clientId: 'unknown-client',
        clientSecret: 'dev-secret-token',
      }),
    ).toThrow(UnauthorizedException);
  });

  it('should throw UnauthorizedException for invalid clientSecret', () => {
    expect(() =>
      authService.login({
        clientId: 'tenant-a',
        clientSecret: 'wrong-secret',
      }),
    ).toThrow(UnauthorizedException);
  });
});
