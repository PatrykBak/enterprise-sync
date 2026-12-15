import { Injectable, UnauthorizedException } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { JwtService } from '@nestjs/jwt';
import { createHash, timingSafeEqual } from 'crypto';
import type { JwtPayload } from './jwt.strategy';
import type { LoginDto } from './dto/login.dto';

interface ClientRecord {
  clientId: string;
  clientSecret: string;
  tenantId: string;
  role: 'admin' | 'user';
}

@Injectable()
export class AuthService {
  constructor(
    private readonly jwtService: JwtService,
    private readonly configService: ConfigService,
  ) {}

  login(loginDto: LoginDto): { accessToken: string } {
    const { clientId, clientSecret } = loginDto;
    const expectedClientId =
      this.configService.get<string>('EXPECTED_CLIENT_ID') ?? 'admin-client';
    const expectedSecret =
      this.configService.getOrThrow<string>('DEV_SECRET_TOKEN');
    const expectedUserSecret =
      this.configService.get<string>('DEV_USER_SECRET_TOKEN') ??
      'dev-user-secret-token';

    const clients: ClientRecord[] = [
      {
        clientId: expectedClientId,
        clientSecret: expectedSecret,
        tenantId: 'tenant-a',
        role: 'admin',
      },
      {
        clientId: 'tenant-a',
        clientSecret: expectedSecret,
        tenantId: 'tenant-a',
        role: 'admin',
      },
      {
        clientId: 'tenant-b',
        clientSecret: expectedUserSecret,
        tenantId: 'tenant-b',
        role: 'user',
      },
    ];

    const matchedClient = clients.find((c) => c.clientId === clientId);
    if (!matchedClient) {
      throw new UnauthorizedException('Invalid client credentials');
    }

    const secretHash = createHash('sha256').update(clientSecret).digest();
    const expectedHash = createHash('sha256')
      .update(matchedClient.clientSecret)
      .digest();

    if (!timingSafeEqual(secretHash, expectedHash)) {
      throw new UnauthorizedException('Invalid client credentials');
    }

    const payload: JwtPayload = {
      sub: matchedClient.clientId,
      tenantId: matchedClient.tenantId,
      role: matchedClient.role,
    };

    const accessToken = this.jwtService.sign(payload);

    return { accessToken };
  }
}
