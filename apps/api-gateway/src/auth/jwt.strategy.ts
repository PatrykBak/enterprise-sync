import { Injectable, UnauthorizedException } from '@nestjs/common';
import { PassportStrategy } from '@nestjs/passport';
import { ExtractJwt, Strategy } from 'passport-jwt';
import { ConfigService } from '@nestjs/config';
import { TENANT_ID_REGEX } from '@enterprise-sync/shared';

export interface JwtPayload {
  sub: string;
  tenantId: string;
  role: 'admin' | 'user';
}

@Injectable()
export class JwtStrategy extends PassportStrategy(Strategy, 'jwt') {
  constructor(configService: ConfigService) {
    super({
      jwtFromRequest: ExtractJwt.fromAuthHeaderAsBearerToken(),
      ignoreExpiration: false,
      secretOrKey: configService.getOrThrow<string>('JWT_SECRET'),
      algorithms: ['HS256'],
    });
  }

  validate(payload: JwtPayload): JwtPayload {
    if (
      typeof payload?.sub !== 'string' ||
      payload.sub.trim().length === 0 ||
      typeof payload?.tenantId !== 'string' ||
      !TENANT_ID_REGEX.test(payload.tenantId) ||
      (payload.role !== 'admin' && payload.role !== 'user')
    ) {
      throw new UnauthorizedException('Invalid token payload');
    }
    return payload;
  }
}
