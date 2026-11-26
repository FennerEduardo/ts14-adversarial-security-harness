import { CanActivate, ExecutionContext, Injectable, UnauthorizedException } from '@nestjs/common';
import { claimsFromAuthorization } from './jwt';
import { tenantLocalStorage } from '../infrastructure/multitenancy/tenant.storage';

/** Rejects requests without a valid token carrying a tenant; exposes the tenant as request.tenantId and the roles as request.caller. */
@Injectable()
export class JwtTenantGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const request = context.switchToHttp().getRequest<{ headers: Record<string, string | undefined>; tenantId?: string; caller?: { subject?: string; roles: string[]; permissions: string[] } }>();
    const claims = claimsFromAuthorization(request.headers.authorization);
    if (!claims) throw new UnauthorizedException('A valid bearer token with a tenant is required');
    const tenantId = claims.tenantId;
    request.tenantId = tenantId;
    request.caller = { subject: claims.subject, roles: claims.roles, permissions: claims.permissions };
    // Tenant-scoped Prisma queries (PrismaService.tenant) read it from here.
    tenantLocalStorage.enterWith({ tenantId });
    return true;
  }
}

/**
 * The reads a feature allows without a signed-in user: a valid token still names the tenant and the roles; without
 * one the request reads the default tenant (GHK_DEFAULT_TENANT) as nobody.
 */
@Injectable()
export class OptionalJwtTenantGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const request = context.switchToHttp().getRequest<{ headers: Record<string, string | undefined>; tenantId?: string; caller?: { subject?: string; roles: string[]; permissions: string[] } }>();
    const claims = claimsFromAuthorization(request.headers.authorization);
    const tenantId = claims?.tenantId ?? process.env.GHK_DEFAULT_TENANT ?? 'default';
    request.tenantId = tenantId;
    request.caller = claims ? { subject: claims.subject, roles: claims.roles, permissions: claims.permissions } : { roles: [], permissions: [] };
    // Tenant-scoped Prisma queries (PrismaService.tenant) read it from here.
    tenantLocalStorage.enterWith({ tenantId });
    return true;
  }
}
