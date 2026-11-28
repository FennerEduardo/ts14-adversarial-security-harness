import { pbkdf2Sync, randomBytes, randomUUID, timingSafeEqual } from 'crypto';
import bcrypt from 'bcryptjs';
import { SpanKind, SpanStatusCode, metrics, trace, type Counter, type Histogram } from '@opentelemetry/api';
import type { Pool } from 'pg';
import { DomainValidationError } from '../creacion-de-pedido-con-token-de-autenticacion/domain/creacion-de-pedido-con-token-de-autenticacion.aggregate';
import { CreacionDePedidoConTokenDeAutenticacionAggregate, type CreacionDePedidoConTokenDeAutenticacionCommand, type CreacionDePedidoConTokenDeAutenticacionState } from '../creacion-de-pedido-con-token-de-autenticacion/domain/creacion-de-pedido-con-token-de-autenticacion.aggregate';
import { CONTRACTS, authorize, isSensitive, normalizeMoney, validate, type Caller } from './contract';
import { ForbiddenError, NotFoundError, masked, ownerScope } from './contract';
import { schemaName } from './schema';
import { contextFrom, traceparentOf, tracer } from './telemetry';

interface LoadedAggregate {
  readonly state: string;
  readonly version: number;
}

type DomainCommand = { id: string; payload: Record<string, unknown> };

/** How the command service creates, restores and runs commands on one aggregate type. */
interface AggregateRuntime {
  create(id: string): LoadedAggregate;
  restore(id: string, state: string, version: number): LoadedAggregate;
  commands: Record<string, (aggregate: LoadedAggregate, command: DomainCommand) => { type: string; version: number }>;
}

/** Every aggregate of this service, by aggregate type (one per feature). */
const AGGREGATES: Record<string, AggregateRuntime> = {
  CreacionDePedidoConTokenDeAutenticacion: {
    create: id => new CreacionDePedidoConTokenDeAutenticacionAggregate(id),
    restore: (id, state, version) => CreacionDePedidoConTokenDeAutenticacionAggregate.restore(id, state as CreacionDePedidoConTokenDeAutenticacionState, version),
    commands: {
      process_creacion_de_pedido_con_token_de_autenticacion: (a, c) => (a as CreacionDePedidoConTokenDeAutenticacionAggregate).processCreacionDePedidoConTokenDeAutenticacion(c as CreacionDePedidoConTokenDeAutenticacionCommand)
    }
  }
};

/** Aggregate type used when a request does not name one. */
export const DEFAULT_AGGREGATE = 'CreacionDePedidoConTokenDeAutenticacion';

type CommandMetrics = { commands: Counter; duration: Histogram };
let metricsOf: { provider: unknown; instruments: CommandMetrics } | undefined;

/** The RED instruments of the commands, from the global meter provider (the SDK one once runtime/otel.ts starts). */
export function commandMetrics(): CommandMetrics {
  const provider = metrics.getMeterProvider();
  if (metricsOf?.provider !== provider) {
    const meter = metrics.getMeter('ghk.runtime');
    metricsOf = {
      provider,
      instruments: {
        commands: meter.createCounter('ghk.commands', { unit: '{command}', description: 'Commands handled, by aggregate type, command and outcome' }),
        duration: meter.createHistogram('ghk.command.duration', { unit: 's', description: 'Time to handle a command', advice: { explicitBucketBoundaries: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10] } })
      }
    };
  }
  return metricsOf.instruments;
}

export interface CommandRequest {
  tenantId: string;
  /** Aggregate type (feature), e.g. 'CreacionDePedidoConTokenDeAutenticacion'; defaults to DEFAULT_AGGREGATE. */
  aggregateType?: string;
  aggregateId: string;
  command: string;
  payload?: Record<string, unknown>;
  idempotencyKey?: string;
  /** Incoming W3C traceparent (e.g. from the HTTP request). */
  traceparent?: string;
  /** Roles and permissions of the token: checked against the command's contract when given. */
  caller?: Caller;
}

/** An aggregate as the reads return it: its id, state, version and the fields its commands wrote. */
export type ReadItem = Record<string, unknown> & { id: string; state: string; version: number };

export interface ListResult {
  items: ReadItem[];
  page: number;
  size: number;
  total: number;
}

const FIELD = /^[A-Za-z_][A-Za-z0-9_]*$/;
/** Fields that are secrets: never stored in the read model. */
const SECRET = /^(password|password_confirmation|current_password|new_password|passwd|secret|token|api_key|apikey)$/i;
/** Fields whose name starts with _ are the service's own (a password hash): never written by a command, never read. */
const visible = (data: Record<string, unknown>) => Object.fromEntries(Object.entries(data).filter(([k]) => !k.startsWith('_')));
const parseData = (text: unknown): Record<string, unknown> => {
  try {
    const value = JSON.parse(String(text ?? '{}'));
    return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
  } catch {
    return {};
  }
};

export interface CommandResult {
  status: 'created' | 'replayed' | 'in-progress';
  aggregateId: string;
  eventType?: string;
  version?: number;
}

/**
 * Executes a command in one transaction: idempotency claim, aggregate load (FOR UPDATE),
 * domain logic, aggregate save and outbox insert. A domain error rolls everything back.
 */
export class CommandService {
  private readonly s: string;

  constructor(private readonly pool: Pool, schema = 'public') {
    this.s = schemaName(schema);
  }

  /**
   * Runs a command and records its RED metrics (K-11): ghk.commands (count, by aggregate.type, command and outcome:
   * created, replayed, in_progress, rejected, forbidden, not_found, error) and ghk.command.duration (seconds).
   */
  async handle(req: CommandRequest): Promise<CommandResult> {
    const started = performance.now();
    let outcome = 'error';
    try {
      const result = await this.run(req);
      outcome = result.status.replace('-', '_');
      return result;
    } catch (err) {
      const name = (err as Error)?.name;
      outcome = name === 'ForbiddenError' ? 'forbidden' : name === 'NotFoundError' ? 'not_found' : name === 'DomainValidationError' ? 'rejected' : 'error';
      throw err;
    } finally {
      const attributes = { 'aggregate.type': req.aggregateType ?? DEFAULT_AGGREGATE, command: req.command, outcome };
      const { commands, duration } = commandMetrics();
      commands.add(1, attributes);
      duration.record((performance.now() - started) / 1000, attributes);
    }
  }

  private async run(req: CommandRequest): Promise<CommandResult> {
    if (!req.tenantId) throw new DomainValidationError('tenantId is required');
    const aggregateType = req.aggregateType ?? DEFAULT_AGGREGATE;
    const kind = AGGREGATES[aggregateType];
    if (!kind) throw new DomainValidationError(`Unknown aggregate type ${aggregateType}`);
    const op = CONTRACTS[aggregateType]?.commands[req.command];
    if (req.caller) authorize(op, req.caller, `${aggregateType}.${req.command}`);
    // Fields starting with _ belong to the service (the identity's password hash): a command never writes them.
    const payload = Object.fromEntries(Object.entries(req.payload ?? {}).filter(([k]) => !k.startsWith('_')));
    validate(op, payload);
    normalizeMoney(op, payload);
    const parent = contextFrom(req.traceparent);
    const span = tracer().startSpan(`${aggregateType}.${req.command}`, {
      kind: SpanKind.INTERNAL,
      attributes: { 'tenant.id': req.tenantId, 'aggregate.id': req.aggregateId }
    }, parent);
    const ctx = trace.setSpan(parent, span);
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      if (req.idempotencyKey) {
        const claim = await client.query(`INSERT INTO ${this.s}.ghk_idempotency (tenant_id, key, status) VALUES ($1, $2, 'PROCESSING') ON CONFLICT DO NOTHING`, [req.tenantId, req.idempotencyKey]);
        if (claim.rowCount === 0) {
          const { rows } = await client.query(`SELECT status, response FROM ${this.s}.ghk_idempotency WHERE tenant_id = $1 AND key = $2`, [req.tenantId, req.idempotencyKey]);
          await client.query('COMMIT');
          if (rows[0]?.status === 'COMPLETED') return { ...(JSON.parse(rows[0].response) as CommandResult), status: 'replayed' };
          return { status: 'in-progress', aggregateId: req.aggregateId };
        }
      }
      const { rows } = await client.query(`SELECT state, version, data, owner_id FROM ${this.s}.ghk_aggregates WHERE tenant_id = $1 AND aggregate_type = $2 AND id = $3 FOR UPDATE`, [req.tenantId, aggregateType, req.aggregateId]);
      // BOLA: another owner's aggregate does not exist for this caller (404, not 403: its existence is not revealed).
      const scope = ownerScope(aggregateType, req.caller);
      if (rows[0] && scope !== undefined && (scope === null || rows[0].owner_id !== scope)) throw new NotFoundError(`${aggregateType} ${req.aggregateId} was not found`);
      if (!rows[0] && scope === null) throw new ForbiddenError(`${aggregateType} needs a token with a subject (sub) to own what it creates`);
      const aggregate = rows[0]
        ? kind.restore(req.aggregateId, String(rows[0].state), Number(rows[0].version))
        : kind.create(req.aggregateId);
      const handler = kind.commands[req.command];
      if (!handler) throw new DomainValidationError(`Unknown command ${req.command}`);
      // Secrets (a password, a reset token) are validated, never stored: not in the read model, not in the event.
      const stored = Object.fromEntries(Object.entries(payload).filter(([k]) => !SECRET.test(k) && !isSensitive(aggregateType, k)));
      const event = handler(aggregate, { id: req.aggregateId, payload: stored });
      // The read model: the fields the commands wrote, the last value of each.
      const data: Record<string, unknown> = { ...parseData(rows[0]?.data), ...stored };
      // The owner is set once, when the aggregate is created: the caller, or the payload's owner field when a bypass
      // role (a teller) creates it for a customer. Its field in the read model always names it.
      const ownerField = CONTRACTS[aggregateType]?.owner;
      const owner: string | null = rows[0]
        ? (rows[0].owner_id ?? null)
        : !ownerField ? null : scope !== undefined ? scope : (payload[ownerField] != null && payload[ownerField] !== '' ? String(payload[ownerField]) : req.caller?.subject ?? null);
      if (ownerField && owner !== null) data[ownerField] = owner;

      await client.query(
        `INSERT INTO ${this.s}.ghk_aggregates (tenant_id, aggregate_type, id, state, version, data, deleted, owner_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (tenant_id, aggregate_type, id) DO UPDATE SET state = EXCLUDED.state, version = EXCLUDED.version, data = EXCLUDED.data, deleted = EXCLUDED.deleted, updated_at = now()`,
        [req.tenantId, aggregateType, req.aggregateId, aggregate.state, aggregate.version, JSON.stringify(data), Boolean(op?.deletes), owner]
      );
      // A command of a role aggregate (AssignDocente) gives its role to the user it names, or to the caller.
      const role = CONTRACTS[aggregateType]?.grants?.[req.command];
      const user = payload.user_id ?? payload.userId ?? req.caller?.subject;
      if (role && user !== undefined) await client.query(`UPDATE __SCHEMA__.ghk_aggregates SET data = jsonb_set(data::jsonb, '{roles}', (SELECT COALESCE(jsonb_agg(DISTINCT r), '[]'::jsonb) FROM jsonb_array_elements_text(COALESCE(data::jsonb -> 'roles', '[]'::jsonb) || jsonb_build_array($3::text)) AS r))::text, version = version + 1, updated_at = now() WHERE tenant_id = $1 AND aggregate_type = 'User' AND NOT deleted AND (id = $2 OR data::jsonb ->> 'legacy_id' = $2)`.split('__SCHEMA__').join(this.s), [req.tenantId, String(user), role]);
      await client.query(
        `INSERT INTO ${this.s}.ghk_outbox (id, tenant_id, aggregate_id, event_type, payload, traceparent) VALUES ($1, $2, $3, $4, $5, $6)`,
        [randomUUID(), req.tenantId, req.aggregateId, event.type, JSON.stringify(event), traceparentOf(ctx) ?? null]
      );
      const result: CommandResult = { status: 'created', aggregateId: req.aggregateId, eventType: event.type, version: event.version };
      if (req.idempotencyKey) {
        await client.query(`UPDATE ${this.s}.ghk_idempotency SET status = 'COMPLETED', response = $3 WHERE tenant_id = $1 AND key = $2`, [req.tenantId, req.idempotencyKey, JSON.stringify(result)]);
      }
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      span.recordException(err as Error);
      span.setStatus({ code: SpanStatusCode.ERROR, message: (err as Error).message });
      throw err;
    } finally {
      client.release();
      span.end();
    }
  }

  /** The aggregate as tenant `tenantId` sees it (undefined for other tenants' aggregates). */
  async load(tenantId: string, aggregateId: string, aggregateType = DEFAULT_AGGREGATE): Promise<{ state: string; version: number } | undefined> {
    const { rows } = await this.pool.query(`SELECT state, version FROM ${this.s}.ghk_aggregates WHERE tenant_id = $1 AND aggregate_type = $2 AND id = $3`, [tenantId, aggregateType, aggregateId]);
    return rows[0] ? { state: rows[0].state, version: Number(rows[0].version) } : undefined;
  }

  /**
   * The tenant's aggregates of a type that no command deleted, newest first. `filters` keeps those whose field equals
   * the value (`?editorial_id=7`: the ListXByEditorial reads of the features).
   */
  async list(tenantId: string, aggregateType: string, filters: Record<string, string> = {}, page = 1, size = 20, caller?: Caller): Promise<ListResult> {
    if (caller) authorize(CONTRACTS[aggregateType]?.list, caller, `${aggregateType}.list`);
    const p = Math.max(1, Math.floor(page) || 1);
    const n = Math.min(200, Math.max(1, Math.floor(size) || 20));
    const where = ['tenant_id = $1', 'aggregate_type = $2', 'NOT deleted'];
    const params: unknown[] = [tenantId, aggregateType];
    // BOLA: a caller limited to its own aggregates lists only those.
    const scope = ownerScope(aggregateType, caller);
    if (scope === null) return { items: [], page: Math.max(1, Math.floor(page) || 1), size: Math.min(200, Math.max(1, Math.floor(size) || 20)), total: 0 };
    if (scope !== undefined) {
      params.push(scope);
      where.push(`owner_id = $${params.length}`);
    }
    for (const [k, v] of Object.entries(filters)) {
      if (!FIELD.test(k) || k.startsWith('_')) continue;
      params.push(k, String(v));
      where.push(`(data::jsonb ->> $${params.length - 1}) = $${params.length}`);
    }
    const sql = `FROM ${this.s}.ghk_aggregates WHERE ${where.join(' AND ')}`;
    const total = Number((await this.pool.query(`SELECT count(*) AS n ${sql}`, params)).rows[0].n);
    const { rows } = await this.pool.query(`SELECT id, state, version, data ${sql} ORDER BY updated_at DESC, id LIMIT ${n} OFFSET ${(p - 1) * n}`, params);
    return { items: rows.map(r => ({ ...masked(aggregateType, visible(parseData(r.data))), id: r.id, state: r.state, version: Number(r.version) })), page: p, size: n, total };
  }

  /** One aggregate of the tenant (undefined when it does not exist, belongs to another tenant or was deleted). */
  async get(tenantId: string, aggregateType: string, aggregateId: string, caller?: Caller): Promise<ReadItem | undefined> {
    if (caller) authorize(CONTRACTS[aggregateType]?.get, caller, `${aggregateType}.get`);
    // BOLA: another owner's aggregate is not found.
    const scope = ownerScope(aggregateType, caller);
    if (scope === null) return undefined;
    const { rows } = await this.pool.query(
      `SELECT id, state, version, data FROM ${this.s}.ghk_aggregates WHERE tenant_id = $1 AND aggregate_type = $2 AND id = $3 AND NOT deleted${scope !== undefined ? ' AND owner_id = $4' : ''}`,
      scope !== undefined ? [tenantId, aggregateType, aggregateId, scope] : [tenantId, aggregateType, aggregateId]);
    return rows[0] ? { ...masked(aggregateType, visible(parseData(rows[0].data))), id: rows[0].id, state: rows[0].state, version: Number(rows[0].version) } : undefined;
  }
}

/** A user of the identity service: what the sign-in returns and the token carries. */
export interface Account {
  id: string;
  tenantId: string;
  email: string;
  name?: string;
  roles: string[];
  permissions: string[];
}

export class ConflictError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ConflictError';
  }
}

const ITERATIONS = 120000;

/** `pbkdf2_sha256$<iterations>$<salt>$<hash>` (base64): the format every stack of gherkin-ai reads. */
export function hashPassword(password: string, salt = randomBytes(16), iterations = ITERATIONS): string {
  return `pbkdf2_sha256$${iterations}$${salt.toString('base64')}$${pbkdf2Sync(password, salt, iterations, 32, 'sha256').toString('base64')}`;
}

export function verifyPassword(password: string, stored: unknown): boolean {
  const [scheme, iterations, salt, hash] = String(stored ?? '').split('$');
  if (scheme !== 'pbkdf2_sha256' || !salt || !hash) return false;
  const expected = Buffer.from(hash, 'base64');
  const given = pbkdf2Sync(password, Buffer.from(salt, 'base64'), Number(iterations), expected.length, 'sha256');
  return given.length === expected.length && timingSafeEqual(given, expected);
}

const list = (v: unknown) => (Array.isArray(v) ? v.map(String) : typeof v === 'string' && v ? v.split(',').map(s => s.trim()).filter(Boolean) : []);

/**
 * Accounts of the identity service: users are aggregates of type User in the same tables (the reads list them; the
 * password hash is a field of its own, never returned). Registration, sign-in and roles.
 */
export class AccountService {
  private readonly s: string;

  constructor(private readonly pool: Pool, schema = 'public') {
    this.s = schemaName(schema);
  }

  private async find(tenantId: string, email: string): Promise<{ id: string; data: Record<string, unknown> } | undefined> {
    const { rows } = await this.pool.query(`SELECT id, data FROM ${this.s}.ghk_aggregates WHERE tenant_id = $1 AND aggregate_type = 'User' AND NOT deleted AND lower(data::jsonb ->> 'email') = lower($2)`, [tenantId, email]);
    return rows[0] ? { id: rows[0].id, data: parseData(rows[0].data) } : undefined;
  }

  private account(tenantId: string, id: string, data: Record<string, unknown>): Account {
    return { id, tenantId, email: String(data.email), ...(data.name ? { name: String(data.name) } : {}), roles: list(data.roles), permissions: list(data.permissions) };
  }

  /** Creates a user (409 when the email is taken in the tenant). New users get GHK_DEFAULT_ROLES. */
  async register(tenantId: string, input: Record<string, unknown>, roles = list(process.env.GHK_DEFAULT_ROLES)): Promise<Account> {
    const email = String(input.email ?? '').trim();
    const password = String(input.password ?? '');
    const errors: string[] = [];
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) errors.push('email must be a valid email');
    if (password.length < 8) errors.push('password must be at least 8');
    if (errors.length) throw new DomainValidationError(errors.join('; '));
    if (await this.find(tenantId, email)) throw new ConflictError(`${email} is already registered`);
    const id = randomUUID();
    const profile = Object.fromEntries(Object.entries(input).filter(([k]) => !k.startsWith('_') && !['password', 'password_confirmation', 'roles', 'permissions', 'tenant'].includes(k)));
    const data = { ...profile, email, roles, permissions: [] as string[], _password: hashPassword(password) };
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`INSERT INTO ${this.s}.ghk_aggregates (tenant_id, aggregate_type, id, state, version, data) VALUES ($1, 'User', $2, 'ACTIVE', 1, $3)`, [tenantId, id, JSON.stringify(data)]);
      await client.query(`INSERT INTO ${this.s}.ghk_outbox (id, tenant_id, aggregate_id, event_type, payload) VALUES ($1, $2, $3, 'UserRegistered', $4)`, [randomUUID(), tenantId, id, JSON.stringify({ type: 'UserRegistered', aggregateId: id, version: 1, payload: { email, roles } })]);
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
    return this.account(tenantId, id, data);
  }

  /**
   * The account of valid credentials, else undefined. A bcrypt hash imported from the monolith (Laravel, Rails,
   * Devise: `$2y$`, `$2a$`, `$2b$`) is accepted once and replaced by the service's own PBKDF2 hash.
   */
  async authenticate(tenantId: string, email: string, password: string): Promise<Account | undefined> {
    const user = await this.find(tenantId, email);
    if (!user) return undefined;
    const stored = String(user.data._password ?? '');
    if (/^\$2[aby]\$/.test(stored)) {
      if (!bcrypt.compareSync(password, stored.replace(/^\$2y\$/, '$2a$'))) return undefined;
      await this.pool.query(`UPDATE ${this.s}.ghk_aggregates SET data = jsonb_set(data::jsonb, '{_password}', to_jsonb($3::text))::text WHERE tenant_id = $1 AND aggregate_type = 'User' AND id = $2`, [tenantId, user.id, hashPassword(password)]);
      return this.account(tenantId, user.id, user.data);
    }
    return verifyPassword(password, stored) ? this.account(tenantId, user.id, user.data) : undefined;
  }

  /**
   * The users of the monolith, with the hash they have (`password_hash`: bcrypt or this service's PBKDF2) or a password,
   * their roles and their old id (`id`, kept as legacy_id: what the role aggregates and the reads of other services name).
   * An email already registered in the tenant is skipped.
   */
  async importUsers(tenantId: string, users: Record<string, unknown>[]): Promise<{ imported: number; skipped: string[] }> {
    let imported = 0;
    const skipped: string[] = [];
    for (const u of users) {
      const email = String(u.email ?? '').trim();
      const hash = String(u.password_hash ?? u.passwordHash ?? '') || (u.password ? hashPassword(String(u.password)) : '');
      if (!email || !hash || (await this.find(tenantId, email))) { skipped.push(email || '(no email)'); continue; }
      const profile = Object.fromEntries(Object.entries(u).filter(([k]) => !k.startsWith('_') && !['id', 'password', 'password_hash', 'passwordHash', 'roles', 'permissions'].includes(k)));
      const data = { ...profile, email, roles: list(u.roles), permissions: list(u.permissions), ...(u.id !== undefined ? { legacy_id: String(u.id) } : {}), _password: hash };
      await this.pool.query(`INSERT INTO ${this.s}.ghk_aggregates (tenant_id, aggregate_type, id, state, version, data) VALUES ($1, 'User', $2, 'ACTIVE', 1, $3)`, [tenantId, randomUUID(), JSON.stringify(data)]);
      imported++;
    }
    return { imported, skipped };
  }

  /** Replaces a user's roles and permissions (undefined when the user does not exist in the tenant). */
  async grant(tenantId: string, userId: string, roles: string[], permissions: string[] = []): Promise<Account | undefined> {
    const { rows } = await this.pool.query(
      `UPDATE ${this.s}.ghk_aggregates SET data = (data::jsonb || jsonb_build_object('roles', $3::jsonb, 'permissions', $4::jsonb))::text, version = version + 1, updated_at = now()
       WHERE tenant_id = $1 AND aggregate_type = 'User' AND id = $2 AND NOT deleted RETURNING id, data`,
      [tenantId, userId, JSON.stringify(roles), JSON.stringify(permissions)]
    );
    return rows[0] ? this.account(tenantId, rows[0].id, parseData(rows[0].data)) : undefined;
  }

  /** GHK_ADMIN_EMAIL / GHK_ADMIN_PASSWORD: the first administrator, with GHK_ADMIN_ROLES (default admin). Idempotent. */
  async bootstrapAdmin(env: NodeJS.ProcessEnv = process.env): Promise<void> {
    if (!env.GHK_ADMIN_EMAIL || !env.GHK_ADMIN_PASSWORD) return;
    const tenant = env.GHK_DEFAULT_TENANT || 'default';
    const roles = list(env.GHK_ADMIN_ROLES || 'admin');
    const existing = await this.find(tenant, env.GHK_ADMIN_EMAIL);
    if (existing) {
      await this.grant(tenant, existing.id, [...new Set([...list(existing.data.roles), ...roles])], list(existing.data.permissions));
      return;
    }
    await this.register(tenant, { email: env.GHK_ADMIN_EMAIL, password: env.GHK_ADMIN_PASSWORD, name: 'Administrator' }, roles);
  }
}
