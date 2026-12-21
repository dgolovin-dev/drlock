import { createHash } from 'node:crypto';
import { consoleLogger } from '@drlock/core';
import { LockSubscribeUnavailableError } from '@drlock/core';
import type { AcquireResult, LockState, LockSubscription, Logger, ReleaseResult, StoreAcquireOptions, StoreReleaseOptions } from '@drlock/core';
import type { PostgresStoreApi, PgListener, PgPool, PgPoolClient, PgQueryResult, PostgresStoreLogFields, PostgresStoreOptions } from './types.ts';

/** Thrown by `validateSchema()` on a schema mismatch. */
export class SchemaValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SchemaValidationError';
  }
}

/** Expected lock-table columns, in ordinal order. */
const EXPECTED_COLUMNS: ReadonlyArray<{ name: string; type: string; notNull: boolean }> = [
  { name: 'lock_key', type: 'text', notNull: true },
  { name: 'context_id', type: 'text', notNull: false },
  { name: 'lock_expires_at', type: 'bigint', notNull: true },
  { name: 'lock_ttl_ms', type: 'bigint', notNull: true },
  { name: 'workers', type: 'jsonb', notNull: true },
];

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_$]*$/;
const MAX_IDENTIFIER_BYTES = 63;
const CHANNEL_HASH_BYTES = 32;

function assertIdentifier(part: string, label: string): void {
  if (!IDENTIFIER.test(part) || Buffer.byteLength(part, 'utf8') > MAX_IDENTIFIER_BYTES) {
    throw new Error(`PostgresStore: invalid ${label} "${part}" (expected a simple SQL identifier, max 63 bytes)`);
  }
}

function assertTableName(table: string): void {
  const parts = table.split('.');
  if (parts.length > 2) throw new Error(`PostgresStore: invalid table "${table}" (expected name or schema.name)`);
  for (const part of parts) assertIdentifier(part, 'table name');
  // `<table>_expires_idx` is the longest derived suffix.
  const name = parts[parts.length - 1]!;
  if (Buffer.byteLength(name, 'utf8') + '_expires_idx'.length > MAX_IDENTIFIER_BYTES) {
    throw new Error(`PostgresStore: table name "${name}" is too long for derived index names`);
  }
}

function assertChannelPrefix(prefix: string): void {
  assertIdentifier(prefix, 'channelPrefix');
  if (Buffer.byteLength(prefix, 'utf8') + 1 + CHANNEL_HASH_BYTES > MAX_IDENTIFIER_BYTES) {
    throw new Error(`PostgresStore: channelPrefix "${prefix}" is too long (max ${MAX_IDENTIFIER_BYTES - 1 - CHANNEL_HASH_BYTES} bytes)`);
  }
}

const MAX_SAFE_VERSION = Number.MAX_SAFE_INTEGER;
const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_RETRY_DELAY_MS = 50;

const RETRYABLE_PG_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
  '08000',
  '08001',
  '08003',
  '08004',
  '08006',
  '57P01',
  '57P02',
  '57P03',
  '53300',
  '53400',
  '40001',
  '40P01',
]);

/** Retryable: connection loss, shutdown, deadlock/serialization. */
function isTransientPgError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: string }).code;
  if (code && RETRYABLE_PG_CODES.has(code)) return true;
  return /Connection terminated|connection error and is not queryable|terminating connection|timeout exceeded when trying to connect/i.test(err.message);
}

// Retry is not abortable: an ambiguous apply could orphan a lock until TTL.
// Abort happens in LockManager after the store returns.
function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Renders a value as an escape-string literal for simple-query scripts. */
function sqlLiteral(value: string): string {
  return `E'${value.replaceAll('\\', '\\\\').replaceAll("'", "''")}'`;
}

function assertTtlMs(ttlMs: number): void {
  if (!Number.isSafeInteger(ttlMs) || ttlMs < 0) {
    throw new RangeError('PostgresStore: ttlMs must be a non-negative safe integer');
  }
}

/** Mirrors the historical plpgsql RAISE ERRCODE '0A000'. */
function isolationError(): Error & { code: string } {
  return Object.assign(
    new Error('PostgresStore requires READ COMMITTED isolation (READ UNCOMMITTED is equivalent)'),
    { code: '0A000' },
  );
}

function asWorkers(value: unknown): string[] {
  return Array.isArray(value) ? value.map(String).sort() : [];
}

type SchemaQuery = (text: string, params?: unknown[]) => Promise<PgQueryResult>;

/**
 * PostgreSQL store: a table row per lock. Acquire/release batches run as one
 * multi-statement script (an implicit transaction) under READ COMMITTED;
 * release wakes via LISTEN/NOTIFY. Join is a JSONB worker set. Schema lifecycle:
 * see `PostgresStoreApi`.
 */
export class PostgresStore implements PostgresStoreApi {

  private readonly pool: PgPool;
  private readonly listener?: PgListener;
  private readonly table: string;
  private readonly channelPrefix: string;
  private readonly listeners = new Map<string, Set<() => void>>();
  private readonly readyChannels = new Set<string>();
  private readonly pendingSubscribes = new Map<string, Promise<void>>();
  private readonly maxAttempts: number;
  private readonly retryDelayMs: number;
  private readonly isolationLevel: 'read committed' | 'read uncommitted' | null;
  private readonly logger: Logger<PostgresStoreLogFields>;
  private notificationAttached = false;
  private reconnectUnsub: (() => void) | undefined;

  constructor(options: PostgresStoreOptions) {
    this.pool = options.pool;
    this.listener = options.listener;
    this.table = options.table ?? 'drlock_locks';
    this.channelPrefix = options.channelPrefix ?? 'drlock';
    assertTableName(this.table);
    assertChannelPrefix(this.channelPrefix);
    this.maxAttempts = options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    this.retryDelayMs = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
    this.isolationLevel = options.isolationLevel ?? null;
    this.logger = options.logger ?? consoleLogger<PostgresStoreLogFields>();
  }

  /** Serializes createSchema()/migrateSchema() across processes via a per-table advisory lock. */
  private async withSchemaLock(fn: (run: SchemaQuery) => Promise<void>): Promise<void> {
    const client = await this.pool.connect();
    const key = `drlock:schema:${this.table}`;
    try {
      await client.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [key]);
      try {
        await fn((text, params) => client.query(text, params));
      } finally {
        await client.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [key]);
      }
    } finally {
      client.release();
    }
  }

  async createSchema(): Promise<void> {
    await this.withSchemaLock(async (run) => {
      await run(this.tableSql());
      if ((await this.indexIssues(run)).length > 0) {
        await run(`DROP INDEX IF EXISTS ${this.indexName()}`);
        await run(this.indexSql());
      }
      await this.dropLegacyFunctions(run);
    });
  }

  async validateSchema(): Promise<void> {
    await this.validateSchemaWith((text, params) => this.query(text, params));
  }

  private async validateSchemaWith(run: SchemaQuery): Promise<void> {
    const issues = [
      ...(await this.tableIssues(run)),
      ...(await this.indexIssues(run)),
    ];
    if (issues.length > 0) {
      throw new SchemaValidationError(`PostgresStore schema validation failed:\n- ${issues.join('\n- ')}`);
    }
  }

  async migrateSchema(): Promise<void> {
    await this.withSchemaLock(async (run) => {
      const tableIssues = await this.tableIssues(run);
      if (tableIssues.length > 0) {
        await run(`DROP TABLE IF EXISTS ${this.table}`);
        await run(this.tableSql());
      }
      if ((await this.indexIssues(run)).length > 0) {
        await run(`DROP INDEX IF EXISTS ${this.indexName()}`);
        await run(this.indexSql());
      }
      await this.dropLegacyFunctions(run);
      await this.validateSchemaWith(run);
    });
  }

  /** Drops helper functions left by pre-multistatement versions. */
  private async dropLegacyFunctions(run: SchemaQuery): Promise<void> {
    for (const signature of [
      `${this.table}_acquire(text[],text,text,bigint)`,
      `${this.table}_release(text[],text,text,text[])`,
    ]) {
      await run(`DROP FUNCTION IF EXISTS ${signature}`);
    }
  }

  /** Deletes expired/orphan rows and legacy free rows. */
  async sweep(): Promise<number> {
    const res = await this.query(
      `DELETE FROM ${this.table}
        WHERE context_id IS NULL OR lock_expires_at <= ${this.serverNowMsSql()}`,
    );
    return res.rowCount ?? 0;
  }

  private async indexIssues(run: SchemaQuery): Promise<string[]> {
    const res = await run(
      `SELECT a.attname AS column_name,
              i.indisvalid AS valid,
              i.indrelid = to_regclass($2) AS on_table
         FROM pg_class idx
         JOIN pg_index i ON i.indexrelid = idx.oid
         LEFT JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
        WHERE idx.oid = to_regclass($1)`,
      [this.indexName(), this.table],
    );
    const rows = res.rows;
    if (rows.length === 0) return [`index "${this.indexName()}" does not exist`];

    const issues: string[] = [];
    if (rows.some((r) => !r.valid)) issues.push(`index "${this.indexName()}" is invalid`);
    if (rows.some((r) => !r.on_table)) issues.push(`index "${this.indexName()}" is not on table "${this.table}"`);
    const columns = rows.map((r) => String(r.column_name)).filter((c) => c !== 'null').sort();
    if (columns.length !== 1 || columns[0] !== 'lock_expires_at') {
      issues.push(`index "${this.indexName()}" is not exactly on (lock_expires_at)`);
    }
    return issues;
  }

  /** Query with transient-error retries (at-least-once). */
  private async query(text: string, params?: unknown[]): Promise<PgQueryResult> {
    if (this.isolationLevel === null) return this.withRetry(() => this.pool.query(text, params));
    return this.withRetry(() => this.inTx((client) => client.query(text, params)));
  }

  /** Multi-statement simple-query script; returns one result per statement. */
  private async queryScript(text: string): Promise<PgQueryResult[]> {
    try {
      return await this.withRetry(async () => {
        const res = this.isolationLevel === null
          ? await this.pool.query(text)
          : await this.inTx((client) => client.query(text));
        return Array.isArray(res) ? (res as unknown as PgQueryResult[]) : [res];
      });
    } catch (err) {
      // The guard statement divides by zero on stricter isolation (plain SQL
      // has no RAISE); report the historical SQLSTATE 0A000 instead.
      if ((err as { code?: string } | null)?.code === '22012') throw isolationError();
      throw err;
    }
  }

  /** Transaction with a local isolation level. */
  private async inTx<T>(fn: (client: PgPoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`SET LOCAL TRANSACTION ISOLATION LEVEL ${this.isolationLevel}`);
      const res = await fn(client);
      await client.query('COMMIT');
      return res;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
  }

  /** Retries only transient errors. */
  private async withRetry<T>(fn: () => Promise<T>): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await fn();
      } catch (err) {
        if (attempt >= this.maxAttempts || !isTransientPgError(err)) throw err;
        await sleep(this.retryDelayMs * 2 ** (attempt - 1));
      }
    }
  }

  private async tableIssues(run: SchemaQuery): Promise<string[]> {
    const res = await run(`SELECT to_regclass($1) IS NOT NULL AS present`, [this.table]);
    if (!res.rows[0]?.present) return [`table "${this.table}" does not exist`];

    const issues: string[] = [];
    const cols = await run(
      `SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull AS not_null
         FROM pg_attribute a
        WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY a.attnum`,
      [this.table],
    );
    const describe = (c: { name: string; type: string; notNull: boolean }) => `${c.name}:${c.type}:${c.notNull}`;
    const actual = cols.rows.map((r) => describe({ name: String(r.name), type: String(r.type), notNull: Boolean(r.not_null) }));
    const expected = EXPECTED_COLUMNS.map(describe);
    if (actual.join(', ') !== expected.join(', ')) {
      issues.push(`table "${this.table}" columns do not match (expected [${expected.join(', ')}], got [${actual.join(', ')}])`);
    }

    const pk = await run(
      `SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass($1) AND contype = 'p') AS has_pk`,
      [this.table],
    );
    if (!pk.rows[0]?.has_pk) issues.push(`table "${this.table}" has no primary key`);
    return issues;
  }

  private indexName(): string {
    return `${this.table}_expires_idx`;
  }

  private indexSql(): string {
    return `CREATE INDEX IF NOT EXISTS ${this.indexName()} ON ${this.table} (lock_expires_at)`;
  }

  private serverNowMsSql(): string {
    return `(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint`;
  }

  private tableSql(): string {
    return `CREATE TABLE IF NOT EXISTS ${this.table} (
      lock_key TEXT PRIMARY KEY,
      context_id TEXT,
      lock_expires_at BIGINT NOT NULL DEFAULT 0,
      lock_ttl_ms BIGINT NOT NULL DEFAULT 0,
      workers JSONB NOT NULL DEFAULT '[]'::jsonb
    )`;
  }

  async acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]> {
    const { keys, contextId, workerId, ttlMs } = opts;
    if (keys.length === 0) return [];
    assertTtlMs(ttlMs);
    const now = Date.now();
    // Global key order prevents reverse-order deadlocks; restore input order.
    const order = keys
      .map((key, index) => ({ key, index }))
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const results = await this.queryScript(this.acquireScript(order, contextId, workerId, ttlMs));
    if (results.length !== order.length + 1) {
      throw new Error('PostgresStore: unexpected multi-statement result count');
    }
    const out: (AcquireResult | null)[] = new Array(keys.length).fill(null);
    for (let i = 0; i < order.length; i++) {
      const position = order[i]!;
      const row = results[i + 1]!.rows[0];
      if (row === undefined) continue; // busy
      out[position.index] = {
        isNew: Boolean(row.is_new),
        workers: asWorkers(row.workers),
        expiresAt: now + Number(row.remaining_ms),
        ttlMs: Number(row.ttl_ms),
      };
    }
    return out;
  }

  async release(opts: StoreReleaseOptions): Promise<ReleaseResult[]> {
    const { keys, contextId, workerId } = opts;
    if (keys.length === 0) return [];
    const order = keys
      .map((key, index) => ({ key, index, channel: this.channelFor(key) }))
      .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const results = await this.queryScript(this.releaseScript(order, contextId, workerId));
    if (results.length !== order.length + 1) {
      throw new Error('PostgresStore: unexpected multi-statement result count');
    }
    const out: ReleaseResult[] = new Array(keys.length);
    for (let i = 0; i < order.length; i++) {
      out[order[i]!.index] = results[i + 1]!.rows[0]?.result as ReleaseResult;
    }
    return out;
  }

  async getState(key: string): Promise<LockState | null> {
    const now = Date.now();
    const res = await this.query(
      `SELECT context_id, workers,
              GREATEST(lock_expires_at - ${this.serverNowMsSql()}, 0) AS remaining_ms
         FROM ${this.table} WHERE lock_key = $1`,
      [key],
    );
    const row = res.rows[0];
    if (!row) return null;
    const contextId = row.context_id as string | null;
    const remainingMs = Number(row.remaining_ms);
    if (contextId === null || remainingMs <= 0) return null;
    return {
      contextId,
      workers: asWorkers(row.workers),
      expiresAt: now + remainingMs,
    };
  }

  async list(): Promise<string[]> {
    const res = await this.query(
      `SELECT lock_key FROM ${this.table}
        WHERE context_id IS NOT NULL AND lock_expires_at > ${this.serverNowMsSql()}`,
    );
    return res.rows.map((r) => String(r.lock_key));
  }

  async subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    if (!this.listener) {
      throw new LockSubscribeUnavailableError('PostgresStore.subscribe() is unavailable: no listener is configured');
    }
    if (signal.aborted) return { awakePromise: Promise.resolve() };

    const listener = this.listener;
    const channel = this.channelFor(key);
    let set = this.listeners.get(channel);
    if (!set) {
      set = new Set();
      this.listeners.set(channel, set);
    }
    if (!this.notificationAttached) {
      listener.on('notification', this.notificationHandler);
      this.notificationAttached = true;
      this.reconnectUnsub = listener.onReconnect?.(this.reconnectHandler);
    }

    let resolveAwake!: () => void;
    const awakePromise = new Promise<void>((resolve) => { resolveAwake = resolve; });
    let cleanedUp = false;
    const onReleased = (): void => { cleanup(); resolveAwake(); };
    const onAbort = (): void => { cleanup(); resolveAwake(); };
    const cleanup = (): void => {
      if (cleanedUp) return;
      cleanedUp = true;
      set.delete(onReleased);
      signal.removeEventListener('abort', onAbort);
      if (set.size === 0) {
        if (this.listeners.get(channel) === set) this.listeners.delete(channel);
        this.deactivateChannelIfIdle(channel);
      }
    };

    set.add(onReleased);
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });

    let subscribePromise = this.pendingSubscribes.get(channel);
    if (subscribePromise === undefined && !this.readyChannels.has(channel)) {
      subscribePromise = this.startChannelSubscription(channel);
    }
    try {
      // Register the resolver before LISTEN so a racing event is not lost.
      if (subscribePromise !== undefined) await subscribePromise;
    } catch (err) {
      cleanup();
      throw err;
    }

    return { awakePromise };
  }

  async close(): Promise<void> {
    const channels = new Set<string>([...this.listeners.keys(), ...this.readyChannels]);
    this.listeners.clear();
    for (const channel of channels) {
      if (!this.readyChannels.delete(channel)) continue;
      try {
        await this.listener!.query(`UNLISTEN ${channel}`);
      } catch (err) {
        this.logger.error(`UNLISTEN failed for channel "${channel}"`, { channel, err });
      }
    }
    this.maybeDetachHandler();
  }

  private startChannelSubscription(channel: string): Promise<void> {
    const listener = this.listener!;
    const started = (async () => {
      await this.withRetry(() => listener.query(`LISTEN ${channel}`));
      if (this.listeners.has(channel)) {
        this.readyChannels.add(channel);
        return;
      }
      // Listeners may have aborted/closed while LISTEN was in flight.
      try {
        await listener.query(`UNLISTEN ${channel}`);
      } catch (err) {
        this.logger.error(`UNLISTEN failed for channel "${channel}"`, { channel, err });
      }
      this.maybeDetachHandler();
    })();
    this.pendingSubscribes.set(channel, started);
    const clearPending = (): void => {
      if (this.pendingSubscribes.get(channel) === started) this.pendingSubscribes.delete(channel);
    };
    void started.then(clearPending, clearPending);
    return started;
  }

  private deactivateChannelIfIdle(channel: string): void {
    if (this.listeners.has(channel)) return;
    if (this.readyChannels.delete(channel)) {
      this.listener!.query(`UNLISTEN ${channel}`).catch((err) => this.logger.error(`UNLISTEN failed for channel "${channel}"`, { channel, err }));
    }
    this.maybeDetachHandler();
  }

  private maybeDetachHandler(): void {
    if (this.listeners.size === 0 && this.notificationAttached) {
      this.listener!.off('notification', this.notificationHandler);
      this.notificationAttached = false;
      this.reconnectUnsub?.();
      this.reconnectUnsub = undefined;
    }
  }

  private notificationHandler = (msg: { channel: string; payload?: string }): void => {
    if (msg.payload !== 'released') return;
    const set = this.listeners.get(msg.channel);
    if (set) for (const cb of set) cb();
  };

  private reconnectHandler = (): void => {
    // LISTEN was lost: wake waiters to re-check; re-LISTEN lazily.
    this.readyChannels.clear();
    for (const set of this.listeners.values()) for (const cb of set) cb();
  };

  private channelFor(key: string): string {
    // NOTIFY channels must be identifiers under 64 chars; hash the key.
    const hash = createHash('sha256').update(key).digest('hex').slice(0, 32);
    return `${this.channelPrefix}_${hash}`;
  }

  private transactionNowMsSql(): string {
    return `(EXTRACT(EPOCH FROM transaction_timestamp()) * 1000)::bigint`;
  }

  /** Plain-SQL isolation guard: division by zero aborts the implicit transaction before any DML. */
  private isolationGuardSql(): string {
    return `SELECT 1 / CASE WHEN lower(current_setting('transaction_isolation')) IN ('read committed', 'read uncommitted') THEN 1 ELSE 0 END AS isolation_ok;`;
  }

  private acquireScript(
    order: Array<{ key: string; index: number }>,
    contextId: string,
    workerId: string,
    ttlMs: number,
  ): string {
    const now = this.transactionNowMsSql();
    const ctx = sqlLiteral(contextId);
    const worker = sqlLiteral(workerId);
    const statements = order.map(({ key }) => {
      const k = sqlLiteral(key);
      return `/* drlock:acquire */
INSERT INTO ${this.table} AS cur (lock_key, context_id, lock_expires_at, lock_ttl_ms, workers)
VALUES (${k}, ${ctx}, ${now} + ${ttlMs}::bigint, ${ttlMs}::bigint, jsonb_build_array(${worker}))
ON CONFLICT (lock_key) DO UPDATE SET
  context_id = CASE WHEN cur.context_id IS NULL OR cur.lock_expires_at <= ${now} THEN EXCLUDED.context_id ELSE cur.context_id END,
  lock_expires_at = CASE WHEN cur.context_id IS NULL OR cur.lock_expires_at <= ${now} THEN EXCLUDED.lock_expires_at ELSE cur.lock_expires_at END,
  lock_ttl_ms = CASE WHEN cur.context_id IS NULL OR cur.lock_expires_at <= ${now} THEN EXCLUDED.lock_ttl_ms ELSE cur.lock_ttl_ms END,
  workers = CASE
    WHEN cur.context_id IS NULL OR cur.lock_expires_at <= ${now} THEN EXCLUDED.workers
    WHEN cur.context_id = EXCLUDED.context_id THEN
      CASE WHEN cur.workers ? ${worker} THEN cur.workers ELSE cur.workers || EXCLUDED.workers END
    ELSE cur.workers
  END
WHERE cur.context_id IS NULL OR cur.lock_expires_at <= ${now} OR cur.context_id = EXCLUDED.context_id
RETURNING
  (OLD IS NULL OR OLD.context_id IS NULL OR OLD.lock_expires_at <= ${now}) AS is_new,
  ARRAY(SELECT jsonb_array_elements_text(cur.workers) ORDER BY 1) AS workers,
  GREATEST(cur.lock_expires_at - ${now}, 0) AS remaining_ms,
  cur.lock_ttl_ms AS ttl_ms;`;
    });
    return [this.isolationGuardSql(), ...statements].join('\n');
  }

  private releaseScript(
    order: Array<{ key: string; channel: string }>,
    contextId: string,
    workerId: string,
  ): string {
    const ctx = sqlLiteral(contextId);
    const worker = sqlLiteral(workerId);
    const statements = order.map(({ key, channel }) => {
      const k = sqlLiteral(key);
      const ch = sqlLiteral(channel);
      return `/* drlock:release */
WITH target AS (
  SELECT lock_key, context_id, workers
    FROM ${this.table}
   WHERE lock_key = ${k}
   FOR UPDATE
), deleted AS (
  DELETE FROM ${this.table} t
   USING target
   WHERE t.lock_key = target.lock_key
     AND target.context_id = ${ctx}
     AND target.workers ? ${worker}
     AND jsonb_array_length(target.workers - ${worker}) = 0
  RETURNING t.lock_key, pg_notify(${ch}, 'released') AS notified
), updated AS (
  UPDATE ${this.table} t
     SET workers = t.workers - ${worker}
    FROM target
   WHERE t.lock_key = target.lock_key
     AND target.context_id = ${ctx}
     AND target.workers ? ${worker}
     AND jsonb_array_length(target.workers - ${worker}) > 0
  RETURNING t.lock_key
)
SELECT CASE
  WHEN EXISTS (SELECT 1 FROM deleted) OR EXISTS (SELECT 1 FROM updated) THEN 'ok'
  WHEN EXISTS (SELECT 1 FROM target) THEN 'notOwner'
  ELSE 'notFound'
END AS result;`;
    });
    return [this.isolationGuardSql(), ...statements].join('\n');
  }
}


