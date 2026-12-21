import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Client, Pool } from 'pg';
import { LockManager } from '@drlock/core';
import { PostgresStore, SchemaValidationError } from '../src/postgres.ts';
import { LockSubscribeUnavailableError } from '@drlock/core';
import { expectAcquired } from './helpers.ts';
import { startEmbeddedPostgres } from './embedded-pg.ts';
import type { PgConnection } from './embedded-pg.ts';
import type { PgListener, PgPool, PgQueryResult } from '../src/types.ts';

let connection: PgConnection;
let stopPg: () => Promise<void>;

before(async () => {
  const pg = await startEmbeddedPostgres();
  connection = pg.connection;
  stopPg = pg.stop;
});

after(async () => {
  await stopPg();
});

async function makeStore(
  opts: { defaultIsolation?: string; isolationLevel?: 'read committed' | 'read uncommitted' | null } = {},
): Promise<{ store: PostgresStore; pool: Pool; table: string; close: () => Promise<void> }> {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const pool = new Pool(connection);
  if (opts.defaultIsolation) {
    // Per-connection session GUC, queued before any borrower query.
    pool.on('connect', (client) => {
      client.query(`SET default_transaction_isolation TO '${opts.defaultIsolation}'`).catch(() => {});
    });
  }
  const listener = new Client(connection);
  await listener.connect();
  const store = new PostgresStore({ pool, listener, table, isolationLevel: opts.isolationLevel });
  await store.createSchema();
  return {
    store,
    pool,
    table,
    async close() {
      await store.close();
      await listener.end();
      await pool.end();
    },
  };
}

class ReconnectableListener implements PgListener {
  private readonly reconnects = new Set<() => void>();
  private readonly client: Client;

  constructor(client: Client) {
    this.client = client;
  }

  query(text: string, params?: unknown[]): Promise<PgQueryResult> {
    return this.client.query(text, params) as unknown as Promise<PgQueryResult>;
  }

  on(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown {
    return this.client.on(event, listener);
  }

  off(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown {
    return this.client.off(event, listener);
  }

  onReconnect(listener: () => void): () => void {
    this.reconnects.add(listener);
    return () => this.reconnects.delete(listener);
  }

  get reconnectCount(): number {
    return this.reconnects.size;
  }

  emitReconnect(): void {
    for (const cb of this.reconnects) cb();
  }
}

class ControlledPgListener implements PgListener {
  readonly calls: string[] = [];
  queryGate: Promise<void> | undefined;
  queryFailure: Error | undefined;
  queryStarted: (() => void) | undefined;
  private readonly notificationListeners = new Set<(msg: { channel: string; payload?: string }) => void>();
  private readonly reconnectListeners = new Set<() => void>();

  async query(text: string): Promise<PgQueryResult> {
    this.calls.push(text);
    this.queryStarted?.();
    if (this.queryGate) await this.queryGate;
    if (this.queryFailure) throw this.queryFailure;
    return { rows: [], rowCount: 0 };
  }

  on(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown {
    this.notificationListeners.add(listener);
    return this;
  }

  off(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown {
    this.notificationListeners.delete(listener);
    return this;
  }

  onReconnect(listener: () => void): () => void {
    this.reconnectListeners.add(listener);
    return () => this.reconnectListeners.delete(listener);
  }

  get notificationListenerCount(): number {
    return this.notificationListeners.size;
  }
}

const silentLogger = { warn() {}, error() {} };

test('reconnect resolves active subscriptions', async (t) => {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const pool = new Pool(connection);
  const raw = new Client(connection);
  await raw.connect();
  const listener = new ReconnectableListener(raw);
  const store = new PostgresStore({ pool, listener, table });
  t.after(async () => {
    await store.close();
    await raw.end();
    await pool.end();
  });
  await store.createSchema();

  const ac = new AbortController();
  const { awakePromise } = await store.subscribe('k', ac.signal);
  while (listener.reconnectCount === 0) await new Promise((r) => setImmediate(r));
  listener.emitReconnect();
  await awakePromise;
});

test('acquire/release basics', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const [r1] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r1);
  assert.equal(r1.isNew, true);
  assert.deepEqual(r1.workers, ['worker']);

  const acquired = await s.getState('k');
  assert.ok(acquired);
  assert.equal(acquired.contextId, 'context');

  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');

  const free = await s.getState('k');
  assert.equal(free, null);
});

test('manager watchdog force-deletes an expired row', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(s, { ttlMs: 20, logger });
  t.after(async () => {
    await locks.close();
    await close();
  });

  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  const start = Date.now();
  while (!warnings.some((w) => w.includes('ABNORMAL: lock'))) {
    if (Date.now() - start > 1000) throw new Error('watchdog timeout');
    await new Promise((r) => setTimeout(r, 5));
  }
  const count = await pool.query(`SELECT count(*)::int AS n FROM ${table}`);
  assert.equal(Number(count.rows[0]!.n), 0);
  await lease.release();
});

test('sweep removes expired orphan rows', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1 });
  expectAcquired(a);
  await new Promise((r) => setTimeout(r, 5));

  assert.equal(await s.sweep(), 1);
  const count = await pool.query(`SELECT count(*)::int AS n FROM ${table}`);
  assert.equal(Number(count.rows[0]!.n), 0);

  const [b] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(b);
  await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
});

test('acquire by the same worker is idempotent', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  const [r2] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r2);
  assert.equal(r2.isNew, false);
  assert.deepEqual(r2.workers, ['worker']);

  const [rel1] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel1, 'ok');
  assert.equal(await s.getState('k'), null);
  const [rel2] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel2, 'notFound');
});

test('join: same context across processes (workers) is reentrant', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processA', ttlMs: 1000 });
  expectAcquired(a);
  const [b] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processB', ttlMs: 5000 }); // join with a different TTL
  expectAcquired(b);
  assert.equal(b.ttlMs, a.ttlMs); // keeps the parent's initial TTL
  assert.deepEqual(b.workers, ['processA', 'processB']);

  const [relA] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processA' });
  assert.equal(relA, 'ok');
  assert.ok(await s.getState('k'));
  const [relB] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processB' });
  assert.equal(relB, 'ok');
});

test('release by a different worker is notOwner', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  const [wrong] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h2' });
  assert.equal(wrong, 'notOwner');
  assert.deepEqual((await s.getState('k'))!.workers, ['h1']);
  const [ok] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(ok, 'ok');
});

test('different context is denied', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1000 });
  const [denied] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
  assert.equal(denied, null);
});

test('stale release after expiry is notOwner', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const [c] = await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1 }); // expires almost immediately
  expectAcquired(c);
  await new Promise((r) => setTimeout(r, 5));
  const [d] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
  expectAcquired(d);

  const [rel] = await s.release({ keys: ['k'], contextId: 'contextA', workerId: 'h1' });
  assert.equal(rel, 'notOwner');
});

test('subscribe rejects without a listener', async (t) => {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const pool = new Pool(connection);
  const store = new PostgresStore({ pool, table });
  t.after(async () => {
    await store.close();
    await pool.end();
  });
  await store.createSchema();

  const ac = new AbortController();
  await assert.rejects(store.subscribe('k', ac.signal), LockSubscribeUnavailableError);
});

test('subscribe resolves on release', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(rel, 'ok');
  await awakePromise;
});

test('subscribe resolves on abort', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  ac.abort();
  await awakePromise;
});

test('subscribe with a pre-aborted signal does not LISTEN', async () => {
  const listener = new ControlledPgListener();
  const store = new PostgresStore({
    pool: {} as PgPool,
    listener,
    table: 'drlock_locks_test',
    channelPrefix: 'ch',
    logger: silentLogger,
  });
  const ac = new AbortController();
  ac.abort();
  const { awakePromise } = await store.subscribe('k', ac.signal);
  await awakePromise;
  assert.deepEqual(listener.calls, []);
  assert.equal(listener.notificationListenerCount, 0);
  await store.close();
  assert.deepEqual(listener.calls, []);
});

test('abort while LISTEN is in flight unlistens after it completes', async () => {
  const listener = new ControlledPgListener();
  let openGate!: () => void;
  listener.queryGate = new Promise<void>((resolve) => { openGate = resolve; });
  let started!: () => void;
  const startedPromise = new Promise<void>((resolve) => { started = resolve; });
  listener.queryStarted = started;
  const store = new PostgresStore({
    pool: {} as PgPool,
    listener,
    table: 'drlock_locks_test',
    channelPrefix: 'ch',
    logger: silentLogger,
  });
  const ac = new AbortController();
  const subscribePromise = store.subscribe('k', ac.signal);
  await startedPromise;
  ac.abort();
  openGate();
  const { awakePromise } = await subscribePromise;
  await awakePromise;
  assert.equal(listener.calls.length, 2);
  assert.match(listener.calls[0]!, /^LISTEN /);
  assert.equal(listener.calls[1], listener.calls[0]!.replace(/^LISTEN /, 'UNLISTEN '));
  assert.equal(listener.notificationListenerCount, 0);
  await store.close();
  assert.equal(listener.calls.length, 2);
});

test('failed LISTEN cleans up local listener state', async () => {
  const listener = new ControlledPgListener();
  listener.queryFailure = new Error('listen failed');
  const store = new PostgresStore({
    pool: {} as PgPool,
    listener,
    table: 'drlock_locks_test',
    channelPrefix: 'ch',
    logger: silentLogger,
  });
  const ac = new AbortController();
  await assert.rejects(store.subscribe('k', ac.signal), /listen failed/);
  assert.equal(listener.calls.length, 1);
  assert.match(listener.calls[0]!, /^LISTEN /);
  assert.equal(listener.notificationListenerCount, 0);
  ac.abort();
  await store.close();
  assert.equal(listener.calls.length, 1);
});

test('close unlistens only this store\'s channels', async () => {
  const listener = new ControlledPgListener();
  const store = new PostgresStore({
    pool: {} as PgPool,
    listener,
    table: 'drlock_locks_test',
    channelPrefix: 'ch',
    logger: silentLogger,
  });
  const acA = new AbortController();
  const acB = new AbortController();
  await store.subscribe('a', acA.signal);
  await store.subscribe('b', acB.signal);
  await store.close();
  assert.equal(listener.calls.length, 4);
  assert.match(listener.calls[0]!, /^LISTEN /);
  assert.match(listener.calls[1]!, /^LISTEN /);
  assert.equal(listener.calls[2], listener.calls[0]!.replace(/^LISTEN /, 'UNLISTEN '));
  assert.equal(listener.calls[3], listener.calls[1]!.replace(/^LISTEN /, 'UNLISTEN '));
  assert.ok(!listener.calls.includes('UNLISTEN *'));
});

test('list returns only currently acquired keys', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k1'], contextId: 'c1', workerId: 'w1', ttlMs: 1000 });
  expectAcquired(a);
  await s.acquire({ keys: ['k2'], contextId: 'c2', workerId: 'w2', ttlMs: 1000 });
  assert.deepEqual((await s.list()).sort(), ['k1', 'k2']);

  await s.release({ keys: ['k1'], contextId: 'c1', workerId: 'w1' });
  assert.deepEqual(await s.list(), ['k2']);
});

test('acquire and release sort keys for locking and return results in input order', async (t) => {
  const { store: s, pool, close } = await makeStore();
  t.after(() => close());
  const scripts: string[] = [];
  const original = pool.query.bind(pool);
  (pool as unknown as { query: (text: string, params?: unknown[]) => Promise<unknown> }).query = async (text, params) => {
    if (String(text).includes('/* drlock:')) scripts.push(String(text));
    return original(text, params);
  };

  const [b, a] = await s.acquire({ keys: ['b', 'a'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  assert.deepEqual(a.workers, ['worker']);
  assert.deepEqual(b.workers, ['worker']);
  const acquireScript = scripts.find((text) => text.includes('/* drlock:acquire */'))!;
  assert.ok(acquireScript.indexOf("E'a'") < acquireScript.indexOf("E'b'"));

  const [rb, ra] = await s.release({
    keys: ['b', 'a'],
    contextId: 'context',
    workerId: 'worker',
  });
  assert.equal(rb, 'ok');
  assert.equal(ra, 'ok');
  const releaseScript = scripts.find((text) => text.includes('/* drlock:release */'))!;
  assert.ok(releaseScript.indexOf("E'a'") < releaseScript.indexOf("E'b'"));
});

test('quotes and backslashes in keys, contexts, and workers are escaped safely', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());
  const key = `k'); DROP TABLE ${table}; -- \\`;
  const contextId = `ctx' OR '1'='1\\`;
  const workerId = `w'\\`;

  const [a] = await s.acquire({ keys: [key], contextId, workerId, ttlMs: 1000 });
  expectAcquired(a);
  assert.deepEqual(a.workers, [workerId]);
  const state = await s.getState(key);
  assert.equal(state?.contextId, contextId);

  const [rel] = await s.release({ keys: [key], contextId, workerId });
  assert.equal(rel, 'ok');
  const still = await pool.query(`SELECT to_regclass($1) IS NOT NULL AS present`, [table]);
  assert.equal(still.rows[0]?.present, true);
});

test('batch acquire/release handles multiple keys at once', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  const [a, b] = await s.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  assert.deepEqual((await s.list()).sort(), ['a', 'b']);

  const [ra, rb] = await s.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
  assert.deepEqual(await s.list(), []);
});

test('isolation guard: REPEATABLE READ is rejected by acquire and release', async (t) => {
  const { store: s, close } = await makeStore({ defaultIsolation: 'repeatable read' });
  t.after(() => close());
  const isIsolationError = (err: unknown): boolean =>
    err instanceof Error &&
    (err as { code?: string }).code === '0A000' &&
    /requires READ COMMITTED isolation/.test(err.message);
  await assert.rejects(s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 }), isIsolationError);
  await assert.rejects(s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' }), isIsolationError);
});

test('isolationLevel overrides a stricter pool default', async (t) => {
  const { store: s, close } = await makeStore({ defaultIsolation: 'repeatable read', isolationLevel: 'read committed' });
  t.after(() => close());

  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
});

test('isolationLevel read uncommitted is accepted (PG executes it as READ COMMITTED)', async (t) => {
  const { store: s, close } = await makeStore({ defaultIsolation: 'repeatable read', isolationLevel: 'read uncommitted' });
  t.after(() => close());

  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
});

test('isolation guard: READ UNCOMMITTED is accepted (treated as READ COMMITTED)', async (t) => {
  const { store: s, close } = await makeStore({ defaultIsolation: 'read uncommitted' });
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
});

const isSchemaError = (err: unknown): boolean => err instanceof SchemaValidationError;

test('gives up after maxAttempts and does not retry non-transient errors', async (t) => {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const real = new Pool(connection);
  const listener = new Client(connection);
  await listener.connect();
  let arm = false;
  let attempts = 0;
  let errorToThrow: unknown;
  const pool: PgPool = {
    query: (text, params) => {
      if (arm && text.includes('/* drlock:acquire */')) {
        attempts++;
        return Promise.reject(errorToThrow);
      }
      return real.query(text, params);
    },
    connect: () => real.connect(),
  };
  const store = new PostgresStore({ pool, listener, table, retryDelayMs: 0 });
  t.after(async () => {
    await store.close();
    await listener.end();
    await real.end();
  });
  await store.createSchema();
  arm = true;

  errorToThrow = Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' });
  await assert.rejects(store.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 }), /ECONNRESET/);
  assert.equal(attempts, 3);

  attempts = 0;
  errorToThrow = Object.assign(new Error('relation does not exist'), { code: '42P01' });
  await assert.rejects(store.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 }), /relation does not exist/);
  assert.equal(attempts, 1);
});

test('retries transient connection errors', async (t) => {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const real = new Pool(connection);
  const listener = new Client(connection);
  await listener.connect();
  let arm = false;
  let failures = 0;
  const pool: PgPool = {
    query: (text, params) => {
      if (arm && text.includes('/* drlock:acquire */')) {
        arm = false;
        failures++;
        return Promise.reject(Object.assign(new Error('read ECONNRESET'), { code: 'ECONNRESET' }));
      }
      return real.query(text, params);
    },
    connect: () => real.connect(),
  };
  const store = new PostgresStore({ pool, listener, table, retryDelayMs: 0 });
  t.after(async () => {
    await store.close();
    await listener.end();
    await real.end();
  });
  await store.createSchema();
  arm = true;

  const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  assert.equal(failures, 1);

  const [rel] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
});

test('rejects unsafe or overlong table/channel identifiers', async (t) => {
  const pool = new Pool(connection);
  t.after(async () => { await pool.end(); });
  const listener = new Client(connection);
  await listener.connect();
  t.after(async () => { await listener.end(); });

  assert.throws(() => new PostgresStore({ pool, listener, table: 'locks; DROP TABLE x' }), /invalid table/);
  assert.throws(() => new PostgresStore({ pool, listener, table: 'a.b.c' }), /invalid table/);
  assert.throws(() => new PostgresStore({ pool, listener, channelPrefix: 'bad-channel' }), /invalid channelPrefix/);
  assert.throws(() => new PostgresStore({ pool, listener, channelPrefix: 'x'.repeat(31) }), /channelPrefix/);
});

test('validateSchema passes right after createSchema', async (t) => {
  const { store: s, close } = await makeStore();
  t.after(() => close());
  await s.validateSchema();
});

test('concurrent createSchema/migrateSchema serialize via the advisory lock', async (t) => {
  const table = `drlock_locks_${randomUUID().replaceAll('-', '')}`;
  const pool = new Pool(connection);
  const store = new PostgresStore({ pool, table });
  t.after(async () => {
    await store.close();
    await pool.end();
  });

  // Several workers starting at once: the per-table advisory lock serializes the
  // DDL instead of letting create/migrate race on the same schema.
  await Promise.all([store.createSchema(), store.createSchema()]);
  await Promise.all([store.migrateSchema(), store.migrateSchema()]);
  await store.validateSchema();

  const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
});

test('validateSchema detects table drift and migrateSchema repairs it', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());

  await pool.query(`ALTER TABLE ${table} ADD COLUMN extra TEXT`);
  await assert.rejects(s.validateSchema(), isSchemaError);
  await s.migrateSchema();
  await s.validateSchema();

  await pool.query(`DROP TABLE ${table}`);
  await assert.rejects(s.validateSchema(), isSchemaError);
  await s.migrateSchema();
  await s.validateSchema();

  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
});

test('validateSchema detects a wrongly defined expiry index and migrateSchema repairs it', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());

  await pool.query(`DROP INDEX ${table}_expires_idx`);
  await pool.query(`CREATE INDEX ${table}_expires_idx ON ${table} (lock_key)`);
  await assert.rejects(s.validateSchema(), isSchemaError);
  await s.migrateSchema();
  await s.validateSchema();

  const res = await pool.query(
    `SELECT a.attname AS column_name
       FROM pg_index i
       JOIN pg_class c ON c.oid = i.indexrelid
       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
      WHERE c.oid = to_regclass($1)`,
    [`${table}_expires_idx`],
  );
  assert.deepEqual(res.rows.map((r) => r.column_name), ['lock_expires_at']);
});

test('validateSchema detects a missing expiry index and migrateSchema restores it', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());

  await pool.query(`DROP INDEX ${table}_expires_idx`);
  await assert.rejects(s.validateSchema(), isSchemaError);
  await s.migrateSchema();
  await s.validateSchema();

  const res = await pool.query(`SELECT to_regclass($1) IS NOT NULL AS present`, [`${table}_expires_idx`]);
  assert.equal(res.rows[0]?.present, true);
});

test('validateSchema ignores legacy helper functions and migrateSchema drops them', async (t) => {
  const { store: s, pool, table, close } = await makeStore();
  t.after(() => close());

  await pool.query(`CREATE OR REPLACE FUNCTION ${table}_acquire(
    p_keys text[], p_ctx text, p_worker text, p_ttl bigint
  ) RETURNS int LANGUAGE sql AS 'SELECT 1'`);
  await s.validateSchema();
  await s.migrateSchema();
  await s.validateSchema();

  const res = await pool.query(`SELECT to_regprocedure($1) IS NOT NULL AS present`, [
    `${table}_acquire(text[],text,text,bigint)`,
  ]);
  assert.equal(res.rows[0]?.present, false);

  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
});
