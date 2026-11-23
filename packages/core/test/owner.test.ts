import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LockManager } from '../src/lock-manager.ts';
import { MemoryStore } from '../src/memory.ts';

function makeLocks(): LockManager {
  return new LockManager(new MemoryStore());
}

test('getContextId is undefined outside a context', () => {
  const locks = makeLocks();
  assert.equal(locks.getContextId(), undefined);
});

test('runInContext joins an existing context by id', async () => {
  const locks = makeLocks();
  let seen: string | undefined;
  const result = await locks.runInContext('ctx-1', async () => {
    seen = locks.getContextId();
    return 42;
  });
  assert.equal(seen, 'ctx-1');
  assert.equal(result, 42);
  assert.equal(locks.getContextId(), undefined);
});

test('nested runInContext sees the same context (reentrancy)', async () => {
  const locks = makeLocks();
  await locks.runInContext('context-1', async () => {
    const outer = locks.getContextId();
    await locks.runInContext('context-1', async () => {
      assert.equal(locks.getContextId(), outer);
    });
  });
});

test('runInNewContext runs in a fresh context and does not leak to parent', () => {
  const locks = new LockManager(new MemoryStore(), { idGenerator: () => 'child-1' });
  let childId: string | undefined;
  locks.runInContext('parent', () => {
    locks.runInNewContext(() => {
      childId = locks.getContextId();
    });
    assert.equal(locks.getContextId(), 'parent');
  });
  assert.equal(childId, 'child-1');
});

test('runInContext without id runs in a fresh context', async () => {
  const locks = new LockManager(new MemoryStore(), { idGenerator: () => 'fresh-1' });
  let seen: string | undefined;
  const result = await locks.runInContext(async () => {
    seen = locks.getContextId();
    return 7;
  });
  assert.equal(seen, 'fresh-1');
  assert.equal(result, 7);
  assert.equal(locks.getContextId(), undefined);
});

test('runInContext without id nested warns when the outer context holds locks', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { idGenerator: () => 'fresh-1', logger });
  await locks.runInContext(async () => {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire('k');
    locks.runInContext(() => {});
    await lease.release();
  });
  assert.ok(warnings.some((w) => w.includes('deadlock')));
});

test('runInContext without id nested does not warn when no locks are acquired', () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { idGenerator: () => 'fresh-1', logger });
  locks.runInContext(() => {
    locks.runInContext(() => {});
  });
  assert.equal(warnings.length, 0);
});

test('runInContext without id nested warns when the outer context was joined', () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { idGenerator: () => 'fresh-1', logger });
  locks.runInContext('parent', () => {
    locks.runInContext(() => {});
  });
  assert.ok(warnings.some((w) => w.includes('deadlock')));
});

async function waitFor(cond: () => boolean, timeoutMs = 1000): Promise<void> {
  const start = Date.now();
  while (!cond()) {
    if (Date.now() - start > timeoutMs) throw new Error('waitFor timeout');
    await new Promise((r) => setTimeout(r, 5));
  }
}

test('runInNewContext from inside a acquired lock acquires the key after release (no deadlock)', async () => {
  const locks = makeLocks();
  const order: number[] = [];
  await locks.runInContext('ctx', async () => {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire('k');
    order.push(1);
    // fire-and-forget in a fresh context: must NOT reenter the acquired lock,
    // and must not deadlock — it acquires once the outer releases
    locks.runInNewContext(async () => {
      await locks.runLocked('k', async () => { order.push(3); });
    });
    order.push(2);
    await lease.release();
  });

  await waitFor(() => order.length === 3);
  assert.deepEqual(order, [1, 2, 3]);
});

test('runInNewContext passes a background rejection to onError', async () => {
  const locks = makeLocks();
  const seen: unknown[] = [];
  locks.runInNewContext(async () => {
    throw new Error('boom');
  }, (err) => { seen.push(err); });
  await waitFor(() => seen.length === 1);
  assert.ok(seen[0] instanceof Error);
  assert.equal((seen[0] as Error).message, 'boom');
});

test('runInNewContext logs a background rejection when no onError is given', async () => {
  const errors: string[] = [];
  const logger = { warn() {}, error: (m: string) => { errors.push(m); } };
  const locks = new LockManager(new MemoryStore(), { logger });
  locks.runInNewContext(async () => {
    throw new Error('boom');
  });
  await waitFor(() => errors.length === 1);
  assert.ok(errors[0]!.includes('runInNewContext'));
});

