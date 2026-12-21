import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, readFile, rm, stat, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FileStore } from '../src/file.ts';
import { LockManager } from '../src/lock-manager.ts';
import { expectAcquired } from './helpers.ts';

async function makeStore(): Promise<{ store: FileStore; dir: string }> {
  const dir = await mkdtemp(path.join(tmpdir(), 'drlock-'));
  return { store: new FileStore({ dir }), dir };
}

test('acquire/release basics', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    const acquired = await store.getState('k');
    assert.ok(acquired);
    assert.equal(acquired.contextId, 'context');

    const [rel] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
    assert.equal(rel, 'ok');
    assert.equal(await store.getState('k'), null);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('acquire by the same worker is idempotent', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    const [b] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(b);
    assert.equal(b.isNew, false);
      assert.deepEqual(b.workers, ['h1']);

    const [rel1] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
    assert.equal(rel1, 'ok');
    assert.equal(await store.getState('k'), null);
    const [rel2] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
    assert.equal(rel2, 'notFound');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('different context is denied; stale lock is recovered', async () => {
  const { store, dir } = await makeStore();
  try {
    await store.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1000 });
    const [denied] = await store.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
    assert.equal(denied, null);

    const [stale] = await store.acquire({ keys: ['k2'], contextId: 'contextA', workerId: 'h1', ttlMs: 1 });
    expectAcquired(stale);
    await new Promise((r) => setTimeout(r, 5));
    const [re] = await store.acquire({ keys: ['k2'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
    expectAcquired(re);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('stale release after expiry is notOwner', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1 });
    expectAcquired(a);
    await new Promise((r) => setTimeout(r, 5));
    const [b] = await store.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
    const [rel] = await store.release({ keys: ['k'], contextId: 'contextA', workerId: 'h1' });
    assert.equal(rel, 'notOwner');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('list returns acquired keys', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    assert.deepEqual(await store.list(), ['k']);
    await store.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
    assert.deepEqual(await store.list(), []);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('batch acquire/release handles multiple keys at once', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a, b] = await store.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    expectAcquired(b);
    assert.deepEqual((await store.list()).sort(), ['a', 'b']);

    const [ra, rb] = await store.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'h1' });
    assert.equal(ra, 'ok');
    assert.equal(rb, 'ok');
    assert.deepEqual(await store.list(), []);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('release by a different worker is notOwner', async () => {
  const { store, dir } = await makeStore();
  try {
    await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
    const [wrong] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'h2' });
    assert.equal(wrong, 'notOwner');
    assert.deepEqual((await store.getState('k'))!.workers, ['h1']);
    const [ok] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
    assert.equal(ok, 'ok');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('cross-process join: two workers sharing a context id hold the lock reentrantly', async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'drlock-'));
  const storeA = new FileStore({ dir });
  const storeB = new FileStore({ dir });
  try {
    const [a] = await storeA.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'worker-A', ttlMs: 1000 });
    expectAcquired(a);

    // A second store/worker joins the same context.
    const [b] = await storeB.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'worker-B', ttlMs: 1000 });
    expectAcquired(b);
    assert.equal(b.isNew, false);
      assert.deepEqual(b.workers, ['worker-A', 'worker-B']);

    const acquired = await storeB.getState('k');
    assert.ok(acquired);
    assert.deepEqual(acquired.workers, ['worker-A', 'worker-B']);

    // B's release leaves A holding the lock.
    const [relB] = await storeB.release({ keys: ['k'], contextId: 'ctx', workerId: 'worker-B' });
    assert.equal(relB, 'ok');

    // A's release frees it.
    const [relA] = await storeA.release({ keys: ['k'], contextId: 'ctx', workerId: 'worker-A' });
    assert.equal(relA, 'ok');
    assert.equal(await storeA.getState('k'), null);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('corrupt lockfile self-heals on acquire', async () => {
  const { store, dir } = await makeStore();
  try {
    const file = path.join(dir, `${Buffer.from('k').toString('base64url')}.lock`);
    await writeFile(file, '{corrupt');

    const [a] = await store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    await store.release({ keys: ['k'], contextId: 'ctx', workerId: 'h1' });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('sweep removes stale mutexes and expired/corrupt lockfiles', async () => {
  const { store, dir } = await makeStore();
  try {
    const [live] = await store.acquire({ keys: ['live'], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(live);

    // Expired lock.
    const [exp] = await store.acquire({ keys: ['exp'], contextId: 'ctx', workerId: 'h1', ttlMs: 1 });
    expectAcquired(exp);
    await new Promise((r) => setTimeout(r, 5));

    // Corrupt lockfile.
    await writeFile(path.join(dir, 'bad.lock'), '{not json');

    // Stale mutex (older than MUTEX_STALE_MS).
    const staleMutex = path.join(dir, 'dead.lock.mutex');
    await writeFile(staleMutex, '');
    const past = new Date(Date.now() - 20_000);
    await utimes(staleMutex, past, past);

    await store.sweep();

    assert.deepEqual(await store.list(), ['live']);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});




test('a mutex replaced by another owner is not deleted on exit', async () => {
  const { store, dir } = await makeStore();
  try {
    const mutex = path.join(dir, 'x.lock.mutex');
    const internals = store as unknown as { withMutex<T>(file: string, fn: () => Promise<T>): Promise<T> };
    await internals.withMutex(mutex, async () => {
      await rm(mutex, { force: true });
      await writeFile(mutex, 'other-owner');
    });
    assert.equal(await readFile(mutex, 'utf8'), 'other-owner');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('atomic writes leave no temp files behind', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    await store.release({ keys: ['k'], contextId: 'ctx', workerId: 'h1' });
    const leftovers = (await readdir(dir)).filter((name) => name.includes('.tmp-'));
    assert.deepEqual(leftovers, []);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('list uses the custom key decoder and skips expired lockfiles', async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'drlock-'));
  const store = new FileStore({
    dir,
    keyTransformer: (key) => Buffer.from(key).toString('hex'),
    keyUntransformer: (stored) => Buffer.from(stored, 'hex').toString(),
  });
  try {
    const [live] = await store.acquire({ keys: ['live'], contextId: 'ctx', workerId: 'w', ttlMs: 1000 });
    expectAcquired(live);
    assert.deepEqual(await store.list(), ['live']);

    const [expired] = await store.acquire({ keys: ['expired'], contextId: 'ctx', workerId: 'w', ttlMs: 1 });
    expectAcquired(expired);
    await new Promise((r) => setTimeout(r, 5));
    assert.deepEqual(await store.list(), ['live']);

    await store.release({ keys: ['live'], contextId: 'ctx', workerId: 'w' });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('FileStore requires both key codec functions', async () => {
  await assert.rejects(async () => new FileStore({ dir: '/tmp/x', keyTransformer: (k) => k }), /keyUntransformer/);
  await assert.rejects(async () => new FileStore({ dir: '/tmp/x', keyUntransformer: (s) => s }), /keyTransformer/);
});

test('join persists both workers on the same FileStore instance', async () => {
  const { store, dir } = await makeStore();
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'worker-A', ttlMs: 1000 });
    expectAcquired(a);
    const [b] = await store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'worker-B', ttlMs: 1000 });
    expectAcquired(b);
    assert.equal(b.isNew, false);
    assert.deepEqual(b.workers, ['worker-A', 'worker-B']);

    const [relA] = await store.release({ keys: ['k'], contextId: 'ctx', workerId: 'worker-A' });
    assert.equal(relA, 'ok');
    const state = await store.getState('k');
    assert.ok(state);
    assert.deepEqual(state.workers, ['worker-B']);

    const [relB] = await store.release({ keys: ['k'], contextId: 'ctx', workerId: 'worker-B' });
    assert.equal(relB, 'ok');
    assert.equal(await store.getState('k'), null);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('unreadable lockfile does not look like a free lock', async () => {
  const { store, dir } = await makeStore();
  try {
    const file = path.join(dir, `${Buffer.from('k').toString('base64url')}.lock`);
    await mkdir(file);
    await assert.rejects(store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 }));
    await assert.rejects(store.getState('k'));
    await store.sweep();
    assert.equal((await stat(file)).isDirectory(), true);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('multi-key acquire rolls back earlier keys when a later key fails', async () => {
  const { store, dir } = await makeStore();
  try {
    const longKey = 'x'.repeat(400);
    await assert.rejects(
      store.acquire({ keys: ['ok', longKey], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 }),
      (err: NodeJS.ErrnoException) => err.code === 'ENAMETOOLONG',
    );
    assert.equal(await store.getState('ok'), null);
    const [next] = await store.acquire({ keys: ['ok'], contextId: 'other', workerId: 'h2', ttlMs: 1000 });
    expectAcquired(next);
    await store.release({ keys: ['ok'], contextId: 'other', workerId: 'h2' });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('default key encoding distinguishes unpaired surrogates from replacement characters', async () => {
  const { store, dir } = await makeStore();
  try {
    const loneSurrogate = '\ud800';
    const replacement = '\ufffd';
    const [a] = await store.acquire({ keys: [loneSurrogate], contextId: 'ctxA', workerId: 'w1', ttlMs: 1000 });
    expectAcquired(a);
    const [b] = await store.acquire({ keys: [replacement], contextId: 'ctxB', workerId: 'w2', ttlMs: 1000 });
    expectAcquired(b);
    assert.deepEqual((await store.list()).sort(), [loneSurrogate, replacement].sort());
    assert.equal((await store.getState(loneSurrogate))!.contextId, 'ctxA');
    assert.equal((await store.getState(replacement))!.contextId, 'ctxB');
    await store.release({ keys: [loneSurrogate], contextId: 'ctxA', workerId: 'w1' });
    await store.release({ keys: [replacement], contextId: 'ctxB', workerId: 'w2' });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('getLockInfoAll keeps a __proto__ FileStore key as an own property', async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'drlock-'));
  const store = new FileStore({ dir });
  const locks = new LockManager(store, { ttlMs: 1000, logger: { warn() {}, error() {} } });
  try {
    const lease = await locks.runInContext('ctx', () => locks.acquire('__proto__'));
    const all = await locks.getLockInfoAll();
    assert.equal(Object.getPrototypeOf(all), Object.prototype);
    assert.deepEqual(Object.keys(all), ['__proto__']);
    assert.equal(JSON.parse(JSON.stringify(all)).__proto__.contextId, 'ctx');
    await lease.release();
  } finally {
    await locks.close();
    await rm(dir, { recursive: true, force: true });
  }
});

test('store directory, lock files, and mutex files use owner-only permissions', { skip: process.platform === 'win32' }, async () => {
  const root = await mkdtemp(path.join(tmpdir(), 'drlock-perm-'));
  const dir = path.join(root, 'nested', 'store');
  const store = new FileStore({ dir });
  try {
    const [a] = await store.acquire({ keys: ['k'], contextId: 'ctx', workerId: 'h1', ttlMs: 1000 });
    expectAcquired(a);
    const dirMode = (await stat(dir)).mode & 0o777;
    assert.equal(dirMode, 0o700);
    const lockName = (await readdir(dir)).find((name) => name.endsWith('.lock'));
    assert.ok(lockName);
    const lockMode = (await stat(path.join(dir, lockName))).mode & 0o777;
    assert.equal(lockMode, 0o600);

    const mutex = path.join(dir, 'm.lock.mutex');
    const internals = store as unknown as {
      withMutex<T>(file: string, fn: (assertOwned: () => Promise<void>) => Promise<T>): Promise<T>;
    };
    await internals.withMutex(mutex, async () => {
      const mutexMode = (await stat(mutex)).mode & 0o777;
      assert.equal(mutexMode, 0o600);
    });
    await store.release({ keys: ['k'], contextId: 'ctx', workerId: 'h1' });
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

test('manager watchdog force-releases an expired lockfile', async () => {
  const dir = await mkdtemp(path.join(tmpdir(), 'drlock-'));
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new FileStore({ dir });
  const locks = new LockManager(store, { ttlMs: 20, logger });
  try {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire('k');
    const start = Date.now();
    while (!warnings.some((w) => w.includes('ABNORMAL: lock'))) {
      if (Date.now() - start > 1000) throw new Error('watchdog timeout');
      await new Promise((r) => setTimeout(r, 5));
    }
    const files = (await readdir(dir)).filter((name) => name.endsWith('.lock'));
    assert.deepEqual(files, []);
    await lease.release();
  } finally {
    await locks.close();
    await rm(dir, { recursive: true, force: true });
  }
});
