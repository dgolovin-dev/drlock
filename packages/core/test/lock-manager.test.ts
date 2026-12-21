import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { LockManager, LockAbortError, LockAcquireTimeoutError, LockReleaseError, LockManagerClosedError, LockSubscribeUnavailableError } from '../src/lock-manager.ts';
import { MemoryStore } from '../src/memory.ts';
import type { LockSubscription } from '../src/types.ts';

// Node 22's test runner cancels pending subtests once the event loop drains.
// Hold one ref'd timer so the library's unref()'d watchdog/timeout timers can fire.
const keepAlive = setTimeout(() => {}, 1 << 30);
after(() => clearTimeout(keepAlive));

function makeLocks(opts: Record<string, unknown> = {}): LockManager {
  return new LockManager(new MemoryStore(), { ttlMs: 1000, acquireTimeoutMs: 2000, ...opts });
}

class DelayedSubscribeStore extends MemoryStore {
  subscribeStarted = false;

  override subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    this.subscribeStarted = true;
    return new Promise((resolve) => {
      setTimeout(() => {
        void super.subscribe(key, signal).then(resolve);
      }, 25);
    });
  }
}

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 1000): Promise<void> {
  const start = Date.now();
  while (!(await predicate())) {
    if (Date.now() - start > timeoutMs) throw new Error('waitFor timeout');
    await new Promise((r) => setTimeout(r, 5));
  }
}

test('constructor rejects invalid timing options', () => {
  assert.throws(() => new LockManager(new MemoryStore(), { ttlMs: 0 }), /ttlMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { ttlMs: -1 }), /ttlMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { ttlMs: Number.NaN }), /ttlMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { acquireTimeoutMs: -1 }), /acquireTimeoutMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { acquireTimeoutMs: Number.NaN }), /acquireTimeoutMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { pollIntervalMs: 0 }), /pollIntervalMs/);
  assert.throws(() => new LockManager(new MemoryStore(), { pollIntervalMs: Number.NaN }), /pollIntervalMs/);
});

test('acquire rejects invalid per-call options and empty keys', async () => {
  const locks = makeLocks();
  await assert.rejects(locks.acquire('k', { ttlMs: 0 }), /ttlMs/);
  await assert.rejects(locks.acquire('k', { ttlMs: Number.NaN }), /ttlMs/);
  await assert.rejects(locks.acquire('k', { acquireTimeoutMs: -1 }), /acquireTimeoutMs/);
  await assert.rejects(locks.acquire([]), /keys/);
  await assert.rejects(locks.tryAcquire([]), /keys/);
  await assert.rejects(locks.runLocked([], async () => {}), /keys/);
});

test('close and waitAllReleased reject invalid timeouts', async () => {
  const locks = makeLocks();
  await assert.rejects(locks.waitAllReleased(-1), /waitAllReleased/);
  await assert.rejects(locks.close(Number.NaN), /close/);
  await locks.close();
});

test('runLocked runs the function and releases the lock', async () => {
  const locks = makeLocks();
  const result = await locks.runLocked('k', async () => 42);
  assert.equal(result, 42);
  const info = await locks.getLockInfo('k');
  assert.equal(info, null);
});

test('runLocked is reentrant within the same context', async () => {
  const locks = makeLocks();
  await locks.runLocked('k', async () => {
    await locks.runLocked('k', async () => {
      const info = await locks.getLockInfo('k');
      assert.ok(info);
      assert.equal(info.acquiredInThisContext, true);
    });
  });
  assert.equal(await locks.getLockInfo('k'), null);
});

test('two different contexts contend; join is reentrant', async () => {
  const locks = makeLocks();
  const leaseA = await locks.runInContext('contextX', () => locks.acquire('k'));
  const denied = await locks.runInContext('contextY', () => locks.tryAcquire('k'));
  assert.equal(denied, undefined);

  // Join: re-entry by the same context id.
  const leaseA2 = await locks.runInContext('contextX', () => locks.acquire('k'));
  await leaseA.release();
  assert.ok(await locks.getLockInfo('k'));
  await leaseA2.release();
  assert.equal(await locks.getLockInfo('k'), null);
});

test('multilock is all-or-nothing (rollback on partial failure)', async () => {
  const locks = makeLocks();
  const leaseB = await locks.runInContext('contextA', () => locks.acquire('b'));
  const result = await locks.runInContext('contextB', () => locks.tryAcquire(['a', 'b']));
  assert.equal(result, undefined);
  assert.equal(await locks.getLockInfo('a'), null);
  await leaseB.release();
});

test('multilock succeeds when all keys are free', async () => {
  const locks = makeLocks();
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire(['a', 'b']);
  assert.ok(lease);
  await lease.release();
  assert.equal(await locks.getLockInfo('a'), null);
  assert.equal(await locks.getLockInfo('b'), null);
});

test('acquire times out when the lock is acquired', async () => {
  const locks = makeLocks();
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  await assert.rejects(
    () => locks.runInContext('other', () => locks.acquire('k', { acquireTimeoutMs: 100 })),
    LockAcquireTimeoutError,
  );
  await lease.release();
});

test('acquire rejects immediately when the signal is already aborted', async () => {
  const locks = makeLocks();
  const ac = new AbortController();
  ac.abort();
  await assert.rejects(locks.acquire('k', { abortSignal: ac.signal }), LockAbortError);
  assert.deepEqual(await locks.getLockInfoAll(), {});
});

test('abort signal cancels a pending acquire', async () => {
  const locks = makeLocks({ acquireTimeoutMs: 5000 });
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  const ac = new AbortController();
  const pending = locks.runInContext('other', () => locks.acquire('k', { abortSignal: ac.signal }));
  ac.abort();
  await assert.rejects(pending, LockAbortError);
  await lease.release();
});

test('info reports acquiredInThisContext for the owning context', async () => {
  const locks = makeLocks();
  await locks.runInContext('contextX', async () => {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire('k');
    const info = await locks.getLockInfo('k');
    assert.ok(info);
    assert.equal(info.acquiredInThisContext, true);
    assert.equal(info.contextId, 'contextX');
    await lease.release();
  });
});

test('getLockInfoAll returns every acquired lock keyed by name', async () => {
  const locks = makeLocks();
  const a = await locks.runInContext('ctxA', () => locks.acquire('a'));
  const b = await locks.runInContext('ctxB', () => locks.acquire('b'));

  const all = await locks.getLockInfoAll();
  assert.deepEqual(Object.keys(all).sort(), ['a', 'b']);
  assert.ok(all['a']);
  assert.ok(all['b']);
  assert.equal(all['a']!.acquiredInThisContext, false);

  await a.release();
  await b.release();
  assert.deepEqual(await locks.getLockInfoAll(), {});
});

test('close with active locks force-releases them and wakes waitAllReleased', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new MemoryStore();
  const release = store.release.bind(store);
  let releases = 0;
  store.release = (opts) => {
    releases++;
    return release(opts);
  };
  const locks = new LockManager(store, { ttlMs: 1000, logger });
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  const idle = locks.waitAllReleased();
  await locks.close();
  await idle;
  assert.equal(releases, 1);
  assert.ok(warnings.some((w) => w.includes('force-releasing')));
  await lease.release();
});

test('waitAllReleased resolves with a warning on timeout', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { ttlMs: 1000, logger });
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  await locks.waitAllReleased(10);
  assert.ok(warnings.some((w) => w.includes('timed out')));
  await lease.release();
  await locks.close();
});

test('waiting rechecks state after the wakeup subscription is active', async () => {
  const store = new DelayedSubscribeStore();
  const locks = new LockManager(store, { ttlMs: 1000, acquireTimeoutMs: 1000, pollIntervalMs: 10_000 });
  const holder = await locks.runInContext('holder', () => locks.acquire('k'));
  const waiting = locks.runInContext('waiter', () => locks.acquire('k', { acquireTimeoutMs: 500 }));
  await waitFor(() => store.subscribeStarted);
  await holder.release();
  const lease = await waiting;
  await lease.release();
});

test('acquire falls back to polling when subscribe is unavailable', async () => {
  const errors: string[] = [];
  const logger = { warn() {}, error: (m: string) => { errors.push(m); } };
  const store = new MemoryStore();
  const [holder] = await store.acquire({ keys: ['k'], contextId: 'other', workerId: 'other', ttlMs: 1000 });
  assert.ok(holder);
  const polling = {
    acquire: store.acquire.bind(store),
    release: store.release.bind(store),
    getState: store.getState.bind(store),
    list: store.list.bind(store),
    close: async () => {},
    subscribe: async () => { throw new LockSubscribeUnavailableError(); },
  };
  const locks = new LockManager(polling, { ttlMs: 1000, acquireTimeoutMs: 500, pollIntervalMs: 10, logger });
  setTimeout(() => {
    void store.release({ keys: ['k'], contextId: 'other', workerId: 'other' });
  }, 30);

  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  await lease.release();
  await locks.close();
  assert.deepEqual(errors, []);
});

test('acquireTimeout bounds an in-flight store call and cleans up late success', async () => {
  const logger = { warn() {}, error() {} };
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  store.acquire = async (opts) => {
    const result = await acquire(opts);
    await gate;
    return result;
  };

  const locks = new LockManager(store, { ttlMs: 1000, acquireTimeoutMs: 10, logger });
  await assert.rejects(locks.acquire('k'), LockAcquireTimeoutError);
  openGate();
  await waitFor(async () => (await store.getState('k')) === null);
  await locks.close();
});

test('acquire in flight during close rejects with LockManagerClosedError', async () => {
  const logger = { warn() {}, error() {} };
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let started!: () => void;
  const startedPromise = new Promise<void>((resolve) => { started = resolve; });
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  store.acquire = async (opts) => {
    started();
    const result = await acquire(opts);
    await gate;
    return result;
  };

  const locks = new LockManager(store, { ttlMs: 1000, logger });
  const pending = locks.acquire('k');
  await startedPromise;
  await locks.close();
  openGate();
  await assert.rejects(pending, LockManagerClosedError);
});

test('close timeout warns and returns', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new MemoryStore();
  store.release = () => new Promise(() => {});
  const locks = new LockManager(store, { ttlMs: 1000, logger });
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  await locks.acquire('k');
  await locks.close(10);
  assert.ok(warnings.some((w) => w.includes('close() timed out')));
  await assert.rejects(locks.acquire('k'), /LockManager is closed/);
});

test('waitAllReleased after close returns with a warning', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { ttlMs: 1000, logger });
  await locks.close();
  await locks.waitAllReleased();
  assert.ok(warnings.some((w) => w.includes('after close')));
});

test('double release with throw rejects with LockReleaseError', async () => {
  const locks = makeLocks();
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  await lease.release();
  await assert.rejects(lease.release('throw'), LockReleaseError);
});

test('double release warns and is a no-op', async () => {
  const warnings: string[] = [];
  const locks = makeLocks({ logger: { warn: (m: string) => { warnings.push(m); }, error() {} } });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  await lease.release();
  await lease.release();
  assert.equal(await locks.getLockInfo('k'), null);
  assert.ok(warnings.some((w) => w.includes('already released')));
});

test('double release with ignore is silent', async () => {
  const warnings: string[] = [];
  const locks = makeLocks({ logger: { warn: (m: string) => { warnings.push(m); }, error() {} } });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  await lease.release();
  await lease.release('ignore');
  assert.equal(warnings.length, 0);
});

test('a stale lease does not release a newer holder in the same context', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = makeLocks({ ttlMs: 10, logger });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  await waitFor(async () => (await locks.getLockInfo('k')) === null);
  const newer = await locks.runInContext('ctx', () => locks.acquire('k'));
  await lease.release();
  assert.ok(await locks.getLockInfo('k'));
  assert.ok(warnings.some((w) => w.includes('stale')));
  await newer.release();
});

test('local reentry on an expired lease logs an abnormal warning', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { ttlMs: 20, logger });
  await locks.runInContext('ctx', async () => {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    await locks.acquire('k');
    const until = Date.now() + 40;
    while (Date.now() < until) { /* block the event loop so the watchdog cannot fire */ }
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire('k');
    await lease.release();
  });
  assert.ok(warnings.some((w) => w.includes('expired before reentry')));
});

test('a local reentry after lease expiry goes back to the store', async () => {
  const logger = { warn() {}, error() {} };
  const locks = new LockManager(new MemoryStore(), { ttlMs: 20, logger });
  const [firstExpiry, second, secondExpiry] = await locks.runInContext('ctx', async () => {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const first = await locks.acquire('k');
    const firstExpiry = (await locks.getLockInfo('k'))!.expiresAt;
    await new Promise((r) => setTimeout(r, 40));
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const second = await locks.acquire('k');
    const secondExpiry = (await locks.getLockInfo('k'))!.expiresAt;
    return [firstExpiry, second, secondExpiry] as const;
  });
  assert.ok(secondExpiry > firstExpiry);
  await second.release();
});

test('duration re-check warns when nested acquire requests a longer TTL', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const locks = new LockManager(new MemoryStore(), { ttlMs: 100, logger });
  await locks.runLocked('k', async () => {
    await locks.runLocked('k', { ttlMs: 500 }, async () => {});
  });
  assert.ok(warnings.some((w) => w.includes('longer TTL')));
});

test('duration re-check warns when a join (another worker) requests a longer TTL', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new MemoryStore();
  const locks = new LockManager(store, { ttlMs: 100, logger });
  const [first] = await store.acquire({ keys: ['k'], contextId: 'contextX', workerId: 'other-worker', ttlMs: 100 });
  assert.ok(first);
  const lease = await locks.runInContext('contextX', () => locks.acquire('k', { ttlMs: 500 }));
  await lease.release();
  assert.ok(warnings.some((w) => w.includes('longer TTL')));
});

test('lease expirySignal aborts when the lease expires', async () => {
  const locks = makeLocks({ ttlMs: 10, logger: { warn() {}, error() {} } });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  assert.equal(lease.expirySignal.aborted, false);
  await waitFor(() => lease.expirySignal.aborted);
  assert.equal(lease.expirySignal.aborted, true);
});

test('multilock expirySignal aborts when any acquired key expires', async () => {
  const locks = makeLocks({ ttlMs: 10, logger: { warn() {}, error() {} } });
  const lease = await locks.runInContext('ctx', () => locks.acquire(['a', 'b']));
  await waitFor(() => lease.expirySignal.aborted);
  assert.equal(lease.expirySignal.aborted, true);
});

test('runLocked passes an expirySignal that aborts on lease expiry', async () => {
  const locks = makeLocks({ ttlMs: 10, logger: { warn() {}, error() {} } });
  let signal: AbortSignal | undefined;
  await locks.runLocked('k', async (expirySignal) => {
    signal = expirySignal;
    await new Promise<void>((resolve) => {
      if (expirySignal.aborted) resolve();
      else expirySignal.addEventListener('abort', () => resolve(), { once: true });
    });
  });
  assert.ok(signal?.aborted);
});

test('watchdog releases an expired lock and logs an abnormal warning', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new MemoryStore();
  const release = store.release.bind(store);
  let releases = 0;
  store.release = (opts) => {
    releases++;
    return release(opts);
  };
  const locks = new LockManager(store, { ttlMs: 20, logger });
  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k');
  await waitFor(() => warnings.some((w) => w.includes('ABNORMAL: lock')));
  assert.equal(warnings.filter((w) => w.includes('ABNORMAL: lock')).length, 1);
  assert.equal(releases, 1);
  assert.equal(await locks.getLockInfo('k'), null);
  await lease.release();
  assert.equal(releases, 1);
  assert.equal(warnings.filter((w) => w.includes('stale')).length, 1);
});

test('concurrent runLocked calls on one key never overlap (mutual exclusion)', async () => {
  const locks = makeLocks();
  let active = 0;
  let maxActive = 0;
  const task = async () => {
    await locks.runLocked('k', async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await new Promise((r) => setTimeout(r, 10));
      active -= 1;
    });
  };
  await Promise.all(Array.from({ length: 5 }, task));
  assert.equal(maxActive, 1);
});

test('multilock dedupes repeated keys', async () => {
  const locks = makeLocks();
  await locks.runLocked(['a', 'a', 'a'], async () => {
    assert.equal((await locks.getLockInfo('a'))!.acquiredInThisContext, true);
  });
  assert.equal(await locks.getLockInfo('a'), null);
});

test('multilock converges instead of deadlocking with reverse-order key sets', async () => {
  const locks = makeLocks({ acquireTimeoutMs: 5000 });
  const p1 = locks.runLocked(['a', 'b'], async () => { await new Promise((r) => setTimeout(r, 10)); });
  const p2 = locks.runLocked(['b', 'a'], async () => { await new Promise((r) => setTimeout(r, 10)); });
  await Promise.all([p1, p2]); // both succeed — release-and-retry is deadlock-free
});

test('runLocked releases all keys when the callback throws', async () => {
  const locks = makeLocks();
  await assert.rejects(locks.runLocked(['a', 'b'], async () => { throw new Error('boom'); }), /boom/);
  assert.deepEqual(await locks.getLockInfoAll(), {});
});

test('non-overlapping key sets run concurrently, not serialized', async () => {
  const locks = makeLocks();
  const order: string[] = [];
  const p1 = locks.runLocked(['a', 'b'], async () => {
    await new Promise((r) => setTimeout(r, 30));
    order.push('ab');
  });
  const p2 = locks.runLocked(['c', 'd'], async () => {
    await new Promise((r) => setTimeout(r, 5));
    order.push('cd');
  });
  await Promise.all([p1, p2]);
  assert.deepEqual(order, ['cd', 'ab']); // p2 shares no keys and has a shorter delay
});

test('runLocked reenters a key acquired by a multilock in the same context', async () => {
  const locks = makeLocks();
  await locks.runInContext('ctx', async () => {
    await locks.runLocked(['a', 'b'], async () => {
      await locks.runLocked('a', async () => {
        assert.equal((await locks.getLockInfo('a'))!.acquiredInThisContext, true);
      });
    });
  });
});

test('TTLs above the setTimeout limit are rejected', async () => {
  assert.throws(() => new LockManager(new MemoryStore(), { ttlMs: 2_147_483_648 }), /ttlMs/);
  const locks = makeLocks();
  await assert.rejects(locks.acquire('k', { ttlMs: 2_147_483_648 }), /ttlMs/);
  await locks.close();
});

test('tryAcquire releases later results when an earlier key is busy', async () => {
  const locks = makeLocks();
  const held = await locks.runInContext('ctxA', () => locks.acquire('b'));
  const result = await locks.runInContext('ctxB', () => locks.tryAcquire(['b', 'a']));
  assert.equal(result, undefined);
  assert.equal(await locks.getLockInfo('a'), null);
  await held.release();
  await locks.close();
});

test('concurrent same-context acquires keep both holds until both release', async () => {
  const store = new MemoryStore();
  const locks = new LockManager(store, { ttlMs: 1000 });
  const [first, second] = await locks.runInContext('ctx', () => Promise.all([locks.acquire('k'), locks.acquire('k')]));
  await first.release();
  assert.ok(await locks.getLockInfo('k'));
  await second.release();
  assert.equal(await locks.getLockInfo('k'), null);
  await locks.close();
});

test('acquire waits for an in-flight release before reacquiring the key', async () => {
  const store = new MemoryStore();
  const release = store.release.bind(store);
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  let releaseStarted!: () => void;
  const started = new Promise<void>((resolve) => { releaseStarted = resolve; });
  let delayFirstRelease = true;
  store.release = async (opts) => {
    if (delayFirstRelease) {
      delayFirstRelease = false;
      releaseStarted();
      await gate;
    }
    return release(opts);
  };
  const locks = new LockManager(store, { ttlMs: 1000 });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  const releasing = lease.release();
  await started;
  let acquired = false;
  const nextPromise = locks.runInContext('ctx', () => locks.acquire('k')).then((next) => {
    acquired = true;
    return next;
  });
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(acquired, false);
  openGate();
  await releasing;
  const next = await nextPromise;
  assert.ok(await locks.getLockInfo('k'));
  await next.release();
  assert.equal(await locks.getLockInfo('k'), null);
  await locks.close();
});

test('watchdog release cannot delete a reacquired lock', async () => {
  const store = new MemoryStore();
  const release = store.release.bind(store);
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  let releaseStarted!: () => void;
  const started = new Promise<void>((resolve) => { releaseStarted = resolve; });
  let blockRelease = true;
  store.release = async (opts) => {
    if (blockRelease) {
      blockRelease = false;
      releaseStarted();
      await gate;
    }
    return release(opts);
  };
  const locks = new LockManager(store, { ttlMs: 10, logger: { warn() {}, error() {} } });
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  await started;
  const nextPromise = locks.runInContext('ctx', () => locks.acquire('k'));
  openGate();
  const next = await nextPromise;
  assert.ok(await locks.getLockInfo('k'));
  await next.release();
  assert.equal(await locks.getLockInfo('k'), null);
  await lease.release('ignore');
  await locks.close();
});

test('late acquire cleanup does not release a newer same-key hold', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  let calls = 0;
  store.acquire = async (opts) => {
    const result = await acquire(opts);
    if (++calls === 1) await gate;
    return result;
  };
  const locks = new LockManager(store, { ttlMs: 1000, acquireTimeoutMs: 10, logger: { warn() {}, error() {} } });
  await assert.rejects(locks.runInContext('ctx', () => locks.acquire('k')), LockAcquireTimeoutError);
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  openGate();
  await new Promise((r) => setTimeout(r, 20));
  assert.ok(await locks.getLockInfo('k'));
  await lease.release();
  assert.equal(await locks.getLockInfo('k'), null);
  await locks.close();
});

test('expired store acquire results are released instead of leased', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  store.acquire = async (opts) => (await acquire(opts)).map((res) => (res === null ? null : { ...res, expiresAt: Date.now() - 1 }));
  const locks = new LockManager(store, { ttlMs: 1000 });
  const lease = await locks.runInContext('ctx', () => locks.tryAcquire('k'));
  assert.equal(lease, undefined);
  assert.equal(await store.getState('k'), null);
  await locks.close();
});

test('a failed multi-key store acquire rolls back local reentry counts', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  store.acquire = async (opts) => {
    if (opts.keys.includes('b')) throw new Error('store down');
    return acquire(opts);
  };
  const locks = new LockManager(store, { ttlMs: 1000, acquireTimeoutMs: 100 });
  const lease = await locks.runInContext('ctx', () => locks.acquire('a'));
  await assert.rejects(locks.runInContext('ctx', () => locks.acquire(['a', 'b'])), /store down/);
  await lease.release();
  assert.equal(await locks.getLockInfo('a'), null);
  await locks.close();
});

test('getLockInfoAll keeps __proto__ as an own enumerable property', async () => {
  const locks = makeLocks();
  const lease = await locks.runInContext('ctx', () => locks.acquire('__proto__'));
  const all = await locks.getLockInfoAll();
  assert.equal(Object.getPrototypeOf(all), Object.prototype);
  assert.deepEqual(Object.keys(all), ['__proto__']);
  assert.ok(Object.hasOwn(all, '__proto__'));
  const parsed = JSON.parse(JSON.stringify(all)) as Record<string, { contextId: string }>;
  assert.ok(Object.hasOwn(parsed, '__proto__'));
  assert.equal(parsed['__proto__']!.contextId, 'ctx');
  await lease.release();
  await locks.close();
});

test('watchdog timer delay is clamped to Node setTimeout maximum', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  store.acquire = async (opts) => {
    const results = await acquire(opts);
    return results.map((res) => (res === null ? null : { ...res, expiresAt: Date.now() + 2_147_483_647 * 10 }));
  };
  const locks = new LockManager(store, { ttlMs: 1000, logger: { warn() {}, error() {} } });
  const lease = await locks.acquire('k');
  try {
    await new Promise((r) => setTimeout(r, 20));
    assert.equal(lease.expirySignal.aborted, false);
    assert.ok(await locks.getLockInfo('k'));
  } finally {
    await lease.release();
  }
  assert.equal(await store.getState('k'), null);
  await locks.close();
});

test('concurrent same-context acquire discards a stale delayed result and reacquires ownership', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let calls = 0;
  let openFirst!: () => void;
  const firstGate = new Promise<void>((resolve) => { openFirst = resolve; });
  let openSecond!: () => void;
  const secondGate = new Promise<void>((resolve) => { openSecond = resolve; });
  let secondStarted!: () => void;
  const secondStartedPromise = new Promise<void>((resolve) => { secondStarted = resolve; });
  store.acquire = async (opts) => {
    const call = ++calls;
    const result = await acquire(opts);
    if (call === 1) await firstGate;
    else if (call === 2) {
      secondStarted();
      await secondGate;
    }
    return result;
  };
  const locks = new LockManager(store, { ttlMs: 1000, acquireTimeoutMs: 1000, logger: { warn() {}, error() {} } });
  const firstPromise = locks.runInContext('ctx', () => locks.acquire('k'));
  const secondPromise = locks.runInContext('ctx', () => locks.acquire('k'));
  await secondStartedPromise;
  openFirst();
  const firstLease = await firstPromise;
  await firstLease.release();
  assert.equal(await store.getState('k'), null);
  openSecond();
  const secondLease = await secondPromise;
  assert.ok(await store.getState('k'));
  assert.equal(calls >= 3, true);
  await secondLease.release();
  assert.equal(await store.getState('k'), null);
  await locks.close();
});

test('expired store acquire result cleanup keeps a newer same-context lease owned', async () => {
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let calls = 0;
  let firstApplied!: () => void;
  const firstAppliedPromise = new Promise<void>((resolve) => { firstApplied = resolve; });
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  store.acquire = async (opts) => {
    const call = ++calls;
    const result = await acquire(opts);
    if (call === 1) {
      firstApplied();
      await gate;
      return result.map((res) => (res === null ? null : { ...res, expiresAt: Date.now() - 1 }));
    }
    return result;
  };
  const locks = new LockManager(store, { ttlMs: 1000, logger: { warn() {}, error() {} } });
  const first = locks.runInContext('ctx', () => locks.tryAcquire('k'));
  await firstAppliedPromise;
  const lease = await locks.runInContext('ctx', () => locks.acquire('k'));
  openGate();
  assert.equal(await first, undefined);
  assert.ok(await store.getState('k'));
  await lease.release();
  assert.equal(await store.getState('k'), null);
  await locks.close();
});

test('multi-key reentry fails when a local hit expires while awaiting the store', async () => {
  const warnings: string[] = [];
  const logger = { warn: (m: string) => { warnings.push(m); }, error() {} };
  const store = new MemoryStore();
  const acquire = store.acquire.bind(store);
  let bStarted!: () => void;
  const bStartedPromise = new Promise<void>((resolve) => { bStarted = resolve; });
  let openGate!: () => void;
  const gate = new Promise<void>((resolve) => { openGate = resolve; });
  store.acquire = async (opts) => {
    if (opts.keys.includes('b')) {
      bStarted();
      await gate;
    }
    return acquire(opts);
  };
  const locks = new LockManager(store, { ttlMs: 20, acquireTimeoutMs: 1000, logger });
  const leaseA = await locks.runInContext('ctx', () => locks.acquire('a'));
  const pending = locks.runInContext('ctx', () => locks.tryAcquire(['a', 'b']));
  await bStartedPromise;
  await waitFor(() => warnings.some((w) => w.includes('ABNORMAL: lock "a"')));
  openGate();
  assert.equal(await pending, undefined);
  assert.equal(await store.getState('a'), null);
  assert.equal(await store.getState('b'), null);
  await leaseA.release();
  await locks.close();
});


