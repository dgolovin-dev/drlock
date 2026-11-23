// Plays "worker B" for cross-worker.test.ts (separate process, own workerId).
import { Redis } from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore } from '../src/redis.ts';

const [redisUrl, keysJson, ctxId, mode] = process.argv.slice(2);
const keys = JSON.parse(keysJson!) as string[];
const redis = new Redis(redisUrl!);
const store = new RedisStore({ client: redis, subscriber: redis.duplicate() });
const locks = new LockManager(store, { ttlMs: mode === 'crash' ? 100 : 30_000 });

const joins = mode === 'join' || mode === 'join-hold';
const contextId = joins ? ctxId! : `${ctxId}-other`;

await locks.runInContext(contextId, async () => {
  console.log('CHILD_WAITING');
  try {
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await locks.acquire(keys, { acquireTimeoutMs: mode === 'block' ? 1000 : 5000 });
    console.log('CHILD_ACQUIRED');
    if (mode === 'crash') process.exit(0); // no release: TTL must recover it
    if (mode === 'wait-hold' || mode === 'join-hold') {
      await new Promise((r) => setTimeout(r, 500));
    }
    await lease.release();
    console.log('CHILD_RELEASED');
  } catch {
    console.log('CHILD_TIMED_OUT');
  }
});

await locks.close();
process.exit(0);
