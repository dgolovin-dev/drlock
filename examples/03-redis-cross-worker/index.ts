// 03 — cross-worker reentrancy: two managers (distinct worker ids) share one
// contextId. Worker B joins worker A's lock instead of blocking; a different
// context still contends and times out. Both workers share one throwaway Redis.
//
//   node --experimental-strip-types examples/03-redis-cross-worker/index.ts
import { Redis } from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';
import { startEmbeddedRedis } from '../embedded.ts';

const redis = await startEmbeddedRedis();

function makeWorker() {
  const client = new Redis(redis.url);
  const subscriberClient = client.duplicate();
  const subscriber = new ReconnectingRedisSubscriber({ client: subscriberClient });
  const locks = new LockManager(new RedisStore({ client, subscriber }), {
    ttlMs: 10_000,
    acquireTimeoutMs: 5_000,
  });
  return {
    locks,
    async close() {
      await locks.close();
      subscriberClient.disconnect();
      client.disconnect();
    },
  };
}

const a = makeWorker();
const b = makeWorker();
const ctx = 'job:42';

await a.locks.runInContext(ctx, async () => {
  await a.locks.runLocked('player:7', async () => {
    console.log('A holds player:7');

    // Worker B joins the same context: re-enters, does not block.
    await b.locks.runInContext(ctx, () =>
      b.locks.runLocked('player:7', async () => {
        console.log('B joined the SAME context (no block)');
      }),
    );

    // Worker B with a different context must contend while A still holds.
    await b.locks.runInContext('job:other', async () => {
      try {
        await b.locks.runLocked('player:7', { acquireTimeoutMs: 300 }, async () => {
          console.log('unexpected: a different context got the lock');
        });
      } catch (err) {
        console.log('different context correctly blocked:', err instanceof Error ? err.name : err);
      }
    });
  });
});

await a.close();
await b.close();
await redis.stop();
