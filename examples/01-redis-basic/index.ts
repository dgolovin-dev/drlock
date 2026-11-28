// 01 — mutual exclusion on one key.
// Two tasks take the same lock at once; the second waits for the first.
// Boots a throwaway Redis, so no external service is needed.
//
//   node --experimental-strip-types examples/01-redis-basic/index.ts
import { Redis } from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';
import { startEmbeddedRedis } from '../embedded.ts';

const redis = await startEmbeddedRedis();
const client = new Redis(redis.url);
const subscriberClient = client.duplicate();
const subscriber = new ReconnectingRedisSubscriber({ client: subscriberClient });
const locks = new LockManager(new RedisStore({ client, subscriber }), {
  ttlMs: 10_000,
  acquireTimeoutMs: 5_000,
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const start = Date.now();
const stamp = (label: string) => console.log(`${label} @ ${Date.now() - start}ms`);

await Promise.all([
  locks.runLocked('counter', async () => {
    stamp('A in');
    await sleep(300);
    stamp('A out');
  }),
  locks.runLocked('counter', async () => {
    stamp('B in');
    await sleep(300);
    stamp('B out');
  }),
]);

await locks.close();
subscriberClient.disconnect();
client.disconnect();
await redis.stop();
