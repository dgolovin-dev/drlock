// 05 — manual lease with `await using`.
// `await using` releases the lease when the enclosing scope exits (even on
// throw), so there is no try/finally. It is the low-level alternative to
// `runLocked`, which acquires and releases for you.
//
// acquire() must run inside a context — `runInContext` here, request middleware
// in a server — otherwise each call mints a fresh context id.
//
// Needs Node >= 23 (the `using` syntax); `examples/run.mjs` skips it on Node 22.
//
//   node --experimental-strip-types examples/05-redis-using/index.ts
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

await locks.runInContext('job:1', async () => {
  await using lease = await locks.acquire('player:7');
  const info = await locks.getLockInfo('player:7');
  console.log('holding player:7, workers =', info?.workers.length);
}); // <- the lease is released here, as the callback returns

console.log('released (no manual release call)');

await locks.close();
subscriberClient.disconnect();
client.disconnect();
await redis.stop();
