// 05 — manual lease with `await using`: the lease is released automatically when
// the block exits, even on throw. This is the low-level alternative to
// `runLocked`, which wraps acquire/release for you.
//
// `await using` needs the `using` syntax (Node >= 23). On Node 22 it does not
// parse, so `examples/run.mjs` skips this example there; every other example runs
// on Node 22 too.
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

{
  await using lease = await locks.acquire('player:7');
  const info = await locks.getLockInfo('player:7');
  console.log('holding player:7, workers =', info?.workers.length);
} // <- lease.release() runs here automatically

console.log('released (no manual release call)');

await locks.close();
subscriberClient.disconnect();
client.disconnect();
await redis.stop();
