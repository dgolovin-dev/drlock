// 02 — reentrancy: a nested runLocked for the same key re-enters the lock
// (same context) instead of deadlocking.
//
//   docker compose -f examples/docker-compose.yml up -d redis
//   node --experimental-strip-types examples/02-redis-reentrant/index.ts
import { Redis } from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';

const url = process.env.REDIS_URL ?? 'redis://localhost:6379';
const client = new Redis(url);
const subscriberClient = client.duplicate();
const subscriber = new ReconnectingRedisSubscriber({ client: subscriberClient });
const locks = new LockManager(new RedisStore({ client, subscriber }), {
  ttlMs: 10_000,
  acquireTimeoutMs: 5_000,
});

await locks.runLocked('player:7', async () => {
  console.log('outer holds player:7');
  await locks.runLocked('player:7', async () => {
    console.log('inner re-entered player:7 (no deadlock)');
  });
  console.log('outer continues after the inner release');
});

await locks.close();
subscriberClient.disconnect();
client.disconnect();
