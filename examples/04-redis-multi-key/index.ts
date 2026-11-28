// 04 — all-or-nothing multi-key: transfer between two players atomically.
// Both keys are taken as one set, so a concurrent transfer cannot interleave.
//
//   node --experimental-strip-types examples/04-redis-multi-key/index.ts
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

const balances: Record<string, number> = { a: 100, b: 0 };

async function transfer(from: string, to: string, amount: number): Promise<void> {
  await locks.runLocked([`player:${from}`, `player:${to}`], async () => {
    const available = balances[from]!;
    if (available < amount) throw new Error(`insufficient balance for ${from}`);
    balances[from] = available - amount;
    balances[to] = balances[to]! + amount;
  });
}

await Promise.all([transfer('a', 'b', 30), transfer('a', 'b', 40)]);
console.log(balances); // { a: 30, b: 70 } — serialized, never interleaved

await locks.close();
subscriberClient.disconnect();
client.disconnect();
await redis.stop();
