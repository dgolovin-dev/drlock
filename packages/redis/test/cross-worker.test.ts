import { before, after } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Redis } from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore } from '../src/redis.ts';
import { startEmbeddedRedis } from './embedded-redis.ts';
import { crossWorkerSuite, runWorker } from '../../../test-support/cross-worker-suite.ts';
import type { CrossWorkerHarness, CrossWorkerMode, CrossWorkerResult } from '../../../test-support/cross-worker-suite.ts';

const CHILD = fileURLToPath(new URL('./cross-worker.child.ts', import.meta.url));

let redisUrl: string;
let stopRedis: () => Promise<void>;

before(async () => {
  const embedded = await startEmbeddedRedis();
  redisUrl = embedded.url;
  stopRedis = embedded.stop;
});

after(async () => {
  await stopRedis();
});

function runChild(
  keys: string[],
  ctxId: string,
  mode: CrossWorkerMode,
  onOutput?: (line: string) => void,
): Promise<CrossWorkerResult> {
  return runWorker([CHILD, redisUrl, JSON.stringify(keys), ctxId, mode], onOutput);
}

crossWorkerSuite<void>('redis', {
  async setup() {
    const client = new Redis(redisUrl);
    const subscriber = new Redis(redisUrl);
    const store = new RedisStore({ client, subscriber });
    const locks = new LockManager(store, { ttlMs: 30_000 });
    return {
      locks,
      context: undefined,
      async close() {
        await locks.close();
        subscriber.disconnect();
        client.disconnect();
      },
    };
  },
  runChild: (_context, keys, ctxId, mode, onOutput) => runChild(keys, ctxId, mode, onOutput),
} satisfies CrossWorkerHarness<void>);
