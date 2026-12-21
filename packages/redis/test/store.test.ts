import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Redis } from 'ioredis';
import { RedisStore } from '../src/redis.ts';
import type { RedisCommandClient, RedisPipeline, RedisSubscriber } from '../src/types.ts';
import { LockSubscribeUnavailableError } from '@drlock/core';
import { expectAcquired } from './helpers.ts';
import { startEmbeddedRedis } from './embedded-redis.ts';

/** ioredis subscriber wrapper: exposes reconnect events through the store's optional hook. */
class IoredisSubscriber implements RedisSubscriber {
  private readonly client: Redis;

  constructor(client: Redis) {
    this.client = client;
  }

  subscribe(channel: string): Promise<unknown> {
    return this.client.subscribe(channel);
  }

  unsubscribe(channel: string): Promise<unknown> {
    return this.client.unsubscribe(channel);
  }

  on(event: 'message', listener: (channel: string, message: string) => void): unknown {
    return this.client.on(event, listener);
  }

  off(event: 'message', listener: (channel: string, message: string) => void): unknown {
    return this.client.off(event, listener);
  }

  onReconnect(listener: () => void): () => void {
    this.client.on('reconnect', listener);
    return () => {
      this.client.off('reconnect', listener);
    };
  }

  emitReconnect(): void {
    this.client.emit('reconnect');
  }
}

class ControlledSubscriber implements RedisSubscriber {
  readonly calls: string[] = [];
  subscribeGate: Promise<void> | undefined;
  subscribeFailure: Error | undefined;
  subscribeStarted: (() => void) | undefined;
  private readonly messageListeners = new Set<(channel: string, message: string) => void>();

  async subscribe(channel: string): Promise<void> {
    this.calls.push(`subscribe:${channel}`);
    this.subscribeStarted?.();
    if (this.subscribeGate) await this.subscribeGate;
    if (this.subscribeFailure) throw this.subscribeFailure;
  }

  async unsubscribe(channel: string): Promise<void> {
    this.calls.push(`unsubscribe:${channel}`);
  }

  on(event: 'message', listener: (channel: string, message: string) => void): unknown {
    this.messageListeners.add(listener);
    return this;
  }

  off(event: 'message', listener: (channel: string, message: string) => void): unknown {
    this.messageListeners.delete(listener);
    return this;
  }

  onReconnect(): () => void {
    return () => {};
  }

  get messageListenerCount(): number {
    return this.messageListeners.size;
  }
}

const silentLogger = { warn() {}, error() {} };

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

/** Wraps a real client with counters to observe whether calls were pipelined. */
class CountingClient implements RedisCommandClient {
  readonly stats = { pipelines: 0, batchedEvals: 0, directEvals: 0 };
  private readonly client: Redis;

  constructor(client: Redis) {
    this.client = client;
  }

  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    this.stats.directEvals++;
    return this.client.eval(script, numKeys, ...keysAndArgs);
  }

  pipeline(): RedisPipeline {
    this.stats.pipelines++;
    const pipe = this.client.pipeline();
    const stats = this.stats;
    return {
      eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        stats.batchedEvals++;
        pipe.eval(script, numKeys, ...keysAndArgs);
        return this;
      },
      exec: () => pipe.exec(),
    };
  }
}

/** Real client plus EVAL/EVALSHA counters, to observe script-cache usage. */
class ShaClient implements RedisCommandClient {
  readonly stats = { eval: 0, evalsha: 0, pipeEval: 0, pipeEvalsha: 0 };
  private readonly client: Redis;

  constructor(client: Redis) {
    this.client = client;
  }

  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    this.stats.eval++;
    return this.client.eval(script, numKeys, ...keysAndArgs);
  }

  evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    this.stats.evalsha++;
    return this.client.evalsha(sha1, numKeys, ...keysAndArgs);
  }

  pipeline(): RedisPipeline {
    const pipe = this.client.pipeline();
    const stats = this.stats;
    return {
      eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        stats.pipeEval++;
        pipe.eval(script, numKeys, ...keysAndArgs);
        return this;
      },
      evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        stats.pipeEvalsha++;
        pipe.evalsha(sha1, numKeys, ...keysAndArgs);
        return this;
      },
      exec: () => pipe.exec(),
    };
  }
}

/** Simulates a partial cache miss: EVALSHA for one key returns NOSCRIPT (the real script is never sent). */
class PartialNoScriptClient implements RedisCommandClient {
  failKeySuffix: string | undefined;
  private readonly client: Redis;

  constructor(client: Redis) {
    this.client = client;
  }

  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    return this.client.eval(script, numKeys, ...keysAndArgs);
  }

  evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    return this.client.evalsha(sha1, numKeys, ...keysAndArgs);
  }

  pipeline(): RedisPipeline {
    const pipe = this.client.pipeline();
    const fakes = new Set<number>();
    const failSuffix = this.failKeySuffix;
    let index = 0;
    return {
      eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        index++;
        pipe.eval(script, numKeys, ...keysAndArgs);
        return this;
      },
      evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        const i = index++;
        if (failSuffix && String(keysAndArgs[0]).endsWith(failSuffix)) {
          fakes.add(i);
          pipe.ping(); // placeholder keeps reply indices aligned
        } else {
          pipe.evalsha(sha1, numKeys, ...keysAndArgs);
        }
        return this;
      },
      async exec() {
        const replies = await pipe.exec();
        if (!replies) return null;
        return replies.map((reply, i): [Error | null, unknown] =>
          fakes.has(i) ? [new Error('NOSCRIPT No matching script. Please use EVAL.'), null] : reply,
        );
      },
    };
  }
}

/** Fails the next pipeline exec once with a transient connection error, before anything is sent. */
class FlakyPipelineClient implements RedisCommandClient {
  failNextExec = false;
  alwaysFailWith: Error | null = null;
  execAttempts = 0;
  private readonly client: Redis;

  constructor(client: Redis) {
    this.client = client;
  }

  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    return this.client.eval(script, numKeys, ...keysAndArgs);
  }

  evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown> {
    return this.client.evalsha(sha1, numKeys, ...keysAndArgs);
  }

  pipeline(): RedisPipeline {
    const pipe = this.client.pipeline();
    const self = this;
    return {
      eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        pipe.eval(script, numKeys, ...keysAndArgs);
        return this;
      },
      evalsha(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline {
        pipe.evalsha(sha1, numKeys, ...keysAndArgs);
        return this;
      },
      async exec() {
        self.execAttempts++;
        if (self.alwaysFailWith) throw self.alwaysFailWith;
        if (self.failNextExec) {
          self.failNextExec = false;
          throw Object.assign(new Error('Connection is closed.'), { code: 'ECONNRESET' });
        }
        return pipe.exec();
      },
    };
  }
}

interface TestStore {
  store: RedisStore;
  client: Redis;
  prefix: string;
  subscriber: IoredisSubscriber;
  close: () => Promise<void>;
}

function makeStore(): TestStore {
  const namespace = randomUUID().replaceAll('-', '');
  const client = new Redis(redisUrl);
  const subscriberClient = new Redis(redisUrl);
  const subscriber = new IoredisSubscriber(subscriberClient);
  const prefix = `drlock:test:${namespace}:`;
  const store = new RedisStore({
    client,
    subscriber,
    keyPrefix: prefix,
    channelPrefix: `drlock:test:${namespace}:events:`,
  });
  return {
    store,
    client,
    prefix,
    subscriber,
    async close() {
      await store.close();
      subscriberClient.disconnect();
      client.disconnect();
    },
  };
}

test('acquire/release basics', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [r1] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r1);
  assert.equal(r1.isNew, true);
  assert.deepEqual(r1.workers, ['worker']);

  const acquired = await s.getState('k');
  assert.ok(acquired);
  assert.equal(acquired.contextId, 'context');

  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');

  const free = await s.getState('k');
  assert.equal(free, null);
});

test('acquire by the same worker is idempotent', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  const [r2] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r2);
  assert.equal(r2.isNew, false);
  assert.deepEqual(r2.workers, ['worker']);

  const [rel1] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel1, 'ok');
  assert.equal(await s.getState('k'), null);
  const [rel2] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel2, 'notFound');
});

test('join: same context across processes (workers) is reentrant', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processA', ttlMs: 1000 });
  expectAcquired(a);
  const [b] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processB', ttlMs: 5000 }); // join with a different TTL
  expectAcquired(b);
  assert.equal(b.ttlMs, a.ttlMs); // keeps the parent's initial TTL
  assert.deepEqual(b.workers, ['processA', 'processB']);

  const [relA] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processA' });
  assert.equal(relA, 'ok');
  const [relB] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processB' });
  assert.equal(relB, 'ok');
});

test('release by a different worker is notOwner', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  const [wrong] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h2' });
  assert.equal(wrong, 'notOwner');
  assert.deepEqual((await s.getState('k'))!.workers, ['h1']);
  const [ok] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(ok, 'ok');
});

test('different context is denied', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1000 });
  const [denied] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
  assert.equal(denied, null);
});

test('stale release after expiry is notOwner', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [c] = await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1 }); // expires almost immediately
  expectAcquired(c);
  await new Promise((r) => setTimeout(r, 5));
  const [d] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
  expectAcquired(d);

  const [rel] = await s.release({ keys: ['k'], contextId: 'contextA', workerId: 'h1' });
  assert.equal(rel, 'notOwner');
});

test('subscribe rejects without a subscriber', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const client = new Redis(redisUrl);
  const store = new RedisStore({ client, keyPrefix: `drlock:test:${namespace}:` });
  t.after(async () => {
    await store.close();
    client.disconnect();
  });

  const ac = new AbortController();
  await assert.rejects(store.subscribe('k', ac.signal), LockSubscribeUnavailableError);
});

test('subscribe resolves on release', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(rel, 'ok');
  await awakePromise;
});

test('subscribe resolves on abort', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  ac.abort();
  await awakePromise;
});

test('subscribe with a pre-aborted signal does not SUBSCRIBE', async () => {
  const subscriber = new ControlledSubscriber();
  const store = new RedisStore({
    client: {} as RedisCommandClient,
    subscriber,
    channelPrefix: 'ch:',
    logger: silentLogger,
  });
  const ac = new AbortController();
  ac.abort();
  const { awakePromise } = await store.subscribe('k', ac.signal);
  await awakePromise;
  assert.deepEqual(subscriber.calls, []);
  assert.equal(subscriber.messageListenerCount, 0);
  await store.close();
  assert.deepEqual(subscriber.calls, []);
});

test('abort while SUBSCRIBE is in flight unsubscribes after it completes', async () => {
  const subscriber = new ControlledSubscriber();
  let openGate!: () => void;
  subscriber.subscribeGate = new Promise<void>((resolve) => { openGate = resolve; });
  let started!: () => void;
  const startedPromise = new Promise<void>((resolve) => { started = resolve; });
  subscriber.subscribeStarted = started;
  const store = new RedisStore({
    client: {} as RedisCommandClient,
    subscriber,
    channelPrefix: 'ch:',
    logger: silentLogger,
  });
  const ac = new AbortController();
  const subscribePromise = store.subscribe('k', ac.signal);
  await startedPromise;
  ac.abort();
  openGate();
  const { awakePromise } = await subscribePromise;
  await awakePromise;
  assert.deepEqual(subscriber.calls, ['subscribe:ch:k', 'unsubscribe:ch:k']);
  assert.equal(subscriber.messageListenerCount, 0);
  await store.close();
  assert.deepEqual(subscriber.calls, ['subscribe:ch:k', 'unsubscribe:ch:k']);
});

test('failed SUBSCRIBE cleans up local listener state', async () => {
  const subscriber = new ControlledSubscriber();
  subscriber.subscribeFailure = new Error('subscribe failed');
  const store = new RedisStore({
    client: {} as RedisCommandClient,
    subscriber,
    channelPrefix: 'ch:',
    logger: silentLogger,
  });
  const ac = new AbortController();
  await assert.rejects(store.subscribe('k', ac.signal), /subscribe failed/);
  assert.deepEqual(subscriber.calls, ['subscribe:ch:k']);
  assert.equal(subscriber.messageListenerCount, 0);
  ac.abort();
  await store.close();
  assert.deepEqual(subscriber.calls, ['subscribe:ch:k']);
});

test('close unsubscribes only this store\'s channels', async () => {
  const subscriber = new ControlledSubscriber();
  const store = new RedisStore({
    client: {} as RedisCommandClient,
    subscriber,
    channelPrefix: 'ch:',
    logger: silentLogger,
  });
  const acA = new AbortController();
  const acB = new AbortController();
  await store.subscribe('a', acA.signal);
  await store.subscribe('b', acB.signal);
  await store.close();
  assert.deepEqual(subscriber.calls, [
    'subscribe:ch:a',
    'subscribe:ch:b',
    'unsubscribe:ch:a',
    'unsubscribe:ch:b',
  ]);
});

test('reserved-looking keys are ordinary lock keys', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['__sequence'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(a);
  assert.deepEqual(await s.list(), ['__sequence']);
  const [rel] = await s.release({ keys: ['__sequence'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');
  assert.deepEqual(await s.list(), []);
});

test('list returns only currently acquired keys', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [a] = await s.acquire({ keys: ['k1'], contextId: 'c1', workerId: 'w1', ttlMs: 1000 });
  expectAcquired(a);
  await s.acquire({ keys: ['k2'], contextId: 'c2', workerId: 'w2', ttlMs: 1000 });
  assert.deepEqual((await s.list()).sort(), ['k1', 'k2']);

  await s.release({ keys: ['k1'], contextId: 'c1', workerId: 'w1' });
  assert.deepEqual(await s.list(), ['k2']);
});

test('batch acquire/release handles multiple keys at once', async (t) => {
  const { store: s, close } = makeStore();
  t.after(() => close());
  const [a, b] = await s.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  assert.deepEqual((await s.list()).sort(), ['a', 'b']);

  const [ra, rb] = await s.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
  assert.deepEqual(await s.list(), []);
});

test('batch acquire/release in one pipeline round-trip', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new CountingClient(base);
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  const [a, b] = await store.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  assert.deepEqual(client.stats, { pipelines: 1, batchedEvals: 2, directEvals: 0 });

  const [ra, rb] = await store.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
  assert.deepEqual(client.stats, { pipelines: 2, batchedEvals: 4, directEvals: 0 });
});

test('scripts use EVALSHA after the first EVAL and recover from NOSCRIPT', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new ShaClient(base);
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  await store.acquire({ keys: ['a'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  assert.deepEqual(client.stats, { eval: 0, evalsha: 0, pipeEval: 1, pipeEvalsha: 0 });

  await store.acquire({ keys: ['b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  assert.deepEqual(client.stats, { eval: 0, evalsha: 0, pipeEval: 1, pipeEvalsha: 1 });

  await base.script('FLUSH');
  await store.acquire({ keys: ['c'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  assert.deepEqual(client.stats, { eval: 0, evalsha: 0, pipeEval: 2, pipeEvalsha: 2 });

  await store.acquire({ keys: ['d'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  assert.deepEqual(client.stats, { eval: 0, evalsha: 0, pipeEval: 2, pipeEvalsha: 3 });

  await store.getState('a');
  await store.getState('a');
  assert.equal(client.stats.eval, 1);
  assert.equal(client.stats.evalsha, 1);
});

test('retries a transient connection error without double-applying', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new FlakyPipelineClient(base);
  const warnings: string[] = [];
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
    retryDelayMs: 0,
    logger: { warn: (m) => { warnings.push(m); }, error() {} },
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  await store.acquire({ keys: ['warm'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  const before = client.execAttempts;
  client.failNextExec = true;

  const [a] = await store.acquire({ keys: ['k'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  assert.equal(client.execAttempts, before + 2);
  assert.ok(warnings.some((w) => w.includes('at-least-once')));

  const [rel] = await store.release({ keys: ['k'], contextId: 'context', workerId: 'w' });
  assert.equal(rel, 'ok');
});

test('gives up after maxAttempts (default 3) on persistent transient errors', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new FlakyPipelineClient(base);
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
    retryDelayMs: 0,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  client.alwaysFailWith = Object.assign(new Error('Connection is closed.'), { code: 'ECONNRESET' });
  await assert.rejects(store.acquire({ keys: ['k'], contextId: 'context', workerId: 'w', ttlMs: 1000 }), /Connection is closed/);
  assert.equal(client.execAttempts, 3);
});

test('does not retry non-transient errors', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new FlakyPipelineClient(base);
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
    retryDelayMs: 0,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  client.alwaysFailWith = new Error('ERR boom');
  await assert.rejects(store.acquire({ keys: ['k'], contextId: 'context', workerId: 'w', ttlMs: 1000 }), /ERR boom/);
  assert.equal(client.execAttempts, 1);
});

test('partial NOSCRIPT retries only the failed call (no double apply)', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client = new PartialNoScriptClient(base);
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  await store.acquire({ keys: ['warm'], contextId: 'context', workerId: 'w', ttlMs: 1000 });

  client.failKeySuffix = ':b';
  const [a, b] = await store.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);

  const [ra, rb] = await store.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
});

test('works without a pipeline (sequential fallback)', async (t) => {
  const namespace = randomUUID().replaceAll('-', '');
  const base = new Redis(redisUrl);
  const client: RedisCommandClient = { eval: (script, numKeys, ...keysAndArgs) => base.eval(script, numKeys, ...keysAndArgs) };
  const store = new RedisStore({
    client,
    keyPrefix: `drlock:test:${namespace}:`,
    channelPrefix: `drlock:test:${namespace}:events:`,
  });
  t.after(async () => {
    await store.close();
    base.disconnect();
  });

  const [a, b] = await store.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  const [ra, rb] = await store.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
});

test('reconnect resolves active subscriptions', async (t) => {
  const { store: s, subscriber, close } = makeStore();
  t.after(() => close());
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  subscriber.emitReconnect();
  await awakePromise;
});
