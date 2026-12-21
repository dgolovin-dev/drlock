import { createHash } from 'node:crypto';
import { consoleLogger } from '@drlock/core';
import { LockSubscribeUnavailableError } from '@drlock/core';
import type { AcquireResult, LockState, LockStore, LockSubscription, Logger, ReleaseResult, StoreAcquireOptions, StoreReleaseOptions } from '@drlock/core';
import type { RedisCommandClient, RedisPipeline, RedisStoreLogFields, RedisStoreOptions, RedisSubscriber } from './types.ts';

const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_RETRY_DELAY_MS = 50;

// Lua scripts are atomic; `-- drlock:*` is a stable script tag.
// ACQUIRE keys [lockKey], args [contextId, workerId, ttlMs]. Returns 'busy' or
// ['ok', isNew, workersJson, pttlMs, ttlMs]. Re-adding a listed worker is
// idempotent; every write uses PX, and joins re-arm from PTTL.
const ACQUIRE = `-- drlock:acquire
local ttl = tonumber(ARGV[3])
local raw = redis.call('GET', KEYS[1])
local lock = raw and cjson.decode(raw) or nil
local pttl = lock and redis.call('PTTL', KEYS[1]) or nil
if not lock or pttl < 1 then
  local workers = {ARGV[2]}
  redis.call('SET', KEYS[1], cjson.encode({ctx = ARGV[1], ttl = ttl, workers = workers}), 'PX', ARGV[3])
  return {'ok', 1, cjson.encode(workers), ttl, ttl}
end
if lock.ctx == ARGV[1] then
  local workers = lock.workers or {}
  local found = false
  for _, w in ipairs(workers) do if w == ARGV[2] then found = true break end end
  if not found then table.insert(workers, ARGV[2]) end
  table.sort(workers)
  lock.workers = workers
  redis.call('SET', KEYS[1], cjson.encode(lock), 'PX', pttl)
  return {'ok', 0, cjson.encode(workers), pttl, lock.ttl}
end
return {'busy'}`;

// RELEASE keys [lockKey], args [contextId, workerId, channel]. Deletes and
// publishes when the last worker leaves; otherwise 'notFound'/'notOwner'.
const RELEASE = `-- drlock:release
local pttl = redis.call('PTTL', KEYS[1])
local raw = redis.call('GET', KEYS[1])
if pttl < 1 or not raw then return {'notFound'} end
local lock = cjson.decode(raw)
if lock.ctx ~= ARGV[1] then return {'notOwner'} end
local workers = lock.workers or {}
local index
for i, w in ipairs(workers) do if w == ARGV[2] then index = i break end end
if not index then return {'notOwner'} end
table.remove(workers, index)
if #workers == 0 then
  redis.call('PUBLISH', ARGV[3], 'released')
  redis.call('DEL', KEYS[1])
  return {'ok'}
end
lock.workers = workers
redis.call('SET', KEYS[1], cjson.encode(lock), 'PX', pttl)
return {'ok'}`;

// GET_STATE keys [lockKey]. Returns 'notFound' or
// ['ok', contextId, workersJson, pttlMs]; expiry is the key TTL.
const GET_STATE = `-- drlock:getState
local raw = redis.call('GET', KEYS[1])
if not raw then return {'notFound'} end
local lock = cjson.decode(raw)
local pttl = redis.call('PTTL', KEYS[1])
if pttl < 1 then return {'notFound'} end
return {'ok', lock.ctx, cjson.encode(lock.workers or {}), pttl}`;

// LIST args [lockPrefix]. Returns full keys under the prefix via SCAN (KEYS is
// unavailable on ElastiCache Serverless); exhausts the cursor inside Lua.
const LIST = `-- drlock:list
local cursor = '0'
local out = {}
repeat
  local res = redis.call('SCAN', cursor, 'MATCH', ARGV[1] .. '*', 'COUNT', 100)
  cursor = res[1]
  for _, k in ipairs(res[2]) do table.insert(out, k) end
until cursor == '0'
return out`;
type ScriptKind = 'acquire' | 'release' | 'getState' | 'list';

const SCRIPTS: Record<ScriptKind, { body: string; sha1: string }> = {
  acquire: { body: ACQUIRE, sha1: sha1(ACQUIRE) },
  release: { body: RELEASE, sha1: sha1(RELEASE) },
  getState: { body: GET_STATE, sha1: sha1(GET_STATE) },
  list: { body: LIST, sha1: sha1(LIST) },
};

type EvalArray = (string | number)[];

interface EvalCall {
  numKeys: number;
  keysAndArgs: (string | number)[];
}

function sha1(script: string): string {
  return createHash('sha1').update(script).digest('hex');
}

function toEvalArray(result: unknown): EvalArray {
  if (!Array.isArray(result)) throw new Error('Redis EVAL must return a flat array');
  return result as EvalArray;
}

function isNoScript(err: unknown): boolean {
  return err instanceof Error && /^NOSCRIPT/.test(err.message);
}

const TRANSIENT_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNABORTED',
  'ETIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETUNREACH',
]);

/** Retryable: connection drops and Redis "try again" replies. */
function isTransientRedisError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: string }).code;
  if (code && TRANSIENT_CODES.has(code)) return true;
  return (
    /^\s*(LOADING|BUSY|TRYAGAIN|CLUSTERDOWN|MASTERDOWN|READONLY)\b/.test(err.message) ||
    /Connection is closed|Connection is in closing state|Stream isn't writeable|MaxRetriesPerRequest/i.test(err.message)
  );
}

// Retry is not abortable: an ambiguous apply could orphan a lock until TTL.
// Abort happens in LockManager after the store returns.
function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseWorkers(value: unknown): string[] {
  const parsed = JSON.parse(String(value)) as unknown;
  if (!Array.isArray(parsed)) throw new Error('Redis EVAL returned malformed workers');
  return parsed.map(String).sort();
}

function unwrapReplies(replies: Array<[Error | null, unknown]>): EvalArray[] {
  return replies.map(([err, result]) => {
    if (err) throw err;
    return toEvalArray(result);
  });
}

/**
 * Redis store: atomic Lua acquire/release and Pub/Sub wakeup. Join is a worker
 * set in the JSON; records expire by Redis TTL and are deleted on release.
 * Multi-key calls pipeline when supported, else run sequentially.
 */
export class RedisStore implements LockStore {

  private readonly client: RedisCommandClient;
  private readonly subscriber?: RedisSubscriber;
  private readonly keyPrefix: string;
  private readonly channelPrefix: string;
  private readonly listeners = new Map<string, Set<() => void>>();
  private readonly readyChannels = new Set<string>();
  private readonly pendingSubscribes = new Map<string, Promise<void>>();
  private readonly loadedScripts = new Set<ScriptKind>();
  private readonly maxAttempts: number;
  private readonly retryDelayMs: number;
  private readonly logger: Logger<RedisStoreLogFields>;
  private handlerAttached = false;
  private reconnectUnsub: (() => void) | undefined;

  constructor(options: RedisStoreOptions) {
    this.client = options.client;
    this.subscriber = options.subscriber;
    this.keyPrefix = options.keyPrefix ?? 'drlock:';
    this.channelPrefix = options.channelPrefix ?? 'drlock:events:';
    this.maxAttempts = options.maxAttempts ?? DEFAULT_MAX_ATTEMPTS;
    this.retryDelayMs = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
    this.logger = options.logger ?? consoleLogger<RedisStoreLogFields>();
  }

  async acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]> {
    const { keys, contextId, workerId, ttlMs } = opts;
    if (keys.length === 0) return [];
    const now = Date.now();
    const results = await this.evalBatch(
      'acquire',
      keys.map((key) => ({
        numKeys: 1,
        keysAndArgs: [this.lockKey(key), contextId, workerId, ttlMs],
      })),
    );
    return results.map((raw): AcquireResult | null => {
      if (raw[0] !== 'ok') return null;
      return { isNew: Number(raw[1]) === 1, workers: parseWorkers(raw[2]), expiresAt: now + Number(raw[3]), ttlMs: Number(raw[4]) };
    });
  }

  async release(opts: StoreReleaseOptions): Promise<ReleaseResult[]> {
    const { keys, contextId, workerId } = opts;
    if (keys.length === 0) return [];
    const results = await this.evalBatch(
      'release',
      keys.map((key) => ({
        numKeys: 1,
        keysAndArgs: [this.lockKey(key), contextId, workerId, this.channelFor(key)],
      })),
    );
    return results.map((raw): ReleaseResult => (raw[0] === 'ok' ? 'ok' : raw[0] === 'notOwner' ? 'notOwner' : 'notFound'));
  }

  async getState(key: string): Promise<LockState | null> {
    const now = Date.now();
    const raw = await this.evalOne('getState', 1, this.lockKey(key));
    if (raw[0] !== 'ok') return null;
    return {
      contextId: String(raw[1]),
      workers: parseWorkers(raw[2]),
      expiresAt: now + Number(raw[3]),
    };
  }

  async list(): Promise<string[]> {
    const prefix = this.lockPrefix();
    const raw = await this.evalOne('list', 0, prefix);
    return raw.map((k) => String(k).slice(prefix.length));
  }

  async subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    if (!this.subscriber) {
      throw new LockSubscribeUnavailableError('RedisStore.subscribe() is unavailable: no subscriber is configured');
    }
    if (signal.aborted) return { awakePromise: Promise.resolve() };

    const subscriber = this.subscriber;
    const channel = this.channelFor(key);
    let set = this.listeners.get(channel);
    if (!set) {
      set = new Set();
      this.listeners.set(channel, set);
    }
    if (!this.handlerAttached) {
      subscriber.on('message', this.messageHandler);
      this.handlerAttached = true;
      this.reconnectUnsub = subscriber.onReconnect?.(this.reconnectHandler);
    }

    let resolveAwake!: () => void;
    const awakePromise = new Promise<void>((resolve) => { resolveAwake = resolve; });
    let cleanedUp = false;
    const onReleased = (): void => { cleanup(); resolveAwake(); };
    const onAbort = (): void => { cleanup(); resolveAwake(); };
    const cleanup = (): void => {
      if (cleanedUp) return;
      cleanedUp = true;
      set.delete(onReleased);
      signal.removeEventListener('abort', onAbort);
      if (set.size === 0) {
        if (this.listeners.get(channel) === set) this.listeners.delete(channel);
        this.deactivateChannelIfIdle(channel);
      }
    };

    set.add(onReleased);
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });

    let subscribePromise = this.pendingSubscribes.get(channel);
    if (subscribePromise === undefined && !this.readyChannels.has(channel)) {
      subscribePromise = this.startChannelSubscription(channel);
    }
    try {
      // Register the resolver before SUBSCRIBE so a racing event is not lost.
      if (subscribePromise !== undefined) await subscribePromise;
    } catch (err) {
      cleanup();
      throw err;
    }

    return { awakePromise };
  }

  async close(): Promise<void> {
    const channels = new Set<string>([...this.listeners.keys(), ...this.readyChannels]);
    this.listeners.clear();
    for (const channel of channels) {
      if (!this.readyChannels.delete(channel)) continue;
      try {
        await this.subscriber!.unsubscribe(channel);
      } catch (err) {
        this.logger.error(`unsubscribe failed for channel "${channel}"`, { channel, err });
      }
    }
    this.maybeDetachHandler();
  }

  private startChannelSubscription(channel: string): Promise<void> {
    const subscriber = this.subscriber!;
    const started = (async () => {
      await this.withRetry(() => subscriber.subscribe(channel));
      if (this.listeners.has(channel)) {
        this.readyChannels.add(channel);
        return;
      }
      // Listeners may have aborted/closed while SUBSCRIBE was in flight.
      try {
        await subscriber.unsubscribe(channel);
      } catch (err) {
        this.logger.error(`unsubscribe failed for channel "${channel}"`, { channel, err });
      }
      this.maybeDetachHandler();
    })();
    this.pendingSubscribes.set(channel, started);
    const clearPending = (): void => {
      if (this.pendingSubscribes.get(channel) === started) this.pendingSubscribes.delete(channel);
    };
    void started.then(clearPending, clearPending);
    return started;
  }

  private deactivateChannelIfIdle(channel: string): void {
    if (this.listeners.has(channel)) return;
    if (this.readyChannels.delete(channel)) {
      this.subscriber!.unsubscribe(channel).catch((err) => this.logger.error(`unsubscribe failed for channel "${channel}"`, { channel, err }));
    }
    this.maybeDetachHandler();
  }

  private maybeDetachHandler(): void {
    if (this.listeners.size === 0 && this.handlerAttached) {
      this.subscriber!.off('message', this.messageHandler);
      this.handlerAttached = false;
      this.reconnectUnsub?.();
      this.reconnectUnsub = undefined;
    }
  }

  private messageHandler = (channel: string, message: string): void => {
    if (message !== 'released') return;
    const set = this.listeners.get(channel);
    if (set) for (const cb of set) cb();
  };

  private reconnectHandler = (): void => {
    // SUBSCRIBE was lost: wake waiters to re-check; re-subscribe lazily.
    this.readyChannels.clear();
    for (const set of this.listeners.values()) for (const cb of set) cb();
  };

  /** Lock keys use a dedicated segment. */
  private lockPrefix(): string {
    return `${this.keyPrefix}locks:`;
  }

  private lockKey(key: string): string {
    return this.lockPrefix() + key;
  }

  private channelFor(key: string): string {
    return this.channelPrefix + key;
  }

  /**
   * Pipelines when possible, else runs sequentially. First call uses EVAL to
   * populate the script cache; later calls use EVALSHA when the client supports
   * it. NOSCRIPT retries only failed calls with EVAL.
   */
  private async evalBatch(kind: ScriptKind, calls: EvalCall[]): Promise<EvalArray[]> {
    if (calls.length === 0) return [];
    const def = SCRIPTS[kind];
    if (!this.client.pipeline) {
      const results: EvalArray[] = [];
      for (const call of calls) results.push(await this.evalOne(kind, call.numKeys, ...call.keysAndArgs));
      return results;
    }

    if (this.client.evalsha && this.loadedScripts.has(kind)) {
      const replies = await this.runPipeline((pipeline) => {
        if (!pipeline.evalsha) throw new Error('Redis pipeline does not support EVALSHA');
        for (const call of calls) pipeline.evalsha(def.sha1, call.numKeys, ...call.keysAndArgs);
      });
      if (!replies.some(([err]) => isNoScript(err))) return unwrapReplies(replies);
      this.loadedScripts.delete(kind);
      if (!replies.every(([err]) => isNoScript(err))) return this.retryNoScript(kind, calls, replies);
      // Whole batch missed: replay with EVAL below.
    }

    const replies = await this.runPipeline((pipeline) => {
      for (const call of calls) pipeline.eval(def.body, call.numKeys, ...call.keysAndArgs);
    });
    this.loadedScripts.add(kind);
    return unwrapReplies(replies);
  }

  /** Fresh pipeline per attempt; retries transient failures (at-least-once). */
  private async runPipeline(build: (pipeline: RedisPipeline) => void): Promise<Array<[Error | null, unknown]>> {
    const create = this.client.pipeline;
    if (!create) throw new Error('Redis client has no pipeline');
    return this.withRetry(async () => {
      const pipeline = create.call(this.client);
      build(pipeline);
      const replies = await pipeline.exec();
      if (!replies) throw new Error('Redis pipeline returned no replies');
      return replies;
    });
  }

  /** Retries only NOSCRIPT calls, preserving applied results. */
  private async retryNoScript(kind: ScriptKind, calls: EvalCall[], replies: Array<[Error | null, unknown]>): Promise<EvalArray[]> {
    const results: EvalArray[] = [];
    for (let i = 0; i < calls.length; i++) {
      const [err, result] = replies[i]!;
      const call = calls[i]!;
      if (isNoScript(err)) results.push(await this.evalOne(kind, call.numKeys, ...call.keysAndArgs));
      else if (err) throw err;
      else results.push(toEvalArray(result));
    }
    return results;
  }

  private async evalOne(kind: ScriptKind, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<EvalArray> {
    const def = SCRIPTS[kind];
    if (this.client.evalsha && this.loadedScripts.has(kind)) {
      try {
        return toEvalArray(await this.withRetry(() => this.client.evalsha!(def.sha1, numKeys, ...keysAndArgs)));
      } catch (err) {
        if (!isNoScript(err)) throw err;
        this.loadedScripts.delete(kind);
      }
    }
    const result = toEvalArray(await this.withRetry(() => this.client.eval(def.body, numKeys, ...keysAndArgs)));
    this.loadedScripts.add(kind);
    return result;
  }

  /** Retries only transient errors (not outcomes/NOSCRIPT). */
  private async withRetry<T>(fn: () => Promise<T>): Promise<T> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await fn();
      } catch (err) {
        if (attempt >= this.maxAttempts || !isTransientRedisError(err)) throw err;
        // At-least-once: a partially applied call may run again.
        this.logger.warn(
          `retrying Redis operation after transient error (attempt ${attempt}/${this.maxAttempts}); at-least-once: a partially executed command/pipeline may be applied again`,
          { err },
        );
        await sleep(this.retryDelayMs * 2 ** (attempt - 1));
      }
    }
  }
}



