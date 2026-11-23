import type { Logger } from '@drlock/core';

/** `RedisStore` log fields. */
export interface RedisStoreLogFields {
  channel?: string;
  err?: unknown;
}

/** ioredis-compatible pipeline: queue evals, then `exec()` in one round-trip. */
export interface RedisPipeline {
  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline;
  /** Optional cached-script call by SHA1. */
  evalsha?(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): RedisPipeline;
  exec(): Promise<Array<[Error | null, unknown]> | null>;
}

/** Minimal Redis command surface, matching ioredis `eval(script, numKeys, ...)`; adapt other drivers. */
export interface RedisCommandClient {
  eval(script: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown>;
  /** Optional cached-script call by SHA1. */
  evalsha?(sha1: string, numKeys: number, ...keysAndArgs: (string | number)[]): Promise<unknown>;
  /** Optional batching; without it, multi-key calls run sequentially. */
  pipeline?(): RedisPipeline;
}

/** Raw ioredis-style SUBSCRIBE surface used by the reconnect adapter. */
export interface RedisSubscriberClient {
  subscribe(channel: string): Promise<unknown>;
  unsubscribe(channel: string): Promise<unknown>;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
  off(event: 'message', listener: (channel: string, message: string) => void): unknown;
  on(event: 'ready', listener: () => void): unknown;
  off(event: 'ready', listener: () => void): unknown;
  on(event: 'error', listener: (err: Error) => void): unknown;
  off(event: 'error', listener: (err: Error) => void): unknown;
}

/** Minimal SUBSCRIBE connection (ioredis-compatible). */
export interface RedisSubscriber {
  subscribe(channel: string): Promise<unknown>;
  unsubscribe(channel: string): Promise<unknown>;
  on(event: 'message', listener: (channel: string, message: string) => void): unknown;
  off(event: 'message', listener: (channel: string, message: string) => void): unknown;
  /** On reconnect, resolve active subscriptions; returns unsubscribe. */
  onReconnect?(listener: () => void): () => void;
}

export interface ReconnectingRedisSubscriberOptions {
  /** Raw ioredis-compatible client; ioredis owns reconnect/resubscribe. */
  client: RedisSubscriberClient;
  /** Subscriber error logger. */
  logger?: Logger<RedisStoreLogFields>;
}

export interface RedisStoreOptions {
  client: RedisCommandClient;
  /** Dedicated SUBSCRIBE connection; omit for polling-only. */
  subscriber?: RedisSubscriber;
  /** Lock namespace: `<keyPrefix>locks:<key>`; default `drlock:`. */
  keyPrefix?: string;
  /** Pub/Sub channel prefix; default `drlock:events:`. */
  channelPrefix?: string;
  /** Background-error logger. */
  logger?: Logger<RedisStoreLogFields>;
  /** Attempts on transient errors; default 3. Retries are at-least-once. */
  maxAttempts?: number;
  /** Base retry delay in ms (doubles); default 50. */
  retryDelayMs?: number;
}

