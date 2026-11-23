import { consoleLogger } from '@drlock/core';
import type { Logger } from '@drlock/core';
import type { ReconnectingRedisSubscriberOptions, RedisStoreLogFields, RedisSubscriber, RedisSubscriberClient } from './types.ts';

/**
 * ioredis-compatible subscriber adapter: maps a post-initial `ready` to
 * `onReconnect` so waiters re-check state.
 */
export class ReconnectingRedisSubscriber implements RedisSubscriber {
  private readonly client: RedisSubscriberClient;
  private readonly logger: Logger<RedisStoreLogFields>;
  private readonly messageListeners = new Set<(channel: string, message: string) => void>();
  private readonly reconnectListeners = new Set<() => void>();
  private ready = false;

  constructor(options: ReconnectingRedisSubscriberOptions) {
    this.client = options.client;
    this.logger = options.logger ?? consoleLogger<RedisStoreLogFields>();
    this.client.on('message', this.onMessage);
    this.client.on('ready', this.onReady);
    this.client.on('error', this.onError);
  }

  subscribe(channel: string): Promise<unknown> {
    return this.client.subscribe(channel);
  }

  unsubscribe(channel: string): Promise<unknown> {
    return this.client.unsubscribe(channel);
  }

  on(event: 'message', listener: (channel: string, message: string) => void): this {
    if (event === 'message') this.messageListeners.add(listener);
    return this;
  }

  off(event: 'message', listener: (channel: string, message: string) => void): this {
    if (event === 'message') this.messageListeners.delete(listener);
    return this;
  }

  onReconnect(listener: () => void): () => void {
    this.reconnectListeners.add(listener);
    return () => this.reconnectListeners.delete(listener);
  }

  private onMessage = (channel: string, message: string): void => {
    for (const listener of this.messageListeners) listener(channel, message);
  };

  private onReady = (): void => {
    if (!this.ready) {
      this.ready = true;
      return;
    }
    for (const listener of this.reconnectListeners) listener();
  };

  private onError = (err: Error): void => {
    this.logger.warn('Redis subscriber connection error', { err });
  };
}
