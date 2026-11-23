import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { Redis } from 'ioredis';
import { ReconnectingRedisSubscriber } from '../src/reconnecting-subscriber.ts';
import type { RedisSubscriberClient } from '../src/types.ts';

class FakeClient {
  private readonly emitter = new EventEmitter();
  readonly subscribed: string[] = [];
  readonly unsubscribed: string[] = [];

  async subscribe(channel: string): Promise<unknown> {
    this.subscribed.push(channel);
    return 1;
  }

  async unsubscribe(channel: string): Promise<unknown> {
    this.unsubscribed.push(channel);
    return 1;
  }

  on(event: string, listener: (...args: any[]) => void): this {
    this.emitter.on(event, listener);
    return this;
  }

  off(event: string, listener: (...args: any[]) => void): this {
    this.emitter.off(event, listener);
    return this;
  }

  emit(event: string, ...args: unknown[]): void {
    this.emitter.emit(event, ...args);
  }
}

function asClient(client: FakeClient): RedisSubscriberClient {
  return client as unknown as RedisSubscriberClient;
}

// Compile-time check: ioredis satisfies the raw subscriber surface.
const ioredisFactory: () => RedisSubscriberClient = () => new Redis();
void ioredisFactory;

test('forwards messages and calls onReconnect after the second ready', async () => {
  const client = new FakeClient();
  const subscriber = new ReconnectingRedisSubscriber({ client: asClient(client), logger: { warn() {}, error() {} } });
  const messages: string[] = [];
  let reconnects = 0;
  const off = subscriber.onReconnect(() => { reconnects++; });
  subscriber.on('message', (channel, message) => messages.push(`${channel}:${message}`));

  client.emit('ready'); // initial
  assert.equal(reconnects, 0);
  client.emit('message', 'ch', 'one');
  client.emit('ready'); // reconnect
  assert.equal(reconnects, 1);
  client.emit('message', 'ch', 'two');
  assert.deepEqual(messages, ['ch:one', 'ch:two']);

  off();
  client.emit('ready');
  assert.equal(reconnects, 1);

  await subscriber.subscribe('ch');
  await subscriber.unsubscribe('ch');
  assert.deepEqual(client.subscribed, ['ch']);
  assert.deepEqual(client.unsubscribed, ['ch']);
});
