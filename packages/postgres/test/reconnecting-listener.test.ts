import { test } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { Client } from 'pg';
import { ReconnectingPgListener } from '../src/reconnecting-listener.ts';
import type { PgListenClient, PgQueryResult } from '../src/types.ts';

class FakeClient {
  private readonly emitter = new EventEmitter();
  connected = false;
  queries = 0;

  async connect(): Promise<void> {
    this.connected = true;
  }

  async end(): Promise<void> {
    this.connected = false;
  }

  async query(): Promise<PgQueryResult> {
    this.queries++;
    return { rows: [], rowCount: 0 };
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

// Compile-time check: node-postgres Client satisfies the raw listener surface.
const pgClientFactory: () => PgListenClient = () => new Client();
void pgClientFactory;

function asPg(client: FakeClient): PgListenClient {
  return client as unknown as PgListenClient;
}

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 500 && !predicate(); i++) await new Promise((r) => setTimeout(r, 1));
  assert.ok(predicate());
}

test('reconnects after an error, forwards notifications, calls onReconnect', async () => {
  const clients: FakeClient[] = [];
  const listener = new ReconnectingPgListener({
    createClient: () => {
      const client = new FakeClient();
      clients.push(client);
      return asPg(client);
    },
    logger: { warn() {}, error() {} },
    reconnectDelayMs: 1,
    maxReconnectDelayMs: 1,
  });

  let reconnects = 0;
  const notifications: string[] = [];
  listener.onReconnect(() => { reconnects++; });
  listener.on('notification', (msg) => notifications.push(String(msg.payload)));

  await listener.connect();
  assert.equal(clients.length, 1);

  clients[0]!.emit('notification', { channel: 'c', payload: 'one' });
  clients[0]!.emit('error', new Error('boom'));

  await waitFor(() => clients.length === 2 && reconnects === 1);
  clients[1]!.emit('notification', { channel: 'c', payload: 'two' });
  assert.deepEqual(notifications, ['one', 'two']);

  await listener.close();
  assert.equal(clients[1]!.connected, false);
});

test('query waits for the reconnect and uses the new client', async () => {
  const clients: FakeClient[] = [];
  const listener = new ReconnectingPgListener({
    createClient: () => {
      const client = new FakeClient();
      clients.push(client);
      return asPg(client);
    },
    logger: { warn() {}, error() {} },
    reconnectDelayMs: 1,
    maxReconnectDelayMs: 1,
  });

  await listener.connect();
  clients[0]!.emit('end');
  await listener.query('LISTEN c');

  assert.equal(clients.length, 2);
  assert.equal(clients[1]!.queries, 1);
  await listener.close();
});
