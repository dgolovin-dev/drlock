import { consoleLogger } from '@drlock/core';
import type { Logger } from '@drlock/core';
import type { PgListenClient, PgListener, PgQueryResult, PostgresStoreLogFields, ReconnectingPgListenerOptions } from './types.ts';

const DEFAULT_RECONNECT_DELAY_MS = 100;
const DEFAULT_MAX_RECONNECT_DELAY_MS = 5000;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * LISTEN adapter over node-postgres: reconnects with backoff after
 * `error`/`end`, forwards notifications, and fires `onReconnect` when ready.
 */
export class ReconnectingPgListener implements PgListener {
  private readonly createClient: () => PgListenClient;
  private readonly logger: Logger<PostgresStoreLogFields>;
  private readonly reconnectDelayMs: number;
  private readonly maxReconnectDelayMs: number;
  private readonly notificationListeners = new Set<(msg: { channel: string; payload?: string }) => void>();
  private readonly reconnectListeners = new Set<() => void>();
  private client: PgListenClient | undefined;
  private reconnectDone: Promise<void> | undefined;
  private closed = false;

  constructor(options: ReconnectingPgListenerOptions) {
    this.createClient = options.createClient;
    this.logger = options.logger ?? consoleLogger<PostgresStoreLogFields>();
    this.reconnectDelayMs = options.reconnectDelayMs ?? DEFAULT_RECONNECT_DELAY_MS;
    this.maxReconnectDelayMs = options.maxReconnectDelayMs ?? DEFAULT_MAX_RECONNECT_DELAY_MS;
  }

  /** Opens the initial connection; call once before use. */
  async connect(): Promise<void> {
    if (this.reconnectDone) await this.reconnectDone;
    if (this.closed) throw new Error('ReconnectingPgListener is closed');
    if (this.client) return;
    await this.open(true);
  }

  query(text: string, params?: unknown[]): Promise<PgQueryResult> {
    return this.runQuery(text, params);
  }

  on(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): this {
    if (event === 'notification') this.notificationListeners.add(listener);
    return this;
  }

  off(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): this {
    if (event === 'notification') this.notificationListeners.delete(listener);
    return this;
  }

  onReconnect(listener: () => void): () => void {
    this.reconnectListeners.add(listener);
    return () => this.reconnectListeners.delete(listener);
  }

  /** Stops reconnecting and closes the connection. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.notificationListeners.clear();
    this.reconnectListeners.clear();
    const client = this.client;
    this.client = undefined;
    await client?.end().catch(() => {});
  }

  private async open(initial: boolean): Promise<void> {
    const client = this.createClient();
    client.on('notification', (msg) => {
      for (const cb of this.notificationListeners) cb(msg);
    });
    client.on('error', (err) => {
      if (this.client === client) this.handleDown(err);
    });
    client.on('end', () => {
      if (this.client === client) this.handleDown();
    });

    try {
      await client.connect();
    } catch (err) {
      await client.end().catch(() => {});
      throw err;
    }
    if (this.closed) {
      await client.end().catch(() => {});
      return;
    }

    this.client = client;
    if (!initial) for (const cb of this.reconnectListeners) cb();
  }

  private async runQuery(text: string, params?: unknown[]): Promise<PgQueryResult> {
    if (this.reconnectDone) await this.reconnectDone;
    if (this.closed) throw new Error('ReconnectingPgListener is closed');
    if (!this.client) throw new Error('ReconnectingPgListener is not connected');
    return this.client.query(text, params);
  }

  private handleDown(err?: unknown): void {
    if (this.closed || this.reconnectDone) return;
    const old = this.client;
    this.client = undefined;
    this.logger.warn('LISTEN connection lost; reconnecting', { err });
    void old?.end().catch(() => {});
    this.reconnectDone = this.reconnectLoop().finally(() => {
      this.reconnectDone = undefined;
    });
  }

  private async reconnectLoop(): Promise<void> {
    let delay = this.reconnectDelayMs;
    while (!this.closed) {
      await sleep(delay);
      if (this.closed) return;
      try {
        await this.open(false);
        return;
      } catch (err) {
        this.logger.warn('LISTEN reconnect failed', { err });
        delay = Math.min(delay * 2, this.maxReconnectDelayMs);
      }
    }
  }
}
