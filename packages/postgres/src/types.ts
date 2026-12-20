import type { LockStore, Logger } from '@drlock/core';

/** `PostgresStore` log fields. */
export interface PostgresStoreLogFields {
  channel?: string;
  err?: unknown;
}

/** `LockStore` plus schema lifecycle. */
export interface PostgresStoreApi extends LockStore {
  /**
   * Creates the table if missing, rebuilds a wrong/missing expiry index, and
   * drops legacy helper functions; a drifted table needs `migrateSchema()`.
   */
  createSchema(): Promise<void>;

  /** Verifies the table and expiry index; throws `SchemaValidationError` with all mismatches. */
  validateSchema(): Promise<void>;

  /**
   * Replaces drifted objects, drops legacy helper functions, then validates. A
   * table rebuild drops its rows (in-flight locks are lost). Run from one worker
   * at startup; others validate.
   */
  migrateSchema(): Promise<void>;

  /** Deletes expired/orphan rows; returns the row count. */
  sweep(): Promise<number>;
}

/** node-postgres-compatible query result. */
export interface PgQueryResult {
  rows: Array<Record<string, unknown>>;
  rowCount: number | null;
}

/** Anything that runs a SQL query. */
export interface PgQueryable {
  query(text: string, params?: unknown[]): Promise<PgQueryResult>;
}

/** Checked-out node-postgres pool client. */
export interface PgPoolClient extends PgQueryable {
  release(): void;
}

/** Minimal node-postgres `Pool`. */
export interface PgPool extends PgQueryable {
  connect(): Promise<PgPoolClient>;
}

/** Raw node-postgres LISTEN client. */
export interface PgListenClient extends PgQueryable {
  connect(): Promise<unknown>;
  end(): Promise<unknown>;
  on(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown;
  off(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown;
  on(event: 'error', listener: (err: Error) => void): unknown;
  on(event: 'end', listener: () => void): unknown;
}

/** Dedicated LISTEN/NOTIFY connection. */
export interface PgListener extends PgQueryable {
  on(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown;
  off(event: 'notification', listener: (msg: { channel: string; payload?: string }) => void): unknown;
  /**
   * Called after a reconnect; returns unsubscribe. Raw `pg.Client` does not
   * reconnect, so provide a wrapper. Without it, wakeups fall back to polling.
   */
  onReconnect?(listener: () => void): () => void;
}

export interface ReconnectingPgListenerOptions {
  /** Creates a fresh client per connect/reconnect attempt. */
  createClient: () => PgListenClient;
  /** Reconnect-error logger. */
  logger?: Logger<PostgresStoreLogFields>;
  /** Initial reconnect delay (doubles); default 100 ms. */
  reconnectDelayMs?: number;
  /** Maximum reconnect delay; default 5000 ms. */
  maxReconnectDelayMs?: number;
}

export interface PostgresStoreOptions {
  /** Pool for commands/transactions. */
  pool: PgPool;
  /** Dedicated LISTEN connection; omit for polling-only. */
  listener?: PgListener;
  /** Lock table; default `drlock_locks` (may be `schema.table`). */
  table?: string;
  /** NOTIFY channel prefix; default `drlock`. */
  channelPrefix?: string;
  /** Background-error logger. */
  logger?: Logger<PostgresStoreLogFields>;
  /** Attempts on transient errors; default 3. Retries are at-least-once. */
  maxAttempts?: number;
  /** Base retry delay (doubles); default 50 ms. */
  retryDelayMs?: number;
  /**
   * `SET LOCAL` isolation around every query. `null`/omitted uses the connection
   * default, which must be READ COMMITTED/READ UNCOMMITTED (else SQLSTATE 0A000).
   */
  isolationLevel?: 'read committed' | 'read uncommitted' | null;
}


