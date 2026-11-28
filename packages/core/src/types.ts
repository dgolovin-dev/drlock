import type { Lease } from './lease.ts';
import type { LockAbortError, LockAcquireTimeoutError } from './lock-manager.ts';

/** Public lock-manager surface. */
export interface LockManagerApi {
  /** Current context id, or `undefined` outside a context. */
  getContextId(): string | undefined;

  /** Runs `fn` as context `id`; another process sharing the id joins the same holder. */
  runInContext<T>(id: string, fn: () => T): T;

  /** Runs `fn` in the current/fresh context; warns when a nested outer context may hold locks. */
  runInContext<T>(fn: () => T): T;

  /**
   * Fire-and-forget fresh context; errors go to `onError`, else the logger.
   * Returns `void` on purpose: awaiting fresh-context work while holding a lock
   * can deadlock, so do not await it directly or through an external promise.
   */
  runInNewContext(fn: () => void | Promise<void>, onError?: (error: unknown) => void): void;

  /**
   * Acquire, run `fn` in the lock context, release. `expirySignal` aborts if
   * the lease expires before release.
   * @throws {LockAcquireTimeoutError} acquire deadline exceeded.
   * @throws {LockAbortError} aborted while waiting.
   */
  runLocked<T>(keys: Key | Key[], fn: (expirySignal: AbortSignal) => Promise<T> | T): Promise<T>;
  runLocked<T>(keys: Key | Key[], opts: AcquireOptions, fn: (expirySignal: AbortSignal) => Promise<T> | T): Promise<T>;

  /**
   * Acquire and return a lease. Call inside a context; outside one, each call
   * gets a fresh id (contention, not reentry) and logs a warning.
   * @throws {LockAcquireTimeoutError} acquire deadline exceeded.
   * @throws {LockAbortError} aborted while waiting.
   */
  acquire(keys: Key | Key[], opts?: AcquireOptions): Promise<Lease>;

  /** Non-blocking acquire: `Lease`, or `undefined` when busy. Store errors/timeouts can still throw. */
  tryAcquire(keys: Key | Key[], opts?: AcquireOptions): Promise<Lease | undefined>;

  /** Live lock info, or `null` when free. */
  getLockInfo(key: Key): Promise<LockInfo | null>;

  /** Live lock info keyed by lock key. */
  getLockInfoAll(): Promise<Record<string, LockInfo>>;

  /** Resolves when this manager holds no locks; `timeoutMs` warns and returns. */
  waitAllReleased(timeoutMs?: number): Promise<void>;

  /** Force-release local locks (best effort), clear state, close store; bounded by `timeoutMs`. */
  close(timeoutMs?: number): Promise<void>;
}

export type Key = string;

export type IdGenerator = () => string;

export type ReleaseOnNotOwner = 'throw' | 'ignore' | 'warn';

/** `LockManager` log fields. */
export interface ManagerLogFields {
  key?: string;
  contextId?: string;
  err?: unknown;
  trace?: Record<string, unknown>;
  expiresAt?: number;
  now?: number;
}

/** `FileStore` log fields. */
export interface FileStoreLogFields {
  dir?: string;
  file?: string;
  mutexFile?: string;
  err?: unknown;
}

/** Minimal logger; adapt pino/winston/etc. */
export interface Logger<F = Record<string, unknown>> {
  warn(message: string, fields?: F): void;
  error(message: string, fields?: F): void;
}

/** Stack frame for tracing/metrics. */
export interface CallSite {
  file: string;
  line: number;
  column: number;
  functionName?: string;
}

/** Duck-typed metrics reporter (Prometheus/OTel/etc.). */
export interface MetricsReporter {
  acquired?(event: { key: string; contextId: string; workerId: string; waitMs: number; ttlMs: number; trace: Record<string, unknown> }): void;
  released?(event: { key: string; contextId: string; workerId: string; durationMs: number; ttlMs: number; trace: Record<string, unknown> }): void;
  acquireFailed?(event: { key: string; contextId: string; workerId: string; reason: 'timeout' | 'error'; trace: Record<string, unknown> }): void;
}

export interface AcquireOptions {
  ttlMs?: number;
  acquireTimeoutMs?: number;
  abortSignal?: AbortSignal;
  /** Merged over the manager's `captureTrace`. */
  trace?: Record<string, unknown>;
}

export interface LockInfo {
  contextId: string;
  /** Workers holding the lock. */
  workers: string[];
  expiresAt: number;
  remainingMs: number;
  acquiredInThisContext: boolean;
}

export interface LockManagerOptions {
  acquireTimeoutMs?: number;
  ttlMs?: number;
  pollIntervalMs?: number;
  idGenerator?: IdGenerator;
  /** Trace factory; defaults to call stack + call site. */
  captureTrace?: () => Record<string, unknown>;
  logger?: Logger<ManagerLogFields>;
  reporter?: MetricsReporter;
}

/** `LockStore.acquire` arguments. */
export interface StoreAcquireOptions {
  keys: string[];
  contextId: string;
  workerId: string;
  ttlMs: number;
}

/** `LockStore.release` arguments. */
export interface StoreReleaseOptions {
  keys: string[];
  contextId: string;
  workerId: string;
}

export interface LockSubscription {
  /** Resolves on release, reconnect, or `signal` abort. */
  awakePromise: Promise<void>;
}

/**
 * Atomic storage over `{ contextId, workers }`. `workerId` is unique per
 * manager/process: re-acquire is idempotent, one release removes that worker.
 */
export interface LockStore {
  /** Batch acquire; `null` means busy. Results match input order. */
  acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]>;

  /** Batch release; removes only the caller's worker. Results match input order. */
  release(opts: StoreReleaseOptions): Promise<ReleaseResult[]>;

  /**
   * Registers a wakeup hint. The returned promise resolves when the
   * subscription is active; `awakePromise` resolves on release, reconnect
   * (redis/postgres), or `signal` abort. Callers still re-check state. `signal`
   * is required and unsubscribes. Without a wakeup backend, rejects with
   * `LockSubscribeUnavailableError` (the manager falls back to polling).
   */
  subscribe(key: string, signal: AbortSignal): Promise<LockSubscription>;

  /** Live state, or `null` when free (absent/expired). */
  getState(key: string): Promise<LockState | null>;

  /** Keys of currently acquired locks. */
  list(): Promise<string[]>;

  close(): Promise<void>;
}

/** `ttlMs` is the initial lease duration; `expiresAt` is epoch ms. */
export type AcquireResult = { isNew: boolean; workers: string[]; expiresAt: number; ttlMs: number };

export type ReleaseResult = 'ok' | 'notOwner' | 'notFound';

/** `expiresAt` is epoch ms. */
export type LockState = { contextId: string; workers: string[]; expiresAt: number };





