import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { defaultCaptureTrace } from './call-site.ts';
import { Lease } from './lease.ts';
import { consoleLogger } from './logger.ts';
import type { AcquireOptions, AcquireResult, IdGenerator, LockManagerApi, Key, LockInfo, LockManagerOptions, LockStore, Logger, ManagerLogFields, MetricsReporter, ReleaseOnNotOwner, ReleaseResult } from './types.ts';

const DEFAULTS = {
  acquireTimeoutMs: 60_000,
  ttlMs: 10_000,
  pollIntervalMs: 5_000,
} as const;

/** Node's setTimeout treats delays above this as 1ms. */
const MAX_TIMER_MS = 2_147_483_647;

function assertPositiveMs(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value <= 0 || value > MAX_TIMER_MS) {
    throw new RangeError(`LockManager: ${name} must be a positive integer (ms) up to ${MAX_TIMER_MS}`);
  }
}

function assertNonNegativeMs(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMER_MS) {
    throw new RangeError(`LockManager: ${name} must be a non-negative integer (ms) up to ${MAX_TIMER_MS}`);
  }
}

export class LockAcquireTimeoutError extends Error {
  readonly key: string;

  constructor(key: string) {
    super(`Timed out acquiring lock "${key}"`);
    this.name = 'LockAcquireTimeoutError';
    this.key = key;
  }
}

export class LockAbortError extends Error {
  constructor() {
    super('Lock acquisition aborted');
    this.name = 'LockAbortError';
  }
}

export class LockSubscribeUnavailableError extends Error {
  constructor(message = 'subscribe() is unavailable: no wakeup backend is configured') {
    super(message);
    this.name = 'LockSubscribeUnavailableError';
  }
}

export class LockManagerClosedError extends Error {
  constructor() {
    super('LockManager is closed');
    this.name = 'LockManagerClosedError';
  }
}

export class LockReleaseError extends Error {
  readonly key: string;
  readonly reason: 'notOwner' | 'notFound';

  constructor(key: string, reason: 'notOwner' | 'notFound', message?: string) {
    super(message ?? `lock "${key}" is not owned by the current context (${reason})`);
    this.name = 'LockReleaseError';
    this.key = key;
    this.reason = reason;
  }
}

type LockState = { contextId: string; expiresAt: number; acquiredAt: number; ttlMs: number; count: number; trace: Record<string, unknown>; expiryController: AbortController; timer?: ReturnType<typeof setTimeout> };

type AcquiredLock = { key: string; lock: LockState };

/**
 * One manager per process: it owns a unique auto-generated `workerId` (distinct
 * from `contextId`); never share it.
 */
export class LockManager implements LockManagerApi{
  private readonly store: LockStore;
  private readonly contextStorage = new AsyncLocalStorage<{ id: string; isNew: boolean }>();
  private readonly acquireTimeoutMs: number;
  private readonly ttlMs: number;
  private readonly pollIntervalMs: number;
  private readonly idGenerator: IdGenerator;
  private readonly workerId: string;
  private readonly logger: Logger<ManagerLogFields>;
  private readonly reporter: MetricsReporter;
  private readonly captureTrace: () => Record<string, unknown>;
  private readonly locks = new Map<string, LockState>();
  private readonly pendingIdle: (() => void)[] = [];
  private readonly pendingReleases = new Map<string, Promise<void>>();
  private readonly activeStoreAcquires = new Map<string, number>();
  private readonly keyGenerations = new Map<string, number>();
  private closed = false;

  constructor(store: LockStore, options: LockManagerOptions = {}) {
    this.store = store;
    this.acquireTimeoutMs = options.acquireTimeoutMs ?? DEFAULTS.acquireTimeoutMs;
    this.ttlMs = options.ttlMs ?? DEFAULTS.ttlMs;
    this.pollIntervalMs = options.pollIntervalMs ?? DEFAULTS.pollIntervalMs;
    assertNonNegativeMs(this.acquireTimeoutMs, 'acquireTimeoutMs');
    assertPositiveMs(this.ttlMs, 'ttlMs');
    assertPositiveMs(this.pollIntervalMs, 'pollIntervalMs');
    this.idGenerator = options.idGenerator ?? randomUUID;
    if (typeof this.idGenerator !== 'function') throw new TypeError('LockManager: idGenerator must be a function');
    this.workerId = randomUUID();
    this.logger = options.logger ?? consoleLogger<ManagerLogFields>();
    this.reporter = options.reporter ?? {};
    this.captureTrace = options.captureTrace ?? defaultCaptureTrace;
    if (typeof this.captureTrace !== 'function') throw new TypeError('LockManager: captureTrace must be a function');
  }

  getContextId(): string | undefined {
    return this.contextStorage.getStore()?.id;
  }

  runInContext<T>(id: string, fn: () => T): T;
  runInContext<T>(fn: () => T): T;
  runInContext<T>(idOrFn: string | (() => T), fn?: () => T): T {
    const id = typeof idOrFn === 'string' ? idOrFn : undefined;
    const run = typeof idOrFn === 'string' ? fn : idOrFn;
    if (run === undefined) throw new TypeError('runInContext: callback is required');
    const outer = this.contextStorage.getStore();
    if (id === undefined && outer !== undefined && !outer.isNew) {
      this.logger.warn('runInContext() called nested — the outer context may hold locks (it was joined or has taken a lock), so the inner context can deadlock', { trace: this.captureTrace() });
    }
    if (id === undefined && outer !== undefined) {
      return run();
    }
    // Joined ids are pessimistically marked "not new": checking the store would
    // cost more than the warning is worth.
    return this.contextStorage.run({ id: id ?? this.idGenerator(), isNew: id === undefined }, run);
  }

  runInNewContext(fn: () => void | Promise<void>, onError?: (error: unknown) => void): void {
    const handle = (err: unknown): void => {
      if (onError) onError(err);
      else this.logger.error('runInNewContext() background task failed', { err, trace: this.captureTrace() });
    };
    try {
      const result = this.contextStorage.run({ id: this.idGenerator(), isNew: true }, fn);
      if (result instanceof Promise) result.catch(handle);
    } catch (err) {
      handle(err);
    }
  }

  async runLocked<T>(keys: Key | Key[], fn: (expirySignal: AbortSignal) => Promise<T> | T): Promise<T>;
  async runLocked<T>(keys: Key | Key[], opts: AcquireOptions, fn: (expirySignal: AbortSignal) => Promise<T> | T): Promise<T>;
  async runLocked<T>(
    keys: Key | Key[],
    optsOrFn: AcquireOptions | ((expirySignal: AbortSignal) => Promise<T> | T),
    maybeFn?: (expirySignal: AbortSignal) => Promise<T> | T,
  ): Promise<T> {
    const fn = typeof optsOrFn === 'function' ? optsOrFn : maybeFn;
    const opts = typeof optsOrFn === 'function' ? undefined : optsOrFn;
    if (fn === undefined) throw new TypeError('runLocked: callback is required');
    const trace = this.buildTrace(opts);
    return this.runInContext(async ()=>{
      const contextId = this.getContextId();
      const lease = (await this.acquireKeys(keys, contextId!, opts, true, trace))!;
      try {
        return await fn(lease.expirySignal);
      } finally {
        await lease.release('warn');
      }
    });
  }

  async acquire(keys: Key | Key[], opts?: AcquireOptions): Promise<Lease> {
    const trace = this.buildTrace(opts);
    const contextId = this.resolveContextId();
    return (await this.acquireKeys(keys, contextId, opts, true, trace))!;
  }

  async tryAcquire(keys: Key | Key[], opts?: AcquireOptions): Promise<Lease | undefined> {
    const trace = this.buildTrace(opts);
    const contextId = this.resolveContextId();
    return this.acquireKeys(keys, contextId, opts, false, trace);
  }

  async getLockInfo(key: Key): Promise<LockInfo | null> {
    const state = await this.store.getState(key);
    if (state === null) return null;
    return {
      contextId: state.contextId,
      workers: state.workers,
      expiresAt: state.expiresAt,
      remainingMs: Math.max(0, state.expiresAt - Date.now()),
      acquiredInThisContext: state.contextId === this.getContextId(),
    };
  }

  async getLockInfoAll(): Promise<Record<string, LockInfo>> {
    const keys = await this.store.list();
    const out: Record<string, LockInfo> = {};
    for (const key of keys) {
      const info = await this.getLockInfo(key);
      if (info !== null) {
        // defineProperty keeps keys like "__proto__" as own enumerable data
        // properties instead of mutating the object's prototype.
        Object.defineProperty(out, key, { value: info, enumerable: true, configurable: true, writable: true });
      }
    }
    return out;
  }

  async close(timeoutMs?: number): Promise<void> {
    if (timeoutMs !== undefined) assertNonNegativeMs(timeoutMs, 'close timeoutMs');
    if (this.closed) return;
    this.closed = true;

    const entries = [...this.locks.entries()];
    if (entries.length > 0) {
      this.logger.warn(`close() force-releasing ${entries.length} unreleased lock(s)`, {});
    }
    for (const [key, lock] of entries) {
      if (lock.timer !== undefined) clearTimeout(lock.timer);
      this.bumpGeneration(key);
    }
    this.locks.clear();
    this.invokePendingIdle();

    const work = this.finishClose(entries);
    if (timeoutMs === undefined) {
      await work;
      return;
    }

    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<true>((resolve) => {
      timer = setTimeout(() => resolve(true), Math.max(0, timeoutMs));
      timer.unref?.();
    });
    const timedOut = await Promise.race([work.then(() => false as const), timeout]);
    if (timer !== undefined) clearTimeout(timer);
    if (timedOut) this.logger.warn(`close() timed out after ${timeoutMs}ms; continuing shutdown`, {});
  }

  private async finishClose(entries: Array<[string, LockState]>): Promise<void> {
    await Promise.all(
      entries.map(async ([key, lock]) => {
        try {
          const [result] = await this.store.release({
            keys: [key],
            contextId: lock.contextId,
            workerId: this.workerId,
          });
          if (result === 'notOwner') {
            this.logger.warn(`close() could not release "${key}": ${result}`, { key, contextId: lock.contextId });
          }
        } catch (err) {
          this.logger.error(`close() failed to release "${key}"`, { key, contextId: lock.contextId, err });
        }
      }),
    );
    try {
      await this.store.close();
    } catch (err) {
      this.logger.error('close() failed to close store', { err });
    }
  }

  /** Current context id, or a fresh one (with a warning) outside a context. */
  private resolveContextId(): string {
    const contextId = this.getContextId();
    if (contextId !== undefined) return contextId;
    this.logger.warn(
      'no lock context — a fresh context id is generated per call, so repeated acquires contend instead of reentering; wrap in runInContext() or runLocked()',
      { trace: this.captureTrace() },
    );
    return this.idGenerator();
  }

  /** Marks the ambient context as used (drives the nested-context warning). */
  private onContextUsed(contextId: string): void {
    const store = this.contextStorage.getStore();
    if (store !== undefined && store.id === contextId) store.isNew = false;
  }

  /** Arms the one-shot hold timer (`key`), cleared on release. */
  private setWatchdog(key: string, expiresAt: number): void {
    const lock = this.locks.get(key);
    if (lock === undefined) return;
    if (lock.timer !== undefined) clearTimeout(lock.timer);
    const timer = setTimeout(() => {
      lock.timer = undefined;
      void this.expireLock(key, lock, expiresAt);
    }, Math.min(MAX_TIMER_MS, Math.max(0, expiresAt - Date.now())));
    timer.unref?.();
    lock.timer = timer;
  }

  /**
   * Lease expired before release: log, best-effort release, drop local state.
   * A stale lease holds the old LockState; releaseKeys identity-checks it.
   */
  private async expireLock(key: string, lock: LockState, expiresAt: number): Promise<void> {
    lock.expiryController.abort();
    if (this.locks.get(key) !== lock) return;
    // Drop the local entry before the store release so a reacquire cannot join
    // a hold that is already being released.
    if (lock.timer !== undefined) clearTimeout(lock.timer);
    lock.timer = undefined;
    this.locks.delete(key);
    this.bumpGeneration(key);

    let result: ReleaseResult | 'error' = 'error';
    try {
      const releasePromise = this.store.release({
        keys: [key],
        contextId: lock.contextId,
        workerId: this.workerId,
      });
      const barrier = this.trackRelease([key], releasePromise);
      try {
        const [released] = await releasePromise;
        result = released ?? 'error';
      } finally {
        await barrier;
      }
    } catch (err) {
      this.logger.error(`could not release expired lock "${key}"`, { key, contextId: lock.contextId, err, trace: lock.trace });
    }
    this.logger.warn(
      `ABNORMAL: lock "${key}" lease expired before release (store release: ${result}); the critical section exceeded ttlMs`,
      { key, contextId: lock.contextId, expiresAt, now: Date.now(), trace: lock.trace },
    );
  }

  /** Drops a local entry and wakes `waitAllReleased()` when idle. */
  private unlinkLocalLock(key: string, lock: LockState): void {
    if (lock.timer !== undefined) clearTimeout(lock.timer);
    if (this.locks.get(key) === lock) {
      this.locks.delete(key);
      this.bumpGeneration(key);
    }
    this.invokePendingIdle();
  }

  private buildTrace(opts?: AcquireOptions): Record<string, unknown> {
    return { ...this.captureTrace(), ...opts?.trace };
  }

  async waitAllReleased(timeoutMs?: number): Promise<void> {
    if (timeoutMs !== undefined) assertNonNegativeMs(timeoutMs, 'waitAllReleased timeoutMs');
    if (this.closed) {
      this.logger.warn('waitAllReleased() called after close(); local state was already cleared', {});
      return;
    }
    if (this.locks.size === 0 && this.pendingReleases.size === 0) return;
    await new Promise<void>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const done = () => {
        if (timer !== undefined) clearTimeout(timer);
        const index = this.pendingIdle.indexOf(done);
        if (index !== -1) this.pendingIdle.splice(index, 1);
        resolve();
      };
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => {
          timer = undefined;
          this.logger.warn(
            `waitAllReleased() timed out after ${timeoutMs}ms with ${this.locks.size} unreleased lock(s)`,
            {},
          );
          done();
        }, Math.max(0, timeoutMs));
        timer.unref?.();
      }
      this.pendingIdle.push(done);
    });
  }

  private invokePendingIdle(): void {
    if (this.locks.size === 0 && this.pendingReleases.size === 0) {
      const pending = this.pendingIdle.splice(0);
      for (const r of pending) r();
    }
  }

  private generationOf(key: string): number {
    return this.keyGenerations.get(key) ?? 0;
  }

  private bumpGeneration(key: string): void {
    this.keyGenerations.set(key, this.generationOf(key) + 1);
  }

  private incActiveAcquire(keys: string[]): void {
    for (const key of keys) this.activeStoreAcquires.set(key, (this.activeStoreAcquires.get(key) ?? 0) + 1);
  }

  private decActiveAcquire(keys: string[]): void {
    for (const key of keys) {
      const next = (this.activeStoreAcquires.get(key) ?? 0) - 1;
      if (next > 0) this.activeStoreAcquires.set(key, next);
      else this.activeStoreAcquires.delete(key);
    }
  }

  /** Registers a barrier so a new acquire waits for an in-flight store release. */
  private trackRelease(keys: string[], promise: Promise<unknown>): Promise<void> {
    const barrier = promise.then(() => undefined, () => undefined);
    for (const key of keys) this.pendingReleases.set(key, barrier);
    void barrier.finally(() => {
      for (const key of keys) {
        if (this.pendingReleases.get(key) === barrier) this.pendingReleases.delete(key);
      }
      this.invokePendingIdle();
    });
    return barrier;
  }

  private async waitForPendingReleases(keys: string[]): Promise<void> {
    for (;;) {
      const barriers = [...new Set(keys.map((key) => this.pendingReleases.get(key)).filter((p): p is Promise<void> => p !== undefined))];
      if (barriers.length === 0) return;
      await Promise.all(barriers);
    }
  }

  private async releaseStoreKeys(keys: string[], contextId: string, trace: Record<string, unknown>, skipHeld: boolean): Promise<void> {
    const target = skipHeld
      ? keys.filter((key) => !this.locks.has(key) && (this.activeStoreAcquires.get(key) ?? 0) === 0)
      : keys;
    if (target.length === 0) return;
    try {
      const releasePromise = this.store.release({ keys: target, contextId, workerId: this.workerId });
      const barrier = this.trackRelease(target, releasePromise);
      try {
        await releasePromise;
      } finally {
        await barrier;
      }
    } catch (err) {
      this.logger.error('could not release locks acquired after acquire timeout', { contextId, err, trace });
    }
  }

  private warnLongerTtl(key: string, requestedTtlMs: number, parentTtlMs: number, contextId: string, trace: Record<string, unknown>): void {
    if (requestedTtlMs > parentTtlMs) {
      this.logger.warn(`nested acquire of "${key}" requests a longer TTL (${requestedTtlMs}ms) than the parent (${parentTtlMs}ms)`, { key, contextId, trace });
    }
  }

  private reportAcquireFailure(key: string, contextId: string, trace: Record<string, unknown>, reason: 'timeout' | 'error'): void {
    this.reporter.acquireFailed?.({ key, contextId, workerId: this.workerId, reason, trace });
  }

  private acquireTimeoutError(key: string, contextId: string, trace: Record<string, unknown>): LockAcquireTimeoutError {
    this.reportAcquireFailure(key, contextId, trace, 'timeout');
    return new LockAcquireTimeoutError(key);
  }

  /** Reenters locally held keys and returns the keys that must go to the store. */
  private collectLocalHits(keyList: string[], contextId: string, ttlMs: number, trace: Record<string, unknown>, localHits: AcquiredLock[]): string[] {
    const storeKeys: string[] = [];
    for (const key of keyList) {
      const lock = this.locks.get(key);
      if (lock !== undefined && lock.contextId === contextId && lock.expiresAt > Date.now()) {
        lock.count += 1;
        this.onContextUsed(contextId);
        this.warnLongerTtl(key, ttlMs, lock.ttlMs, contextId, trace);
        localHits.push({ key, lock });
        continue;
      }
      if (lock !== undefined && lock.contextId === contextId) {
        this.logger.warn(
          `ABNORMAL: lock "${key}" lease expired before reentry; discarding local state (critical section exceeded ttlMs)`,
          { key, contextId, expiresAt: lock.expiresAt, now: Date.now(), trace },
        );
        lock.expiryController.abort();
        this.unlinkLocalLock(key, lock);
      }
      storeKeys.push(key);
    }
    return storeKeys;
  }

  private keysWithResults(keys: string[], results: (AcquireResult | null)[]): string[] {
    const out: string[] = [];
    for (let i = 0; i < keys.length; i++) {
      if (results[i] !== null) out.push(keys[i]!);
    }
    return out;
  }

  /** Acquires storeKeys, cleaning up local hits and late results on every failure path. */
  private async acquireStoreBatch(
    storeKeys: string[],
    localHits: AcquiredLock[],
    contextId: string,
    ttlMs: number,
    deadline: number,
    trace: Record<string, unknown>,
  ): Promise<{ results: (AcquireResult | null)[]; generations: number[] }> {
    await this.waitForPendingReleases(storeKeys);
    if (this.closed) {
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw new LockManagerClosedError();
    }
    if (Date.now() >= deadline) {
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw this.acquireTimeoutError(storeKeys[0]!, contextId, trace);
    }

    const generations = storeKeys.map((key) => this.generationOf(key));
    let pending: Promise<(AcquireResult | null)[]>;
    this.incActiveAcquire(storeKeys);
    try {
      pending = this.store.acquire({ keys: storeKeys, contextId, workerId: this.workerId, ttlMs });
    } catch (err) {
      this.decActiveAcquire(storeKeys);
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw err;
    }

    let raced: 'timeout' | (AcquireResult | null)[];
    try {
      raced = await this.raceStoreAcquire(pending, deadline);
    } catch (err) {
      this.decActiveAcquire(storeKeys);
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw err;
    }
    if (raced === 'timeout') {
      this.releaseLateAcquire(storeKeys, contextId, pending, trace);
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw this.acquireTimeoutError(storeKeys[0]!, contextId, trace);
    }

    const results = raced;
    const releasable = this.keysWithResults(storeKeys, results);
    if (this.closed) {
      this.decActiveAcquire(storeKeys);
      await this.releaseStoreKeys(releasable, contextId, trace, true);
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw new LockManagerClosedError();
    }
    if (Date.now() >= deadline) {
      this.decActiveAcquire(storeKeys);
      await this.releaseStoreKeys(releasable, contextId, trace, true);
      await this.rollbackLocalHits(localHits, contextId, trace);
      throw this.acquireTimeoutError(storeKeys[0]!, contextId, trace);
    }
    return { results, generations };
  }

  /** Installs store results locally, joins live same-context holds, and flags failures. */
  private adoptStoreResults(
    storeKeys: string[],
    results: (AcquireResult | null)[],
    contextId: string,
    ttlMs: number,
    startedAt: number,
    trace: Record<string, unknown>,
  ): { acquired: AcquiredLock[]; failedKey: string | undefined; releaseKeys: string[] } {
    const acquired: AcquiredLock[] = [];
    const releaseKeys: string[] = [];
    let failedKey: string | undefined;

    for (let i = 0; i < storeKeys.length; i++) {
      const key = storeKeys[i]!;
      const res = results[i]!;
      if (res === null) {
        failedKey ??= key;
        continue;
      }
      if (res.expiresAt <= Date.now()) {
        failedKey ??= key;
        releaseKeys.push(key);
        continue;
      }

      const existing = this.locks.get(key);
      if (existing !== undefined && existing.contextId === contextId && existing.expiresAt > Date.now()) {
        existing.count += 1;
        this.onContextUsed(contextId);
        this.warnLongerTtl(key, ttlMs, existing.ttlMs, contextId, trace);
        acquired.push({ key, lock: existing });
        continue;
      }
      if (existing !== undefined && existing.contextId !== contextId && existing.expiresAt > Date.now()) {
        failedKey ??= key;
        releaseKeys.push(key);
        continue;
      }
      if (existing !== undefined) {
        existing.expiryController.abort();
        this.unlinkLocalLock(key, existing);
      }

      const acquiredAt = Date.now();
      const lock: LockState = {
        contextId,
        expiresAt: res.expiresAt,
        acquiredAt,
        ttlMs: res.ttlMs,
        count: 1,
        trace,
        expiryController: new AbortController(),
      };
      this.locks.set(key, lock);
      this.onContextUsed(contextId);
      this.setWatchdog(key, res.expiresAt);
      if (res.isNew) {
        this.reporter.acquired?.({ key, contextId, workerId: this.workerId, waitMs: acquiredAt - startedAt, ttlMs, trace });
      } else {
        this.warnLongerTtl(key, ttlMs, res.ttlMs, contextId, trace);
      }
      acquired.push({ key, lock });
    }

    return { acquired, failedKey, releaseKeys };
  }

  private async acquireKeys(keys: Key | Key[], contextId: string, opts: AcquireOptions | undefined, wait: boolean, trace: Record<string, unknown>): Promise<Lease | undefined> {
    const rawKeys = Array.isArray(keys) ? keys : [keys];
    if (rawKeys.length === 0) throw new RangeError('LockManager: keys must not be empty');
    for (const key of rawKeys) {
      if (typeof key !== 'string') throw new TypeError('LockManager: keys must be strings');
    }
    const keyList = [...new Set(rawKeys)];
    const ttlMs = opts?.ttlMs ?? this.ttlMs;
    const acquireTimeoutMs = opts?.acquireTimeoutMs ?? this.acquireTimeoutMs;
    assertPositiveMs(ttlMs, 'ttlMs');
    assertNonNegativeMs(acquireTimeoutMs, 'acquireTimeoutMs');
    const deadline = Date.now() + acquireTimeoutMs;
    const startedAt = Date.now();
    if (this.closed) throw new LockManagerClosedError();
    const abortSignal = opts?.abortSignal;
    if (wait && abortSignal?.aborted) throw new LockAbortError();

    // All-or-nothing: release partial results and retry (or give up for
    // tryAcquire). Never block while holding a partial set.
    while (true) {
      if (this.closed) throw new LockManagerClosedError();
      const localHits: AcquiredLock[] = [];
      const storeKeys = this.collectLocalHits(keyList, contextId, ttlMs, trace, localHits);
      const acquired: AcquiredLock[] = [...localHits];
      let failedKey: string | undefined;

      if (storeKeys.length > 0) {
        const batch = await this.acquireStoreBatch(storeKeys, localHits, contextId, ttlMs, deadline, trace);
        let discard: 'stale' | 'closed' | undefined;
        let adopted: ReturnType<LockManager['adoptStoreResults']> | undefined;
        try {
          if (this.closed) {
            discard = 'closed';
          } else if (storeKeys.some((key, i) => this.generationOf(key) !== batch.generations[i])) {
            discard = 'stale';
          } else {
            adopted = this.adoptStoreResults(storeKeys, batch.results, contextId, ttlMs, startedAt, trace);
          }
        } finally {
          this.decActiveAcquire(storeKeys);
        }

        if (discard !== undefined) {
          await this.releaseStoreKeys(this.keysWithResults(storeKeys, batch.results), contextId, trace, true);
          await this.rollbackLocalHits(localHits, contextId, trace);
          localHits.length = 0;
          acquired.length = 0;
          if (discard === 'closed') throw new LockManagerClosedError();
          failedKey = storeKeys[0]!;
        } else {
          const adoptedResult = adopted!;
          acquired.push(...adoptedResult.acquired);
          failedKey = adoptedResult.failedKey;
          if (adoptedResult.releaseKeys.length > 0) {
            await this.releaseStoreKeys(adoptedResult.releaseKeys, contextId, trace, true);
          }
        }
      }

      // A local hit may have expired or been replaced while we awaited the
      // store; never return a lease for a hold that is no longer ours.
      let invalidLocalHit: string | undefined;
      for (const hit of localHits) {
        if (this.locks.get(hit.key) !== hit.lock || hit.lock.expiresAt <= Date.now()) {
          invalidLocalHit ??= hit.key;
        }
      }
      if (invalidLocalHit !== undefined) {
        failedKey ??= invalidLocalHit;
      }

      const acquiredKeys = acquired.map((a) => a.key);
      const expected = new Map(acquired.map((a) => [a.key, a.lock]));
      if (failedKey === undefined) {
        if (wait && abortSignal?.aborted) {
          await this.releaseKeys(acquiredKeys, contextId, 'warn', trace, expected);
          throw new LockAbortError();
        }
        const expiresAt = Math.min(...acquired.map(({ lock }) => lock.expiresAt));
        const expirySources = acquired.map(({ lock }) => lock.expiryController.signal);
        return new Lease(
          (onNotOwner, trace) => this.releaseKeys(acquiredKeys, contextId, onNotOwner, trace, expected),
          expiresAt,
          acquiredKeys,
          trace,
          expirySources,
          (keys, trace) => this.logger.warn(
            `release() called again for an already released lease (${keys.join(', ')})`,
            { contextId, trace },
          ),
        );
      }

      await this.releaseKeys(acquiredKeys, contextId, 'warn', trace, expected);
      if (!wait) return undefined;

      if (abortSignal?.aborted) {
        this.reportAcquireFailure(failedKey, contextId, trace, 'error');
        throw new LockAbortError();
      }
      if (Date.now() >= deadline) {
        throw this.acquireTimeoutError(failedKey, contextId, trace);
      }
      await this.waitKey(failedKey, deadline, abortSignal, trace);
    }
  }

  /**
   * Bounds waiting for an in-flight store acquire. No AbortController: drivers
   * cannot safely cancel an applied mutation. A late success is released
   * best-effort; configure driver timeouts as the primary bound.
   */
  private async raceStoreAcquire(
    pending: Promise<(AcquireResult | null)[]>,
    deadline: number,
  ): Promise<'timeout' | (AcquireResult | null)[]> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<'timeout'>((resolve) => {
      timer = setTimeout(() => resolve('timeout'), Math.max(0, deadline - Date.now()));
      timer.unref?.();
    });
    try {
      return await Promise.race([pending, timeout]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  /** Best-effort release of a late acquire. */
  private releaseLateAcquire(
    keys: string[],
    contextId: string,
    pending: Promise<(AcquireResult | null)[]>,
    trace: Record<string, unknown>,
  ): void {
    void pending
      .then(
        async (results) => {
          this.decActiveAcquire(keys);
          await this.releaseStoreKeys(this.keysWithResults(keys, results), contextId, trace, true);
        },
        (err: unknown) => {
          this.decActiveAcquire(keys);
          throw err;
        },
      )
      .catch((err) => {
        this.logger.error('late acquire failed after timeout', { contextId, err, trace });
      });
  }

  private async rollbackLocalHits(
    localHits: Array<{ key: string; lock: LockState }>,
    contextId: string,
    trace: Record<string, unknown>,
  ): Promise<void> {
    if (localHits.length === 0) return;
    const expected = new Map(localHits.map(({ key, lock }) => [key, lock]));
    await this.releaseKeys(localHits.map(({ key }) => key), contextId, 'warn', trace, expected);
  }

  private async waitKey(key: string, deadline: number, abortSignal: AbortSignal | undefined, trace: Record<string, unknown>): Promise<void> {
    await new Promise<void>((resolve) => {
      // Nested signal settles on caller abort or local settle, so store
      // subscriptions are torn down when waitKey leaves early.
      const controller = new AbortController();
      const onAbort = () => controller.abort();

      let timer: ReturnType<typeof setTimeout> | undefined;
      let settled = false;
      const settle = () => {
        if (settled) return;
        settled = true;
        if (timer !== undefined) clearTimeout(timer);
        timer = undefined;
        // Do not leak the caller's abort listener.
        abortSignal?.removeEventListener('abort', onAbort);
        controller.abort();
        resolve();
      };

      if (abortSignal !== undefined) {
        if (abortSignal.aborted) controller.abort();
        else abortSignal.addEventListener('abort', onAbort, { once: true });
      }

      const remaining = Math.max(10, deadline - Date.now());
      timer = setTimeout(settle, Math.min(this.pollIntervalMs, remaining));

      const recheck = (): void => {
        void this.store.getState(key).then(
          (state) => {
            if (state === null) settle();
          },
          (err) => {
            this.logger.error(`getState failed while waiting for lock "${key}"`, { key, err, trace });
          },
        );
      };
      const onSubscribeError = (err: unknown): void => {
        // Missing backend: keep polling.
        if (err instanceof LockSubscribeUnavailableError) return;
        this.logger.error(`subscribe failed while waiting for lock "${key}"`, { key, err, trace });
        settle(); // retry via the acquire loop
      };

      // Wakeup on release/abort; a missing backend leaves the poll timer active.
      this.store.subscribe(key, controller.signal).then(
        ({ awakePromise }) => {
          void awakePromise.then(settle, onSubscribeError);
          if (settled) return;
          // Close the release-between-acquire-and-subscribe race only now,
          // when the wakeup subscription is actually active.
          recheck();
        },
        onSubscribeError,
      );
    });

    if (abortSignal?.aborted) throw new LockAbortError();
  }

  private async releaseKeys(keys: string[], contextId: string, onNotOwner: ReleaseOnNotOwner | undefined, trace: Record<string, unknown>, expected: Map<string, LockState>): Promise<void> {
    const storeKeys: string[] = [];
    const storeLocks: LockState[] = [];
    const outcomes: Array<{ key: string; outcome: 'released' | 'acquired' | 'notOwner' | 'notFound'; acquiredAt?: number; ttlMs?: number }> = [];

    for (const key of keys) {
      const lock = this.locks.get(key);
      if (lock === undefined || expected.get(key) !== lock) {
        if (onNotOwner === 'throw') {
          throw new LockReleaseError(key, lock === undefined ? 'notFound' : 'notOwner');
        }
        if (onNotOwner !== 'ignore') {
          this.logger.warn(`release of "${key}" is stale: the lease expired or was replaced`, { key, contextId, trace });
        }
        continue;
      }
      if (lock.count > 1) {
        lock.count -= 1;
        outcomes.push({ key, outcome: 'acquired' });
      } else {
        // Drop local ownership before awaiting the store so a concurrent
        // same-context acquire cannot join a hold that is already releasing.
        if (lock.timer !== undefined) {
          clearTimeout(lock.timer);
          lock.timer = undefined;
        }
        this.locks.delete(key);
        this.bumpGeneration(key);
        storeKeys.push(key);
        storeLocks.push(lock);
      }
    }

    if (storeKeys.length > 0) {
      let results: ReleaseResult[];
      const releasePromise = this.store.release({ keys: storeKeys, contextId, workerId: this.workerId });
      const barrier = this.trackRelease(storeKeys, releasePromise);
      try {
        results = await releasePromise;
      } finally {
        await barrier;
      }
      for (let i = 0; i < storeKeys.length; i++) {
        const key = storeKeys[i]!;
        const lock = storeLocks[i]!;
        const res = results[i]!;
        if (res !== 'ok') {
          outcomes.push({ key, outcome: res });
        } else {
          outcomes.push({ key, outcome: 'released', acquiredAt: lock.acquiredAt, ttlMs: lock.ttlMs });
        }
      }
    }

    for (const { key, outcome, acquiredAt, ttlMs } of outcomes) {
      if (outcome === 'released') {
        const durationMs = Date.now() - (acquiredAt ?? Date.now());
        this.reporter.released?.({ key, contextId, workerId: this.workerId, durationMs, ttlMs: ttlMs ?? 0, trace });
      } else if (outcome !== 'acquired') {
        if (onNotOwner === 'throw') {
          throw new LockReleaseError(key, outcome);
        }
        if (onNotOwner !== 'ignore') {
          this.logger.warn(`release of "${key}" failed: ${outcome}`, { key, contextId, trace });
        }
      }
    }
  }

}
