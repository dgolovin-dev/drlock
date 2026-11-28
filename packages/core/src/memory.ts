import type { AcquireResult, LockState, LockStore, LockSubscription, ReleaseResult, StoreAcquireOptions, StoreReleaseOptions } from './types.ts';

type Record = {
  contextId: string | null;
  workers: Set<string>;
  expiresAt: number | null;
  ttlMs: number;
};

/**
 * Process-local store for tests/dev. Use `FileStore` for one host and
 * `RedisStore`/`PostgresStore` across machines.
 */
export class MemoryStore implements LockStore {
  private readonly records = new Map<string, Record>();
  private readonly listeners = new Map<string, Set<() => void>>();

  async acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]> {
    const { keys, contextId, workerId, ttlMs } = opts;
    return keys.map((key) => this.acquireOne(key, contextId, workerId, ttlMs));
  }

  private acquireOne(key: string, contextId: string, workerId: string, ttlMs: number): AcquireResult | null {
    const now = Date.now();
    const rec = this.getOrCreate(key);
    if (rec.contextId === null || (rec.expiresAt !== null && rec.expiresAt <= now)) {
      rec.contextId = contextId;
      rec.workers = new Set([workerId]);
      rec.expiresAt = now + ttlMs;
      rec.ttlMs = ttlMs;
      return { isNew: true, workers: [workerId], expiresAt: rec.expiresAt, ttlMs: rec.ttlMs };
    }
    if (rec.contextId === contextId) {
      rec.workers.add(workerId);
      return { isNew: false, workers: [...rec.workers].sort(), expiresAt: rec.expiresAt!, ttlMs: rec.ttlMs };
    }
    return null;
  }

  release(opts: StoreReleaseOptions): Promise<ReleaseResult[]> {
    const { keys, contextId, workerId } = opts;
    return Promise.resolve(keys.map((key) => this.releaseOne(key, contextId, workerId)));
  }

  private releaseOne(key: string, contextId: string, workerId: string): ReleaseResult {
    const rec = this.records.get(key);
    if (!rec) return 'notFound';
    if (rec.contextId !== contextId) return 'notOwner';

    if (!rec.workers.has(workerId)) return 'notOwner';
    rec.workers.delete(workerId);

    if (rec.workers.size === 0) {
      this.records.delete(key);
      this.notify(key);
      return 'ok';
    }
    return 'ok';
  }

  async subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    let resolveAwake!: () => void;
    const awakePromise = new Promise<void>((resolve) => { resolveAwake = resolve; });

    let set = this.listeners.get(key);
    if (!set) {
      set = new Set();
      this.listeners.set(key, set);
    }

    const onReleased = () => { cleanup(); resolveAwake(); };
    const onAbort = () => { cleanup(); resolveAwake(); };
    const cleanup = () => {
      set.delete(onReleased);
      if (set.size === 0) this.listeners.delete(key);
      signal.removeEventListener('abort', onAbort);
    };

    set.add(onReleased);
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });

    return { awakePromise };
  }

  getState(key: string): Promise<LockState | null> {
    const rec = this.records.get(key);
    const now = Date.now();
    if (!rec || rec.contextId === null || (rec.expiresAt !== null && rec.expiresAt <= now)) {
      return Promise.resolve(null);
    }
    return Promise.resolve({ contextId: rec.contextId, workers: [...rec.workers].sort(), expiresAt: rec.expiresAt! });
  }

  list(): Promise<string[]> {
    const now = Date.now();
    const keys: string[] = [];
    for (const [key, rec] of this.records) {
      if (rec.contextId !== null && rec.expiresAt !== null && rec.expiresAt > now) keys.push(key);
    }
    return Promise.resolve(keys);
  }

  close(): Promise<void> {
    this.records.clear();
    this.listeners.clear();
    return Promise.resolve();
  }

  private getOrCreate(key: string): Record {
    let rec = this.records.get(key);
    if (!rec) {
      rec = { contextId: null, workers: new Set(), expiresAt: null, ttlMs: 0 };
      this.records.set(key, rec);
    }
    return rec;
  }

  private notify(key: string): void {
    const set = this.listeners.get(key);
    if (set) for (const cb of set) cb();
  }
}
