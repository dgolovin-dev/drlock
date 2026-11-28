import { randomUUID } from 'node:crypto';
import { watch } from 'node:fs';
import { mkdir, open, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { consoleLogger } from './logger.ts';
import type { AcquireResult, FileStoreLogFields, LockState, LockStore, LockSubscription, Logger, ReleaseResult, StoreAcquireOptions, StoreReleaseOptions } from './types.ts';

type FileRecord = { contextId: string; workers: string[]; expiresAt: number; ttlMs: number };

/** Default age after which a sidecar mutex is considered stale. */
const DEFAULT_MUTEX_STALE_MS = 10_000;

export interface FileStoreOptions {
  dir: string;
  /** Filesystem-safe key encoder; pair with `keyUntransformer`. */
  keyTransformer?: (key: string) => string;
  /** Decoder used by `list()`; required with a custom `keyTransformer`. */
  keyUntransformer?: (stored: string) => string;
  /** Logger for background errors; defaults to console. */
  logger?: Logger<FileStoreLogFields>;
  /** Stale `.mutex` age; default 10000 ms. */
  mutexStaleMs?: number;
}

function defaultEscape(key: string): string {
  return Buffer.from(key).toString('base64url');
}

function defaultUnescape(stored: string): string {
  return Buffer.from(stored, 'base64url').toString('utf8');
}

type LocalEntry = { contextId: string; expiresAt: number; ttlMs: number; workers: string[] };

/**
 * Filesystem store for processes on one host. Reentrancy is local; join (a
 * shared context id) adds worker ids to the lockfile. Mutations are serialized
 * by `<lockfile>.mutex`; writes are atomic. A holder unlinks only its own mutex
 * on exit, while contenders may clear stale mutexes by age.
 *
 * Call `sweep()` periodically to remove leftovers from crashed writers.
 */
export class FileStore implements LockStore {
  private readonly dir: string;
  private readonly transform: (key: string) => string;
  private readonly untransform: (stored: string) => string;
  private readonly local = new Map<string, LocalEntry>();
  private readonly listeners = new Map<string, Set<() => void>>();
  private readonly logger: Logger<FileStoreLogFields>;
  private readonly mutexStaleMs: number;
  private watcher: ReturnType<typeof watch> | null = null;

  constructor(options: FileStoreOptions) {
    this.dir = options.dir;
    if ((options.keyTransformer === undefined) !== (options.keyUntransformer === undefined)) {
      throw new Error('FileStore: keyTransformer and keyUntransformer must be provided together');
    }
    this.transform = options.keyTransformer ?? defaultEscape;
    this.untransform = options.keyUntransformer ?? defaultUnescape;
    this.logger = options.logger ?? consoleLogger<FileStoreLogFields>();
    this.mutexStaleMs = options.mutexStaleMs ?? DEFAULT_MUTEX_STALE_MS;
  }

  async acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]> {
    const { keys, contextId, workerId, ttlMs } = opts;
    const results: (AcquireResult | null)[] = [];
    for (const key of keys) results.push(await this.acquireOne(key, contextId, workerId, ttlMs));
    return results;
  }

  private async acquireOne(key: string, contextId: string, workerId: string, ttlMs: number): Promise<AcquireResult | null> {
    const local = this.local.get(key);
    if (local && local.contextId === contextId && local.expiresAt > Date.now()) {
      if (!local.workers.includes(workerId)) local.workers.push(workerId);
      return { isNew: false, workers: [...local.workers].sort(), expiresAt: local.expiresAt, ttlMs: local.ttlMs };
    }
    if (local) this.local.delete(key);

    await mkdir(this.dir, { recursive: true });
    const file = this.fileFor(key);

    // Mutations of an existing lockfile are serialized by the sidecar mutex.
    return this.withFileLock(file, async () => {
      const now = Date.now();
      const expiresAt = now + ttlMs;
      const rec = await this.read(file);
      if (rec && rec.expiresAt > now && rec.contextId === contextId) {
        // Join: add this worker to the shared context.
        const workers = [...rec.workers];
        if (!workers.includes(workerId)) workers.push(workerId);
        workers.sort();
        await this.writeAtomic(file, JSON.stringify({ contextId: rec.contextId, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs }));
        this.local.set(key, { contextId, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs, workers });
        return { isNew: false, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs };
      }
      if (rec && rec.expiresAt > now) return null;

      // Fresh acquire: no file, stale, or corrupt.
      await this.writeAtomic(file, JSON.stringify({ contextId, workers: [workerId], expiresAt, ttlMs }));
      this.local.set(key, { contextId, expiresAt, ttlMs, workers: [workerId] });
      return { isNew: true, workers: [workerId], expiresAt, ttlMs };
    });
  }

  async release(opts: StoreReleaseOptions): Promise<ReleaseResult[]> {
    const { keys, contextId, workerId } = opts;
    const results: ReleaseResult[] = [];
    for (let i = 0; i < keys.length; i++) results.push(await this.releaseOne(keys[i]!, contextId, workerId));
    return results;
  }

  private async releaseOne(key: string, contextId: string, workerId: string): Promise<ReleaseResult> {
    // The file is authoritative; mutate under the mutex.
    const file = this.fileFor(key);
    return this.withFileLock(file, async () => {
      const rec = await this.read(file);
      if (!rec) {
        this.local.delete(key);
        return 'notFound';
      }
      if (rec.contextId !== contextId) {
        this.local.delete(key);
        return 'notOwner';
      }

      const workers = [...rec.workers];
      const index = workers.indexOf(workerId);
      if (index === -1) {
        this.local.delete(key);
        return 'notOwner';
      }
      workers.splice(index, 1);

      if (workers.length === 0) {
        await rm(file, { force: true });
        this.local.delete(key);
        this.notify(key);
        return 'ok';
      }

      await this.writeAtomic(file, JSON.stringify({ contextId: rec.contextId, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs }));
      this.local.delete(key);
      return 'ok';
    });
  }

  async subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    await mkdir(this.dir, { recursive: true });
    let resolveAwake!: () => void;
    const awakePromise = new Promise<void>((resolve) => { resolveAwake = resolve; });

    let set = this.listeners.get(key);
    if (!set) {
      set = new Set();
      this.listeners.set(key, set);
      this.ensureWatcher();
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

  async getState(key: string): Promise<LockState | null> {
    const file = this.fileFor(key);
    return this.withFileLock(file, async () => {
      const rec = await this.read(file);
      if (!rec || rec.expiresAt <= Date.now()) return null;
      return { contextId: rec.contextId, workers: [...rec.workers].sort(), expiresAt: rec.expiresAt };
    });
  }

  async list(): Promise<string[]> {
    let names: string[];
    try {
      names = await readdir(this.dir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return []; // no dir yet
      this.logger.warn(`could not list lock directory "${this.dir}"`, { dir: this.dir, err });
      return [];
    }
    const keys: string[] = [];
    const now = Date.now();
    for (const name of names) {
      if (!name.endsWith('.lock')) continue;
      const file = path.join(this.dir, name);
      const rec = await this.read(file);
      if (rec !== null && rec.expiresAt > now) keys.push(this.untransform(name.slice(0, -'.lock'.length)));
    }
    return keys;
  }

  /** Removes stale mutexes and expired/unreadable lockfiles; optional cleanup. */
  async sweep(): Promise<void> {
    let names: string[];
    try {
      names = await readdir(this.dir);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return;
      this.logger.warn(`could not list lock directory "${this.dir}"`, { dir: this.dir, err });
      return;
    }

    const now = Date.now();
    for (const name of names) {
      const file = path.join(this.dir, name);
      if (name.endsWith('.mutex')) {
        await this.clearStale(file);
      } else if (name.endsWith('.lock')) {
        // Expiry comes from the record (no heartbeat); remove under the mutex
        // so it cannot race a join/release.
        await this.withFileLock(file, async () => {
          const rec = await this.read(file);
          if (!rec || rec.expiresAt <= now) await rm(file, { force: true }).catch(() => {});
        });
      }
    }
  }

  async close(): Promise<void> {
    this.local.clear();
    this.listeners.clear();
    this.watcher?.close();
    this.watcher = null;
  }

  private fileFor(key: string): string {
    return path.join(this.dir, `${this.transform(key)}.lock`);
  }

  private async read(file: string): Promise<FileRecord | null> {
    try {
      const parsed = JSON.parse(await readFile(file, 'utf8')) as Partial<FileRecord>;
      if (typeof parsed.contextId !== 'string' || !Array.isArray(parsed.workers)) return null;
      return {
        contextId: parsed.contextId,
        workers: parsed.workers,
        expiresAt: Number(parsed.expiresAt),
        ttlMs: Number(parsed.ttlMs),
      };
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      this.logger.warn(`could not read lock file "${file}"`, { file, err });
      return null;
    }
  }

  private notify(key: string): void {
    const set = this.listeners.get(key);
    if (set) for (const cb of set) cb();
  }

  /** Atomic write via temp + rename. */
  private async writeAtomic(file: string, data: string): Promise<void> {
    const tmp = `${file}.tmp-${process.pid}-${randomUUID()}`;
    try {
      await writeFile(tmp, data);
      await rename(tmp, file);
    } catch (err) {
      await rm(tmp, { force: true }).catch(() => {});
      throw err;
    }
  }

  /**
   * Runs `fn` under an exclusive sidecar mutex (`open(..., 'wx')`). Retries on
   * contention, clears stale mutexes, and unlinks only the mutex it owns
   * (same dev/ino).
   */
  private async withMutex<T>(mutexFile: string, fn: () => Promise<T>): Promise<T> {
    for (;;) {
      let fh: Awaited<ReturnType<typeof open>>;
      try {
        fh = await open(mutexFile, 'wx');
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
        await this.clearStale(mutexFile);
        await new Promise((r) => setTimeout(r, 5 + Math.floor(Math.random() * 15)));
        continue;
      }

      let dev: number | undefined;
      let ino: number | undefined;
      try {
        const st = await fh.stat();
        dev = st.dev;
        ino = st.ino;
        await fh.writeFile(`${process.pid}:${randomUUID()}`);
        return await fn();
      } finally {
        try {
          await fh.close();
        } catch (err) {
          this.logger.error(`could not close mutex file "${mutexFile}"`, { mutexFile, err });
        }
        await this.unlinkIfSame(mutexFile, dev, ino);
      }
    }
  }

  private withFileLock<T>(file: string, fn: () => Promise<T>): Promise<T> {
    return this.withMutex(`${file}.mutex`, fn);
  }

  private async unlinkIfSame(file: string, dev: number | undefined, ino: number | undefined): Promise<void> {
    if (dev === undefined || ino === undefined) return;
    try {
      const cur = await stat(file);
      if (cur.dev === dev && cur.ino === ino) await rm(file, { force: true });
    } catch {
      // Gone or replaced: never touch another owner's file.
    }
  }

  private async clearStale(file: string): Promise<void> {
    try {
      const st = await stat(file);
      if (Date.now() - st.mtimeMs <= this.mutexStaleMs) return;
      const cur = await stat(file);
      if (cur.dev === st.dev && cur.ino === st.ino) await rm(file, { force: true });
    } catch {
      // Already gone.
    }
  }

  private ensureWatcher(): void {
    if (this.watcher) return;
    this.watcher = watch(this.dir, (eventType, filename) => {
      if (eventType !== 'rename') return;
      if (filename != null && String(filename).endsWith('.mutex')) return;
      for (const set of this.listeners.values()) for (const cb of set) cb();
    });
    this.watcher.on('error', (err) => this.logger.error(`lock watcher error for "${this.dir}"`, { dir: this.dir, err }));
  }
}
