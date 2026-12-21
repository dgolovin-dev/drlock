import { randomUUID } from 'node:crypto';
import { watch } from 'node:fs';
import { link, mkdir, open, readFile, readdir, rename, rm, stat, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { consoleLogger } from './logger.ts';
import type { AcquireResult, FileStoreLogFields, LockState, LockStore, LockSubscription, Logger, ReleaseResult, StoreAcquireOptions, StoreReleaseOptions } from './types.ts';

type FileRecord = { contextId: string; workers: string[]; expiresAt: number; ttlMs: number };

class MutexLostError extends Error {
  constructor(file: string) {
    super(`FileStore: mutex ownership lost for "${file}"`);
    this.name = 'MutexLostError';
  }
}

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

const UTF16_KEY_PREFIX = 'u16~';

function hasUnpairedSurrogate(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < value.length ? value.charCodeAt(i + 1) : 0;
      if (next >= 0xdc00 && next <= 0xdfff) {
        i += 1;
        continue;
      }
      return true;
    }
    if (code >= 0xdc00 && code <= 0xdfff) return true;
  }
  return false;
}

function defaultEscape(key: string): string {
  // UTF-8 replaces unpaired surrogates with U+FFFD; encode their UTF-16 code
  // units losslessly under a prefix that cannot collide with base64url.
  if (hasUnpairedSurrogate(key)) {
    return UTF16_KEY_PREFIX + Buffer.from(key, 'utf16le').toString('base64url');
  }
  return Buffer.from(key).toString('base64url');
}

function defaultUnescape(stored: string): string {
  if (stored.startsWith(UTF16_KEY_PREFIX)) {
    return Buffer.from(stored.slice(UTF16_KEY_PREFIX.length), 'base64url').toString('utf16le');
  }
  return Buffer.from(stored, 'base64url').toString('utf8');
}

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
    try {
      for (const key of keys) results.push(await this.acquireOne(key, contextId, workerId, ttlMs));
      return results;
    } catch (err) {
      for (let i = 0; i < results.length; i++) {
        if (results[i] === null) continue;
        try {
          await this.releaseOne(keys[i]!, contextId, workerId);
        } catch {
          // Best-effort rollback; keep the original acquire error.
        }
      }
      throw err;
    }
  }

  private async acquireOne(key: string, contextId: string, workerId: string, ttlMs: number): Promise<AcquireResult | null> {
    await mkdir(this.dir, { recursive: true, mode: 0o700 });
    const file = this.fileFor(key);

    // File is authoritative: no in-memory fast path, so a join always
    // persists the worker id before another worker can release.
    return this.withFileLock(file, async (assertOwned) => {
      const now = Date.now();
      const expiresAt = now + ttlMs;
      const rec = await this.read(file);
      if (rec && rec.expiresAt > now && rec.contextId === contextId) {
        // Join: add this worker to the shared context.
        const workers = [...rec.workers];
        if (!workers.includes(workerId)) workers.push(workerId);
        workers.sort();
        await this.writeAtomic(file, JSON.stringify({ contextId: rec.contextId, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs }), assertOwned);
        return { isNew: false, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs };
      }
      if (rec && rec.expiresAt > now) return null;

      // Fresh acquire: no file, stale, or corrupt.
      await this.writeAtomic(file, JSON.stringify({ contextId, workers: [workerId], expiresAt, ttlMs }), assertOwned);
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
    return this.withFileLock(file, async (assertOwned) => {
      const rec = await this.read(file);
      if (!rec) return 'notFound';
      if (rec.contextId !== contextId) return 'notOwner';

      const workers = [...rec.workers];
      const index = workers.indexOf(workerId);
      if (index === -1) return 'notOwner';
      workers.splice(index, 1);

      if (workers.length === 0) {
        await assertOwned();
        await rm(file, { force: true });
        this.notify(key);
        return 'ok';
      }

      await this.writeAtomic(file, JSON.stringify({ contextId: rec.contextId, workers, expiresAt: rec.expiresAt, ttlMs: rec.ttlMs }), assertOwned);
      return 'ok';
    });
  }

  async subscribe(key: string, signal: AbortSignal): Promise<LockSubscription> {
    await mkdir(this.dir, { recursive: true, mode: 0o700 });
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
      try {
        const rec = await this.read(file);
        if (rec !== null && rec.expiresAt > now) keys.push(this.untransform(name.slice(0, -'.lock'.length)));
      } catch {
        // Unreadable file: skip it rather than failing the whole listing.
      }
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
        try {
          await this.withFileLock(file, async (assertOwned) => {
            const rec = await this.read(file);
            if (!rec || rec.expiresAt <= now) {
              await assertOwned();
              await rm(file, { force: true }).catch(() => {});
            }
          });
        } catch {
          // Unreadable file: leave it in place for the next sweep.
        }
      }
    }
  }

  async close(): Promise<void> {
    this.listeners.clear();
    this.watcher?.close();
    this.watcher = null;
  }

  private fileFor(key: string): string {
    return path.join(this.dir, `${this.transform(key)}.lock`);
  }

  private async read(file: string): Promise<FileRecord | null> {
    let raw: string;
    try {
      raw = await readFile(file, 'utf8');
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      this.logger.warn(`could not read lock file "${file}"`, { file, err });
      throw err;
    }
    try {
      const parsed = JSON.parse(raw) as Partial<FileRecord> | null;
      if (parsed === null || typeof parsed !== 'object' || typeof parsed.contextId !== 'string' || !Array.isArray(parsed.workers)) {
        return null;
      }
      return {
        contextId: parsed.contextId,
        workers: parsed.workers,
        expiresAt: Number(parsed.expiresAt),
        ttlMs: Number(parsed.ttlMs),
      };
    } catch (err) {
      this.logger.warn(`could not parse lock file "${file}"`, { file, err });
      return null;
    }
  }

  private notify(key: string): void {
    const set = this.listeners.get(key);
    if (set) for (const cb of set) cb();
  }

  /** Atomic write via temp + rename, re-checking mutex ownership right before publishing. */
  private async writeAtomic(file: string, data: string, assertOwned: () => Promise<void>): Promise<void> {
    const tmp = `${file}.tmp-${process.pid}-${randomUUID()}`;
    try {
      await writeFile(tmp, data, { mode: 0o600 });
      await assertOwned();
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
  private async withMutex<T>(mutexFile: string, fn: (assertOwned: () => Promise<void>) => Promise<T>): Promise<T> {
    for (;;) {
      let fh: Awaited<ReturnType<typeof open>>;
      try {
        fh = await open(mutexFile, 'wx', 0o600);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
        await this.clearStale(mutexFile);
        await new Promise((r) => setTimeout(r, 5 + Math.floor(Math.random() * 15)));
        continue;
      }

      let dev: number | undefined;
      let ino: number | undefined;
      let heartbeat: ReturnType<typeof setInterval> | undefined;
      const heartbeatMs = Math.max(10, Math.min(1_000, Math.floor(this.mutexStaleMs / 3)));
      const assertOwned = async (): Promise<void> => {
        const cur = await stat(mutexFile);
        if (cur.dev !== dev || cur.ino !== ino) throw new MutexLostError(mutexFile);
      };
      try {
        const st = await fh.stat();
        dev = st.dev;
        ino = st.ino;
        await fh.writeFile(`${process.pid}:${randomUUID()}`);
        heartbeat = setInterval(() => {
          void fh.utimes(new Date(), new Date()).catch(() => {});
        }, heartbeatMs);
        heartbeat.unref?.();
        return await fn(assertOwned);
      } catch (err) {
        if (err instanceof MutexLostError) continue;
        throw err;
      } finally {
        if (heartbeat !== undefined) clearInterval(heartbeat);
        try {
          await fh.close();
        } catch (err) {
          this.logger.error(`could not close mutex file "${mutexFile}"`, { mutexFile, err });
        }
        await this.unlinkIfSame(mutexFile, dev, ino);
      }
    }
  }

  private withFileLock<T>(file: string, fn: (assertOwned: () => Promise<void>) => Promise<T>): Promise<T> {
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
      if (cur.dev !== st.dev || cur.ino !== st.ino) return;
      const quarantine = `${file}.stale-${process.pid}-${randomUUID()}`;
      try {
        await rename(file, quarantine);
      } catch {
        return;
      }
      try {
        const moved = await stat(quarantine);
        if (moved.dev === st.dev && moved.ino === st.ino) {
          await rm(quarantine, { force: true }).catch(() => {});
          return;
        }
        // A fresh mutex replaced the stale one between stat and rename.
        // Restore it without clobbering another owner; the fresh owner also
        // checks ownership before mutating, so a lost mutex can only retry.
        await link(quarantine, file).catch(() => {});
        await rm(quarantine, { force: true }).catch(() => {});
      } catch {
        await rm(quarantine, { force: true }).catch(() => {});
      }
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
