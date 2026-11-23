# @drlock/core

Distributed, reentrant lock manager for Node.js. The lock **context** is a
shareable logical id (AsyncLocalStorage), so reentrancy works across processes,
not just within one call stack. Storage is pluggable: `MemoryStore` and
`FileStore` ship here; `@drlock/redis` and `@drlock/postgres` add cross-machine
backends.

## Install

```sh
npm i @drlock/core
# distributed stores:
npm i @drlock/redis ioredis
npm i @drlock/postgres pg
```

Requires Node 22.6+ (native strippable TypeScript, no build step).

## Quick start

```ts
import { FileStore, LockManager } from '@drlock/core';

const locks = new LockManager(new FileStore({ dir: '/var/locks' }), {
  ttlMs: 10_000,          // lease duration (never renewed)
  acquireTimeoutMs: 5_000,
});

await locks.runLocked('invoice:42', async () => {
  // critical section; reentrant for the same context id
});

await locks.close();
```

`FileStore` works across processes on one host (workers sharing a filesystem).
For other machines use `new RedisStore(...)` / `new PostgresStore(...)` from the
driver packages.

## Choosing a store

| Store | Use when |
|---|---|
| `MemoryStore` | Tests and local dev only. State is process-local; it does not coordinate other processes. |
| `FileStore` | Multiple workers/processes on **one host** sharing a filesystem (node cluster, PM2, containers with a shared volume). Not for multiple machines. |
| `@drlock/redis` | Distributed/multi-host environment — the preferred production option (fast, Pub/Sub wakeup, Lua atomicity). |
| `@drlock/postgres` | Distributed environment where Postgres is already in the stack and you do not want to add Redis. Same guarantees via row locks + LISTEN/NOTIFY. |

Details:

- `FileStore({ dir, keyTransformer?, keyUntransformer?, mutexStaleMs?, logger? })`
  — portable reference implementation with atomic lockfiles and a sidecar mutex;
  `sweep()` removes stale mutex/expired lock files. Kernel `flock` or an object
  store are valid custom `LockStore` implementations if you need them. A custom `keyTransformer` must be
  paired with `keyUntransformer` (used by `list()`); `list()` skips expired
  lockfiles.
- `@drlock/redis` — Lua scripts, Pub/Sub wakeup, worker-set holders.
- `@drlock/postgres` — table + row locks, LISTEN/NOTIFY, worker-set holders.
  `acquire`/`release` require **READ COMMITTED**; PostgreSQL treats **READ
  UNCOMMITTED** as READ COMMITTED and accepts it too. Stricter levels raise
  SQLSTATE `0A000`. `isolationLevel: null` keeps the pool/role default (which must be
  READ COMMITTED or READ UNCOMMITTED); set `isolationLevel: 'read committed'` to
  override a stricter default — this adds `BEGIN`/`COMMIT` around store queries.

All stores follow the same contract: atomic per call, results in input order,
release removes the caller's worker (notOwner/notFound otherwise), delete on release,
`getState()` returns `null` when free, `subscribe(key, signal)` requires an
`AbortSignal` (it is also the unsubscribe) and is only a wakeup hint.
Redis/Postgres retry transient driver errors (at-least-once).


## Contexts and reentrancy

- `runLocked(keys, fn)` / `runLocked(keys, opts, fn)` acquires, runs `fn` inside a
  lock context, and releases in `finally`.
- `runInContext(id, fn)` runs `fn` as that context (or `runInContext(fn)` for the
  current/fresh context). Reuse an `id` in another process
  to **join** the same logical holder (same context, different worker).
- `runInNewContext(fn, onError?)` starts a fire-and-forget task in a fresh
  context; it does not join the caller's locks.
- Nested `acquire`/`runLocked` for the same key and context reenter via an
  in-memory counter — the store is only touched at the 0↔1 hold boundary.
- One process = one `LockManager`; each manager owns a unique auto-generated
  `workerId` used for store-level holder ids. Do not share a manager or its id.

Manual leases **must be acquired inside a lock context**: `runInContext`,
`runLocked`, or a request middleware that wraps handling in `runInContext`.
Otherwise every `acquire()` mints a fresh context id, so calls contend instead
of reentering and are not treated as one logical holder (the manager warns).

```ts
await locks.runInContext(`request:${requestId}`, async () => {
  const lease = await locks.acquire('k');   // same context -> reentrant
  try {
    // ...
  } finally {
    await lease.release();                  // or await using lease = await locks.acquire('k')
  }
});                                         // pass this id to another process to join
```

`tryAcquire()` is the non-blocking variant: it resolves `undefined` when the
lock is busy. Same context requirement applies.

## API

| Member | Purpose |
|---|---|
| `runLocked(keys, fn)` / `runLocked(keys, opts, fn)` | Acquire + run + release. |
| `acquire(keys, opts?)` | Returns a `Lease`; throws on timeout/abort. |
| `tryAcquire(keys, opts?)` | `Lease` or `undefined` immediately. |
| `runInContext(id, fn)` / `runInContext(fn)` | Run as a given/current context. |
| `runInNewContext(fn, onError?)` | Fire-and-forget fresh context. |
| `getLockInfo(key)` | Live `LockInfo` or `null` when free. |
| `getLockInfoAll()` | `Record<key, LockInfo>` of acquired locks. |
| `waitAllReleased(timeoutMs?)` | Resolves when this process holds nothing; optional timeout warns and returns. |
| `close(timeoutMs?)` | Force-releases local locks (best effort), clears state/timers, closes the store; optional bounded shutdown. |

`Lease`: `release(onNotOwner?)`, `remainingMs`, `expiresAt`,
`[Symbol.asyncDispose]()`.

`LockInfo`: `contextId`, `workers`, `expiresAt`, `remainingMs`,
`acquiredInThisContext`.

`release(onNotOwner?)` controls a non-owner/double release:
`'throw'` (throw `LockReleaseError`), `'ignore'` (silent), or `'warn'` (default
log). `runLocked` always releases with `'warn'`.

## Options

| Option | Default | Meaning |
|---|---|---|
| `ttlMs` | `10_000` | Lease duration; never auto-renewed. Positive integer. |
| `acquireTimeoutMs` | `60_000` | Max wait for acquisition. Non-negative integer. |
| `pollIntervalMs` | `5_000` | Polling safety net when wakeups are missed. Positive integer. |
| `idGenerator` | `randomUUID` | Context ids for `runInNewContext`/implicit contexts. |
| `captureTrace` | stack + call site | Trace captured at acquire and reused on release. |
| `logger` | console logger | `Logger<ManagerLogFields>` (`warn`/`error`). |
| `reporter` | none | Optional `MetricsReporter`. |

Per-call `AcquireOptions`: `ttlMs`, `acquireTimeoutMs`, `abortSignal`, `trace`.
Timing values are validated in the constructor and per call; empty key lists are rejected.

## Abort, TTL, shutdown

- `abortSignal` cancels a waiting `acquire`/`runLocked` with `LockAbortError`.
  If the lock was already obtained when the abort lands, it is released before
  the error is thrown. A store call already in flight is not interrupted (it
  must settle so an applied acquire is not abandoned).
- `acquireTimeoutMs` bounds the whole acquire, including an in-flight store call
  (client-side race with `LockAcquireTimeoutError`). A store success that lands
  after the deadline is best-effort released. This cannot cancel the server
  operation, so **always configure driver timeouts** (Redis command/connect
  timeout; Postgres `statement_timeout`/`query_timeout`) as the primary bound.
- TTL is never prolonged. Set a lease long enough for the critical section. A
  watchdog always runs per acquired lock: if the lease deadline passes before
  release, it logs an abnormal warning, best-effort releases the store record,
  and drops the local entry. A later `lease.release()` from the stale lease is a
  no-op.
- TTL locks are best-effort against a paused/slow holder: the watchdog can only
  detect the overrun after the deadline and cannot stop work already running. If
  the resource must reject stale writers, add resource-side fencing/version
  checks (conditional update/CAS) — without them, a holder that overran its lease
  may still write.
- Graceful shutdown: `await locks.waitAllReleased(timeoutMs?)` then `await locks.close()`.
  With a timeout, a still-held lock logs a warning and the call returns instead
  of hanging shutdown.
  `close(timeoutMs?)` force-releases all locks still held by this manager (best
  effort, ownership-checked), stops watchdogs, clears local state, and
  closes the store. Failed releases (`notOwner`) are logged and their
  records expire by TTL. With a timeout, it logs a warning and returns if
  shutdown stalls. `acquire()`/`tryAcquire()` after `close()` (or while an
  in-flight acquire is finishing) throw `LockManagerClosedError`. Calling
  `waitAllReleased()` after `close()` logs a warning and returns immediately.

## Errors

- `LockAcquireTimeoutError` — acquire deadline exceeded.
- `LockAbortError` — aborted via `abortSignal`.
- `LockReleaseError` — release with `onNotOwner: 'throw'` and not owned;
  also double release with `'throw'`.
- `LockManagerClosedError` — `acquire`/`tryAcquire` after `close()` (or an acquire
  that was in flight when close started).
- `LockSubscribeUnavailableError` — the store has no wakeup backend; `LockManager`
  swallows it and uses polling.

## Tracing and metrics

`captureTrace` defaults to the call stack plus the API call site; per-call
`trace` is merged over it **once at acquisition** and reused for the matching
release (release does not recapture the stack). `MetricsReporter` receives
`acquired` / `released` / `acquireFailed` events with `key`, `contextId`,
`workerId`, timing, and the trace. The logger is generic over field types
(`Logger<ManagerLogFields>`, drivers add their own fields).

See [`AGENTS.md`](AGENTS.md) for internals, [`../../PLAN.md`](../../PLAN.md) for
the full design.
