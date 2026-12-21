# AGENTS.md — @drlock/core

Core lock manager, contexts, lease, store contract, and the built-in
`MemoryStore`/`FileStore`. Distributed drivers live in `@drlock/redis` and
`@drlock/postgres`. Read root [`docs/architecture.md`](../../docs/architecture.md)
first; usage is in [`README.md`](README.md).

## Layout

- `src/types.ts` — public interfaces/options and the `LockStore` contract.
- `src/lock-manager.ts` — manager: contexts, acquire loop, release, watchdog.
- `src/lease.ts` — `Lease` (manual release, `using`/dispose).
- `src/memory.ts` / `src/file.ts` — built-in stores.
- `src/call-site.ts` — stack/call-site capture for traces.
- `src/logger.ts` — no-op/console loggers; `src/index.ts` — public exports.
- `test/` — manager, store contracts, contexts, call-site, cross-worker.

## Commands

```sh
npm run check                              # typecheck + all workspace tests
npm test --workspace @drlock/core
node --experimental-strip-types --test test/lock-manager.test.ts   # one file
```

Strippable TypeScript only (no `enum`/`namespace`/parameter properties),
relative imports with `.ts`, `node:test` + `node:assert/strict`. Dev runs `.ts`
natively; `npm run build` compiles to `dist/` for npm publishing.

## Invariants

- Store ops are atomic per call and return results in input order.
- Record = `{ contextId, workers (set of worker ids), expiresAt }`;
  `workers` is empty ⇒ free. Records are deleted on release/expiry.
- `release` removes only the caller's worker under the row/file/Lua lock:
  missing record ⇒ `'notFound'`; wrong context/worker ⇒ `'notOwner'`.
- `getState()` returns `null` when free. `subscribe(key, signal)` requires an
  `AbortSignal` (used as unsubscribe) and returns `{ awakePromise }`; awaiting it
  means the registration is active, while `awakePromise` resolves on
  release/reconnect/abort. An already-aborted signal registers nothing and
  returns an already-resolved `awakePromise`; abort/failure/close clean up only
  this store's backend subscriptions. It is a **hint**; the manager re-checks
  state and polls (`pollIntervalMs`) as the correctness net.
- TTL is never prolonged. The watchdog is always on: at the lease deadline it
  aborts `lease.expirySignal` (cooperative, not preemptive), logs an abnormal
  warning, best-effort releases the store record, and unlinks the local entry; a
  later release from that lease is rejected by identity check (warn by default,
  `'ignore'` silent, `'throw'` throws).
- TTL locks are best-effort after an overrun; `expirySignal` is cooperative and
  cannot stop a paused/synchronous holder. Strict protection needs resource-side
  fencing/version checks (CAS).
- Store-level acquire is idempotent per `(contextId, workerId)`: one manager per
  process with a unique auto-generated `workerId`, so a worker appears once.
- Local reentrancy counting (`this.locks[].count`) lives in `LockManager`; the
  store is touched only at the 0↔1 boundary. Local-acquired keys never reach it.
- Manual `acquire`/`tryAcquire` must run inside a context (`runInContext`/
  `runLocked`, e.g. request middleware); outside one, each call mints a fresh
  contextId, contends instead of reentering, and logs a warning.
- Abort is handled at the manager: pre-aborted signals throw immediately; after a
  successful acquisition an abort releases what was taken and throws. Store
  retries are deliberately not abortable — interrupting an ambiguous apply could
  orphan a lock until TTL.
- Driver-backed stores (Redis/Postgres) retry transient errors (`maxAttempts` 3,
  exponential); retries are at-least-once.

## Manager internals

- Context is `AsyncLocalStorage<{ id, isNew }>`; `runInContext(id, fn)` joins by
  id, `runInContext(fn)` uses the current/fresh context. Nested contexts warn when
  the outer context may hold locks.
- `acquireTimeoutMs` races the in-flight `store.acquire`; late successes are
  best-effort released. It cannot cancel the server call — drivers must have
  their own timeouts.
- Per-key in-memory `keyGenerations` invalidate store results that overlap a
  release/expiry/replacement, and `activeStoreAcquires` stays raised until a
  result is adopted or discarded; cleanup uses `skipHeld` so stale results never
  remove a newer hold. Local reentry hits are revalidated by LockState identity
  and deadline after awaits.
- `acquireKeys` is all-or-nothing (and rejects with `LockManagerClosedError`
  once `close()` starts, including in-flight store results): try every key non-blockingly, release partial
  results on failure, then either wait/retry, resolve `undefined`
  (`tryAcquire`), or throw timeout/abort.
- Waiting awaits `store.subscribe()` readiness, re-checks state after that and on
  every wakeup, and keeps a poll interval as the correctness net.
  `getState()`.
- Release loops over local counts, calls the store once per key when the local
  hold reaches zero, maps results, logs non-owner (or throws with
  `onNotOwner: 'throw'`), and emits `released`.
- `getLockInfo` maps store state to `LockInfo` (`acquiredInThisContext` compares
  `contextId`); `getLockInfoAll` uses `store.list()`.
- `waitAllReleased(timeoutMs?)` resolves when the local map is empty; an optional
  timeout logs a warning and resolves anyway. `close(timeoutMs?)` marks the manager closed,
  force-releases remaining locks (best effort, ownership-checked), clears
  local state/timers, resolves pending `waitAllReleased()`, and closes the
  store; an optional timeout logs and returns instead of hanging shutdown.
  Failed releases are logged; residual records expire by TTL. `waitAllReleased()`
  after close logs and returns.

## Options / defaults

`ttlMs` 10s, `acquireTimeoutMs` 60s, `pollIntervalMs` 5s (all validated: ttl/poll positive integers, timeout non-negative, each ≤ `MAX_TIMER_MS` = 2^31-1; watchdog delay is also clamped); empty keys rejected,
`idGenerator` `randomUUID`, `captureTrace` stack + call site, logger console,
reporter none. Per-call: `ttlMs`, `acquireTimeoutMs`, `abortSignal`, `trace`.

`workerId` is not configurable: generated per manager to enforce the unique-holder
contract. Metrics events expose it; manager log fields do not include it by
default.

## Built-in stores

- `MemoryStore`: `Map` + `Set` holders. Process-local, tests/dev only — never production.
- `FileStore`: `<encoded>.lock` JSON (`{ contextId, workers, expiresAt, ttlMs }`),
  atomic temp+rename writes (owner rechecked before rename), sidecar
  `<file>.mutex` with owner dev/ino check, heartbeat and quarantine stale cleanup,
  fs watcher wakeups, `sweep()` for stale mutex/expired lock files. No in-memory
  lock cache: the file is authoritative. Default encoding is base64url UTF-8;
  unpaired UTF-16 surrogates use `u16~` + base64url UTF-16LE. New dirs/files use
  modes `0700`/`0600`. Mutex stale cleanup is best-effort, not an OS file lock;
  a paused owner can theoretically race the ownership-check→rename/unlink window.
  Custom key encoding requires both `keyTransformer` + `keyUntransformer`;
  `list()` filters expired files.
- Drivers must keep the same semantics; see their own `AGENTS.md`.

## Postgres isolation note

`@drlock/postgres` `acquire`/`release` require **READ COMMITTED**. PostgreSQL
treats **READ UNCOMMITTED** as READ COMMITTED and accepts it as well; stricter
levels (REPEATABLE READ/SERIALIZABLE) raise SQLSTATE `0A000` from those calls.
`isolationLevel: null` uses the pool/role default (must be RC/RU);
`isolationLevel: 'read committed'` wraps store queries in `SET LOCAL`
transactions to override a stricter default (extra `BEGIN`/`COMMIT`
round-trips). This is a store contract detail callers need to know.

## Metrics / logging

`Logger<ManagerLogFields>` has `warn`/`error` only; fields include `key`,
`contextId`, `err`, `trace`, `expiresAt`, `now`. `MetricsReporter` is duck-typed:
`acquired`, `released`, `acquireFailed` (event objects with `workerId`, timing,
trace; `released.ttlMs` supports the `durationTTL` metric). Trace is captured at
acquisition and reused for release. Keep comments sparse and about *why*; match
surrounding style.

## Tests

- `lock-manager.test.ts` — contexts, reentrancy, timeout/abort, multilock.
- `memory.test.ts` / `file.test.ts` — store contracts, ownership, expiry, sweep.
- `owner.test.ts` — contexts, `runInNewContext`, nested-context warnings;
  `call-site.test.ts` — tracing.
- `cross-worker.test.ts` + `cross-worker.child.ts` — 9 shared cross-process
  scenarios (join, block, wakeup, expiry, multi-key, crash/TTL, introspection,
  join TTL), backed by `packages/core/test/cross-worker-suite.ts`.

Cross-store behavior (Redis/Postgres) lives in those packages; when changing the
`LockStore` contract, update all three stores and their tests.
