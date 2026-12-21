# Troubleshooting

Start with the lock record and the context:

```ts
await locks.getLockInfo('invoice:42');
locks.getContextId();
```

`getLockInfo()` is targeted; `getLockInfoAll()` is N+1 and intended for
introspection, not request paths.

## Acquire times out while the key looks free

- Inspect the store record. `null` means free; a live context/worker set means
  busy.
- Check whether the deadline is `acquireTimeoutMs`, not `ttlMs`.
- An in-flight store call cannot be cancelled. A late success is released
  best-effort; configure driver timeouts.
- Under multi-key acquisition, a partial set is released and the whole set is
  retried. Heavy contention can cause repeated retries.
- Collect 1-minute/10-minute **histograms**, not averages, from the
  [reporter](../packages/core/src/types.ts#L94): acquire wait time, hold
  `durationMs`, and especially `durationTTL = released.durationMs /
  released.ttlMs`, grouped by key prefix, backend, and call source. If the scale
  is unknown, use logarithmic buckets from 10 ms with a 1.5 multiplier for
  boundaries
  ([VictoriaMetrics-style `vmrange`](https://docs.victoriametrics.com/victoriametrics/keyconcepts/#histogram)).
  p99 `durationTTL` near 1 means the critical section is close to expiry; above 1
  means it overran. Also track `acquireFailed.reason` and timeout/error rates for
  retry amplification. See [Operations](operations.md#metrics-to-collect).

## A nested acquire contends instead of re-entering

- Manual `acquire()`/`tryAcquire()` must run inside `runInContext()`.
- Outside a context, every call gets a fresh id and logs a warning.
- `runInNewContext()` creates a new context by design.
- A different `contextId` contends even in the same process.
- `runLocked()` already establishes a context. Wrap it in `runInContext(id, ...)`
  only when you need to join an explicit shared context id.

## Nested context deadlocks

`runInContext(fn)` inside an outer context can deadlock if the outer code holds a
lock the inner context requests. The manager warns when the outer context may
hold locks. Use the current context, or move independent work to a queue.

## `LockReleaseError: notOwner` or `notFound`

- The lease expired and the watchdog dropped local state.
- The lock was reacquired or replaced by another context.
- The lease was already released.
- Only the final local release reaches the store.
- Keep the critical section inside `ttlMs`; use `runLocked()` or `await using`
  so release always runs.

## `ABNORMAL: lease expired`

The critical section exceeded `ttlMs`, the process paused, or the event loop was
blocked. The watchdog aborts `expirySignal`, best-effort releases, and drops
local state. Increase the TTL, remove blocking work from the critical section,
and add resource-side version/CAS if stale writes matter.

## A lock is stuck with a live holder

The watchdog only watches local locks and cannot stop a live process. Wait for
TTL, inspect `getLockInfo()`, and check the holder's logs. There is no central
reaper. A paused holder may wake after expiry; fencing/CAS is still required.

## Wakeups are slow or never arrive

- Without a subscriber/listener, the manager uses polling; this is expected.
- `LockSubscribeUnavailableError` is swallowed and switches to polling.
- Reconnect drops Pub/Sub or `LISTEN`; use
  `ReconnectingRedisSubscriber`/`ReconnectingPgListener`.
- A wakeup is a hint. The manager rechecks state; a missed signal is caught by
  polling.

## PostgreSQL raises `0A000`

The store requires READ COMMITTED (READ UNCOMMITTED is treated as equivalent).
Set `isolationLevel: 'read committed'` or change the pool/role default. Stricter
levels are rejected.

## PostgreSQL schema validation fails

Call `migrateSchema()` (every worker can — a per-table advisory lock serializes
concurrent calls). Drift in columns or the expiry index is reported. Migration
rebuilds a drifted table and drops its rows. Use `validateSchema()` for check-only
fail-fast.

## FileStore fails on NFS or object storage

Local filesystem only. NFS/object-store behavior for atomic rename, exclusive
create, mtime, and `fs.watch` is not guaranteed. Use Redis or PostgreSQL for
multi-host coordination.

## FileStore leaves a `.mutex` file

A writer crashed or stalled. A contender may clear a mutex older than
`mutexStaleMs` (default 10s; unrelated to lease `ttlMs`); `sweep()` removes
abandoned lock files. The owner refreshes mtime with a heartbeat and checks
`dev/ino` before mutations, but the sidecar mutex is best-effort: a process
paused inside a mutation longer than `mutexStaleMs` can be overtaken by stale
cleanup. Use Redis/PostgreSQL or a custom OS-lock store if strict file
coordination matters; keep host clocks sane and permissions restrictive.

## Redis failover loses or duplicates a lock

The Redis backend is single-primary, not a quorum system. A failover can lose
lock state and briefly break mutual exclusion. Recovery is TTL, watchdog, and
resource-side version/CAS; Redlock/quorum is not provided.

## `LockManagerClosedError`

`close()` was called before or during the acquire, or the manager is already
closed. Stop accepting work, `waitAllReleased()`, then `close()`.

## Introspection is slow

`getLockInfoAll()` is `list()` plus a per-key state read. Redis `list()` also
exhausts `SCAN` inside Lua and can block a large single-node instance. Use
`getLockInfo(key)` for hot paths and restrict introspection endpoints.
