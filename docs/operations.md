# Operations

This is the production checklist for `drlock`. The model and failure semantics
are in [Architecture](architecture.md); per-backend setup is in the package
READMEs.

## Metrics and logs

Metrics are the first operational signal. A lock stuck on a live holder is the
main failure mode, and aggregated metrics find it far better than per-event
debug logging. Production already carries too much debug traffic to enable
lock-level tracing everywhere; always-on aggregates are affordable and reveal
the pattern, while WARN/ERROR logs explain a specific incident.

Use the optional [reporter](../packages/core/src/types.ts#L94) for
`acquired`/`released`/`acquireFailed` events.

Metrics are off by default. Configure the reporter on every manager before
production; without it, events are discarded and you lose the main diagnostic
signal.

### Metrics to collect

- **Hold duration histogram** — `released.durationMs`, aggregated per minute or
  10 minutes by **call source**, backend, and key namespace/prefix.
  Call source is the top user frame captured at acquisition
  ([call site](../packages/core/src/call-site.ts#L11)); normalize it to
  function/file:line, never use the full stack as a label.
- **`durationTTL` histogram** — `released.durationMs / released.ttlMs` for the
  same lease, with the same aggregation. Call source is the most obvious way to
  see which code path holds locks near expiry:
  - near `1` means the critical section is close to expiry;
  - above `1` means it overran the lease; check watchdog/expiry logs for that
    lock.
- **Acquire wait histogram** — `acquired.waitMs` for p50/p95/p99; compare with
  `acquireTimeoutMs`. `acquired` is emitted when the store record is created, not
  for a local reentry or a cross-process join, so join wait time may be absent.
- **Long acquire is also a signal** — contention alone raises wait time. If the
  same call source also has a high `durationTTL`, suspect a stalled critical
  section, a lock-order bug, or a deadlock-prone path, not just load.
- **Failure signals** — the reporter emits `acquireFailed.reason`
  (`timeout`/`error`). Watchdog expiry, stale/double release, and release
  `notOwner`/`notFound` are WARN/ERROR log events, not reporter events; count them
  from logs or instrument a wrapper.
- **Retry/reconnect signals** — Redis retry warnings and subscription reconnect
  warnings are logged; PostgreSQL internal retries are silent and only the final
  error surfaces. Neither is emitted by the reporter; derive counters from logs
  or a wrapper if you need them.

Use histograms, never averages. If the scale is unknown, use logarithmic buckets
starting at 10 ms with a 1.5 multiplier for bucket boundaries
([VictoriaMetrics-style `vmrange`](https://docs.victoriametrics.com/victoriametrics/keyconcepts/#histogram)).

Avoid raw `contextId` as a metric label: it has unbounded cardinality. The
reporter's `workerId` is a random per-manager UUID, so do not use it as a label
either. Prefer call source, key prefix/namespace, backend, and operation.
Aggregate over 1-minute or 10-minute windows so short spikes stay visible
without making the dashboard unreadable.

Treat any `ABNORMAL: lease expired` or stale-release warning as an incident.
Alert on a rising `durationTTL` p99, expiry count, and acquire failure rate.

### Logger

Do not ship with [`noopLogger`](../packages/core/src/logger.ts#L3). The default
[`consoleLogger`](../packages/core/src/logger.ts#L8) writes warn/error to the
console; wrap pino, winston, or your structured logger with the same `warn`/
`error` interface and give it to both the manager and the store.

- Keep **WARN and ERROR** events. Do not sample abnormal expiry, stale/double
  release, close/release failures, or subscribe/reconnect errors.
- Retry warnings are high-volume; sample them only if a matching metric counter
  still records every attempt.
- Emit structured fields (`key`, `contextId`, `trace`, `err`, plus store-specific
  fields such as `file`/`channel`) and send them to a durable sink. Metrics events
  carry `workerId`; logs do not include it by default. Avoid logging secrets and
  treat keys as potentially sensitive.
- Alert on `ABNORMAL: ... lease expired`, stale release, failed release, close
  force-release, and repeated reconnect/retry messages. Metrics show the trend;
  logs show the exact lock and caller.
- The library has no info/debug chatter: every notable lifecycle event is WARN or
  ERROR.

### Inspection

- [`getLockInfo()`](../packages/core/src/lock-manager.ts#L176) is for targeted
  inspection. [`getLockInfoAll()`](../packages/core/src/lock-manager.ts#L188) is
  `list()` plus one state read per key (N+1); do not call it on a hot path or
  large namespace.
- Reconnect handling is tested at store level. Cross-worker reconnect is not in
  the shared suite; verify it with your own proxy/fault injection if it matters.

## Process model

- Run one [`LockManager`](../packages/core/src/lock-manager.ts#L75) per process.
  Do not share a manager or its
  [`workerId`](../packages/core/src/lock-manager.ts#L100).
- A context normally maps to one request, RPC call, timer call, or event.
  Creating a fresh context per request is the default.
- Avoid long-lived or global contexts for unrelated work: they share locks and
  reentrant state, so work that should contend can accidentally join. A
  long-lived id belongs to a business process that genuinely spans requests and
  workers.
- A context can span workers; a join shares the existing deadline and never
  extends it.

## Cross-worker calls

When a request/response call goes to another worker and that work may request
the same locks, propagate the current [`contextId`](architecture.md#terms)
over the protocol — HTTP header, gRPC metadata, queue message, or any internal
envelope — and run the handler inside
[`runInContext(receivedId, fn)`](../packages/core/src/lock-manager.ts#L113).

The remote worker joins the caller's context, so a repeated acquire is reentrant
instead of a self-deadlock. This applies to synchronous/sub-requests that belong
to the same logical task. Do not propagate it into truly independent background
work; use [`runInNewContext()`](../packages/core/src/lock-manager.ts#L129) there.

## TTL sizing

- There is no lease renewal. Start with `ttlMs` at 2–5× the p99 critical-section
  time, plus headroom for expected pauses (GC, event-loop delay, VM migration).
  See [`AcquireOptions`](../packages/core/src/types.ts#L100).
- If work can overrun, the watchdog aborts the cooperative
  [`expirySignal`](../packages/core/src/lease.ts#L15) and best-effort releases the
  store record ([watchdog](../packages/core/src/lock-manager.ts#L287)). It cannot
  stop synchronous code.
- A resource that must reject stale writers needs its own version/CAS check.
  A lease alone is not enough.

## Timeouts

- [`acquireTimeoutMs`](../packages/core/src/types.ts#L101) bounds client-side
  waiting, but it cannot cancel an in-flight store operation. A late success is
  released best-effort.
- Always configure driver timeouts as the primary bound:
  - Redis `commandTimeout` and `connectTimeout`;
  - PostgreSQL `statement_timeout`, `query_timeout`, and pool
    `connectionTimeoutMillis`.
- Driver retries are at-least-once. A retried release may look stale after it
  already applied; logs can contain the attempt.

## Redis

- For large or busy deployments, use a dedicated Redis instance or primary for
  locks, separate from caches and unrelated data. Small deployments can share it
  when lock keys cannot be evicted and other traffic cannot starve locking.
- Lock keys must never be evicted. Use `noeviction` on a shared instance (writes
  fail when full) or a dedicated instance. A lock TTL does not protect a key from
  `maxmemory` eviction, and eviction can break mutual exclusion.
- Redis Cluster and Redlock/quorum are not supported targets. Quorum needs a
  separate [`LockStore`](../packages/core/src/types.ts#L152) implementation with its
  own timing and failure model, not a flag. A failover can lose locks and briefly
  allow overlap; recover with TTL, watchdog, and resource-side version/CAS.
- Provide a command client and a separate subscriber client
  ([`RedisStore`](../packages/redis/src/redis.ts#L155),
  [`ReconnectingRedisSubscriber`](../packages/redis/src/reconnecting-subscriber.ts#L9)).
  The subscriber connection is used only for subscriptions/wakeups; lock commands
  go through the command client. Without a subscriber, the manager uses polling.
- [`list()`](../packages/redis/src/redis.ts#L220) exhausts a Lua `SCAN`; a large
  lock namespace can block that Redis. Keep introspection off hot paths and
  protect it from untrusted callers.

## PostgreSQL

- Use one PostgreSQL primary for all lock clients. The database is the clock and
  lock authority; expiry uses `clock_timestamp()`, not client time. See
  [`PostgresStore`](../packages/postgres/src/postgres.ts#L112).
- Every worker can call
  [`migrateSchema()`](../packages/postgres/src/postgres.ts#L160) at startup: a
  per-table advisory lock serializes concurrent calls, so one migrates and the rest
  re-check. A drifted table is rebuilt by `migrateSchema()` and its rows are lost.
  [`validateSchema()`](../packages/postgres/src/postgres.ts#L149) is check-only
  (fail fast) if you prefer a separate migration job.
- Keep the pool at a sane size and provide a
  [`ReconnectingPgListener`](../packages/postgres/src/reconnecting-listener.ts#L16)
  for `LISTEN/NOTIFY`. Without a listener, correctness falls back to polling.
- Use READ COMMITTED. Stricter isolation raises `0A000` unless the store wraps
  queries with `isolationLevel: 'read committed'`
  ([store](../packages/postgres/src/postgres.ts#L112)).
- [`sweep()`](../packages/postgres/src/postgres.ts#L180) is periodic maintenance
  for expired/orphan rows. It is not required for correctness because acquire
  ignores/replaces expired rows, but run it periodically to clean garbage left by
  failures.

## FileStore

- Use one host and a local filesystem
  ([`FileStore`](../packages/core/src/file.ts#L74)). NFS and object-store mounts
  are untested; atomic rename, exclusive create, mtime, and watcher semantics
  differ.
- Protect the lock directory with restrictive permissions. FileStore creates a
  missing directory with mode `0700` and new files with mode `0600`; existing
  directory permissions and umask are yours to manage.
- [`sweep()`](../packages/core/src/file.ts#L232) removes expired lock files and
  abandoned `.mutex` files. It is not required for correctness because acquire
  ignores expired records and a contender clears a mutex older than
  [`mutexStaleMs`](../packages/core/src/file.ts#L18), but run it periodically to
  clean garbage left by failures.
- The sidecar `.mutex` is best-effort, not an OS file lock. Stale age is
  independent of lease TTL; a process paused inside a mutation longer than
  `mutexStaleMs` can theoretically race stale-mutex cleanup even with heartbeat
  and `dev/ino` checks. For strict cross-process file coordination, use a custom
  OS-lock store or Redis/PostgreSQL with resource-side fencing.

## Shutdown

1. Stop accepting new work.
2. `await locks.waitAllReleased(timeoutMs)`
   ([code](../packages/core/src/lock-manager.ts#L320)).
3. `await locks.close(timeoutMs)`
   ([code](../packages/core/src/lock-manager.ts#L198)).

[`close()`](../packages/core/src/lock-manager.ts#L198) force-releases local
records, stops watchdogs, clears local state, and closes the store. It cannot stop
running callbacks: closing during live critical sections can let another worker
acquire while old code still writes. Use
[`expirySignal`](../packages/core/src/lease.ts#L15) for cooperative cancellation
during lease expiry, not as a shutdown signal.

## Security

Read [SECURITY.md](../SECURITY.md).
