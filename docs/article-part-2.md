# A distributed, reentrant lock for Node.js - Part 2: the lock that survived production

*The production half: fixed TTLs, all-or-nothing key sets, wakeups, the store contract, and metrics.*

*Code: [dgolovin-dev/drlock](https://github.com/dgolovin-dev/drlock). [Issues and PRs are welcome](https://github.com/dgolovin-dev/drlock/blob/main/CONTRIBUTING.md). Part 2*

[Part 1](https://github.com/dgolovin-dev/drlock/blob/main/docs/article-part-1.md) ended where the model became clear: a lock owned by a context id, reentrant across workers, with all-or-nothing multi-key acquisition. This part is the production half — the lease itself, the watchdog, wakeups, the store contract, and the metrics. Most sections close a gap that the first part deliberately left open.

## TTL and watchdog: bounded duration, loud failure

A lock without an expiry is a promise to hold forever; when the process dies or stalls, the resource is blocked until someone intervenes by hand. The TTL is how the lock gives up, and it is deliberately a fixed number chosen when the key is first acquired.

Fixed means fixed. A nested acquire that asks for a longer TTL gets a warning, not a longer [lease](https://en.wikipedia.org/wiki/Lease_%28computer_science%29): the deadline belongs to the outermost acquisition, and the inner code may be assuming more time than the context has. A cross-worker join inherits the same deadline. If a join could refresh it, a task could hop between workers and live indefinitely, and the task's maximum duration would stop being a property of the task.

That is also why there is no renewal. Renewal is a valid design — [Chubby](https://research.google/pubs/pub27897/) and [etcd](https://etcd.io/docs/v3.5/learning/api/#lease-api) keep leases alive — but it changes the failure mode. With a keeper, a stuck task ends only when the keeper fails too. A broken release path plus a healthy keeper is a lock that never frees. The failure this TTL wants to bound is not only "the process died" but "the code kept running past the task's intended end". Sizing is a judgment call: roughly two to five times the p99 critical-section time, plus headroom for GC, event-loop, and VM pauses. In this backend we settled on ten to twenty seconds. That number is not portable.

TTL sizing is not the only lever. Tasks are kept short in the first place: when one grows too large, it is split into a plan and a series of bounded chunks of work, each short and fixed in time. Sometimes the plan and progress live in a job record in the database — plan, current chunk, completed chunks — and each chunk takes its own locks. Orchestration then lives in explicit state, not in one long critical section. Planning may also look at a previous task of the same kind and decide whether to interrupt it or let it finish; that is where priority and a scheduler start to make sense. It is a separate topic and not used that often. The shape is closer to [workflow/BPMN engines](https://www.bpmn.org/) and [Airflow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html)-style schedulers than to a mutex: bounded steps, persisted progress, ordering outside the lock.

So if a lock needs a long TTL to cover a task, treat that as a design signal. More often than not, something is wrong with the task: it should be split, its progress persisted, or its ordering moved to a queue. A bigger TTL only makes the stuck window bigger.

The watchdog makes an overrun loud. Every local hold arms a timer for its deadline. If it fires before release, the manager aborts `lease.expirySignal`, makes a best-effort store release, drops the local entry, and logs an `ABNORMAL` warning with the key, context, deadline, and trace. If another context already took the key, the release returns `notOwner`, the log says so, and the local entry is still dropped. A later `release()` from the stale lease is rejected by identity and cannot remove the new holder's record.

```mermaid
sequenceDiagram
    participant Code
    participant Lease
    participant Store

    Code->>Store: acquire(key, ttl 10s)
    Store-->>Code: held until t=10
    Note over Code: critical section runs past t=10
    Lease-->>Code: expirySignal aborts, watchdog logs
    Code->>Store: best-effort release (may be notOwner)
    Note over Code: code can still run: the signal is cooperative
```

`expirySignal` is cooperative cancellation, not a kill switch. It can abort a `fetch`, a queue wait, or a timer that observes it; it cannot interrupt synchronous code or an awaited I/O that ignores the signal, and a blocked event loop delays the timer itself. A multi-key lease expires at the earliest key deadline and aborts when any key expires.

```ts
await locks.runLocked('player:4172', { ttlMs: 15_000 }, async (expirySignal) => {
  const res = await fetch(url, { signal: expirySignal }); // aborts if the lease expires
  // synchronous work still runs after expiry — the signal is cooperative
  return res;
});
```

None of this prevents a stale write. TTL bounds how long the mess can last; it does not make the write safe. The resource needs its own guard, enforced where the resource lives — the database row, the inventory record. In our flows that was usually a freeze: coins or items reserved for an exchange and blocked while it is in flight, released on completion or on its own timeout. A delta transaction was the other common form; more generally, a version or [compare-and-swap](https://en.wikipedia.org/wiki/Compare-and-swap) check, or [fencing](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) (Part 1, "Two different problems called lock"). The lock does not issue [fencing tokens](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html): its record is shorter-lived than the resource and can be recreated or lost on failover, so it is not a durable monotonic authority. Treat `ABNORMAL: ... lease expired` as an incident, not as routine noise.

## Multi-key locks without hold-and-wait

Part 1 stopped when multi-key acquisition became the unit of work. There are two ways to take a set of keys.

Sequentially: take one key, then the next, waiting when a key is busy. A caller that waits on a later key keeps the earlier ones, so hold time grows with the set size, and two callers that take the same keys in opposite order [deadlock](https://en.wikipedia.org/wiki/Deadlock). The fix is a fixed order — sort keys so every caller acquires in the same global order — which can then be refined into a fair lock: a queue serves waiters in arrival order and nobody starves.

Or in a loop: try the whole set, release whatever was acquired if any key is busy, wait, and retry. The manager implements this one. Nothing is held while waiting, so key order does not matter and a cycle has nowhere to form. Average hold time is lower, and the implementation is simpler. The cost is fairness: there is no queue, so on an overheated key single-key acquisitions can keep passing a multi-key batch and [starve it](https://en.wikipedia.org/wiki/Starvation_%28computer_science%29). We did not need fairness — our workload has no overheated keys, and we avoid them. An overheated key usually means the lock is too broad; the fix is to split it into something finer-grained, not to add a queue.

Keys are normalized and deduplicated. Keys already held locally by the same context re-enter through the refcount and never reach the store. The rest go to the store in one batch. If any key comes back busy, the manager releases every key it did acquire, in the store and locally, then waits for the busy key and retries the whole batch. Nothing waits while holding a partial set — a cycle needs a holder to keep one resource while waiting for another, and this path never does.

The manager does not sort keys: with no key held while another is awaited, batch order is irrelevant to deadlock.

`tryAcquire()` is the same path with waiting disabled: partial results are still released, and a busy key returns `undefined` (store errors and acquire timeouts can still throw). A multi-key lease covers exactly the keys acquired by that attempt and expires at the earliest deadline among them.

```ts
const lease = await locks.tryAcquire(['player:4172', 'player:9071']);
if (!lease) {
  // busy: any partial acquisition was already released
} else {
  try {
    // ...
  } finally {
    await lease.release();
  }
}
```

All-or-nothing is a statement about waiting, not about instantaneous global visibility: the partial set is briefly visible between the store call and its release, a window measured in a release round-trip, not a wait. Starvation only matters for overheated keys; there, you would track it in tracing and metrics: emit each acquisition attempt and the acquisition itself, measure wait time and attempt counts, with labels kept bounded to avoid a [cardinality explosion](https://prometheus.io/docs/practices/instrumentation/#do-not-overuse-labels). We had no such keys.

The stores execute the batch differently. In Redis each key is one atomic [Lua script](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/); scripts never interleave, the store pipelines the batch into one round-trip, and the manager's release-and-retry loop sits on top. In PostgreSQL the batch is one multi-statement script in a single transaction: the store sorts keys before emitting the statements and restores input order, so [row locks](https://www.postgresql.org/docs/current/explicit-locking.html) are taken deterministically and reverse-order deadlocks are avoided. A fail-fast variant (`NOWAIT`) is possible, but it moves waiting into the manager's retry loop and adds round-trips. The Postgres sort is an implementation choice in the store, not part of the `LockStore` contract.

The guarantee stays narrow: this removes hold-and-wait cycles for one pessimistic multi-key acquisition; sequential acquisitions in application code can still deadlock. When the key set is known, pass it to one call.

## Wakeups are a hint; polling is the correctness net

A waiter does not need to learn about a release immediately; it needs to learn about it eventually and stay correct when it does not. Wakeups are the fast path; polling is the guarantee.

The `LockStore` contract reflects that. `subscribe(key, signal)` returns a subscription whose registration promise resolves when the registration is active, and whose `awakePromise` resolves on a release, a reconnect, or an abort. There are four wakeup mechanisms behind it — Redis [Pub/Sub](https://redis.io/docs/latest/develop/interact/pubsub/), PostgreSQL [`LISTEN/NOTIFY`](https://www.postgresql.org/docs/current/sql-notify.html), [`fs.watch`](https://nodejs.org/api/fs.html#fswatchfilename-options-listener) for files, and in-process listeners — and one policy in the manager.

Registering a subscription takes time, and the lock can be released in the gap between the failed acquire and the registration becoming active. The manager closes that race on purpose: it awaits the registration promise, then immediately re-checks state before relying on the subscription. A release in that gap is caught by the recheck instead of being lost.

Notifications are not reliable either. Pub/Sub drops events across a reconnect, a `LISTEN` connection dies, and `fs.watch` events can be coalesced or missed on some platforms. A reconnect is treated as a wakeup: the adapter (`ReconnectingRedisSubscriber`, `ReconnectingPgListener`) reports it, active waiters are woken, and the next wait re-registers lazily. The lock may have been released while the connection was down; the wakeup only sends the waiter back to re-check state.

Polling is always running while a waiter waits: a timer fires at `min(pollIntervalMs, remaining deadline)` — capped by the poll interval and the remaining wait. The default is five seconds, so the worst-case latency of a missed wakeup is the poll interval. When a store has no wakeup backend, `subscribe()` throws `LockSubscribeUnavailableError`; the manager swallows it and the wait is polling-only. That is not an error state, just a store with fewer features.

The important part is what never happens: a wakeup never grants a lock. Every signal — release, reconnect, timeout, abort — makes the waiter re-read state or retry the acquire. A delayed, duplicated, or spurious wakeup costs a round-trip and nothing else. Wakeups are an optimization, and the manager treats them that way. There is no FIFO queue behind them either: several waiters can be woken by one release and race, and whoever wins in the store gets the key.

## The store contract and four backends

The `LockStore` interface is the line between the lock model and any one database: a handful of operations over records of `{ contextId, workers, expiresAt }`, with no knowledge of contexts, waiters, or metrics.

```ts
interface LockStore {
  acquire(opts: StoreAcquireOptions): Promise<(AcquireResult | null)[]>;
  release(opts: StoreReleaseOptions): Promise<ReleaseResult[]>;
  getState(key: string): Promise<LockState | null>;
  list(): Promise<string[]>;
  subscribe(key: string, signal: AbortSignal): Promise<{ awakePromise: Promise<void> }>;
  close(): Promise<void>;
}
```

The manager asks the store for five things: acquire a batch, release a batch, read one state, list keys, subscribe to wakeups. The contract adds a few rules:

- each key mutation is atomic; batch results reflect what happened per key and come back in input order;
- acquire is idempotent per `(contextId, workerId)`; a worker appears at most once, and the same context joining does not extend the deadline;
- release removes only the calling worker and returns `ok`, `notOwner`, or `notFound`; deleting the last worker deletes the record;
- a free key is `null` from `getState()`, not an empty record;
- a batch may return partial results; the manager releases the partial set and retries.

The last rule is why a store does not need a transaction around the whole key set: atomic per-key decisions and ordered results are enough to build mutual exclusion and all-or-nothing acquisition.

The [anti-vendor-lock](https://en.wikipedia.org/wiki/Vendor_lock-in) boundary was a requirement from day one: moving from MySQL to Cassandra or something else had to be possible without changing the lock's meaning. We avoided transaction-scoped database locks: a row lock dies with the transaction, cannot carry a context id, and does not fit a lock that outlives a request. The core primitive here — a long-lived external lock — needs only atomic conditional record operations.

Four backends, different mechanisms, one interface.

| Backend | Atomicity | Wakeup | Deployment |
|---|---|---|---|
| `MemoryStore` | In-process map | In-process listeners | One process; tests and dev only |
| `FileStore` | Lockfiles + sidecar mutex | `fs.watch` + polling | Processes on one host sharing a local filesystem |
| `RedisStore` | Lua scripts | Pub/Sub | Multiple machines; one dedicated primary |
| `PostgresStore` | Row locks in one multi-statement transaction | `LISTEN/NOTIFY` | Multiple machines |

`MemoryStore` is an in-process map for tests; it coordinates nothing. `FileStore` is the local multi-process option: lock files written with temp-plus-rename, a sidecar `.mutex` file to serialize writers, and `fs.watch` for wakeups. File locks, pipes, and sockets fit the single-host model. Network filesystems are a different problem: atomic rename, exclusive create, mtime, and watcher semantics differ between mounts, so the store is tested only on a local filesystem. Some mounts may work; others will force a full store rewrite.

`RedisStore` is the low-latency cross-machine option: each key operation is a [Lua script](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/), so it is atomic and never interleaves, and [Pub/Sub](https://redis.io/docs/latest/develop/interact/pubsub/) provides wakeups. We run locks on a dedicated single-node Redis with `noeviction`. It is not Redis Cluster or [Redlock](https://redis.io/docs/latest/develop/use/patterns/distributed-locks/): the supported target is one primary, and a failover can lose locks briefly. Transient driver errors are retried (at-least-once), so an ambiguous drop can re-apply a command; acquire is idempotent per context and worker to make that safe.

`PostgresStore` is more an existence proof than a default: a table, row locks, and [`LISTEN/NOTIFY`](https://www.postgresql.org/docs/current/sql-notify.html) are enough, because the contract only needs atomic per-key operations and a notification channel. Redis is cheaper in practice — a dedicated lock instance costs little, and a lock workload that overloads it is hard to picture. Quorum is a reliability question, not a speed one. Some details are Postgres-specific. First, expiry is decided by the database clock (`transaction_timestamp()` for a batch, `clock_timestamp()` for reads): the SQL takes a TTL and returns the remaining TTL, so client clock skew never affects validity. Second, the store requires [READ COMMITTED](https://www.postgresql.org/docs/current/transaction-iso.html); stricter isolation levels raise SQLSTATE `0A000`, because `SELECT ... FOR UPDATE` under repeatable read or serializable is nondeterministic. An `isolationLevel: 'read committed'` option wraps queries in `SET LOCAL` for pools with a stricter default, at the cost of extra `BEGIN`/`COMMIT` round-trips. Schema setup (`migrateSchema()`) is safe from every worker: a per-table [advisory lock](https://www.postgresql.org/docs/current/explicit-locking.html) serializes concurrent calls.

A DynamoDB or Cassandra adapter would look closer to Redis: single-key conditional writes, no row locks, limited transactions and scripting. The contract stays the same.

Another project had a similar long-lock mechanism on Postgres for cross-request locking. It worked; the difference is not huge: there, the whole list of held keys was passed along between calls; here, just a context id. That is simpler for us. Live visibility into a context's keys, though, means carrying the list too — not a contradiction, just an extension that saves a few round-trips when a call moves to another worker.

The point is not the number of backends: semantics — context ownership, joins, reentrancy, all-or-nothing, TTL — live above the store, which only provides atomic record operations and notifications. A new backend is work, not a redefinition of the lock.

## Metrics arrived when logs became too expensive

At single-server scale, logging expiries, double releases, and stale releases was enough.

At scale, logs became their own problem for two reasons. First, answering "how many locks are waiting, and where" requires aggregation, and logs do not aggregate: structured logs mean a chain of queries against the log store; unstructured ones mean downloading raw logs and grepping them. Second, generation is not the only cost: ingestion, parsing, and storage are not free either. Cutting log noise saves money, but it also hides the paths closest to failing — exactly the ones you want to see before they fail.

Metrics are a different shape. A thousand log lines collapse into one histogram bucket. That is bounded, aggregatable, and much cheaper than generating and parsing logs — not free, but cheap enough to keep on. Alerts can fire before locks fail outright: a hold time creeping toward the TTL shows up as a rising `durationTTL` p99 (hold time over TTL) long before the first `ABNORMAL: lease expired`.

The `LockManager` takes a duck-typed `reporter` option with three events: `acquired`, `released`, and `acquireFailed`. No metrics dependency. `acquired` carries `waitMs` and `ttlMs`; `released` carries `durationMs` and `ttlMs`; `acquireFailed` carries `reason: 'timeout' | 'error'`. Each event also carries `key`, `contextId`, `workerId`, and a `trace` object: call site and stack by default, plus caller fields (distributed trace ids, attributes) merged via acquire options; release reuses it. `acquired` is emitted when the store creates a record, so a local reentry or cross-process join may have no `acquired` event or wait-time measurement; keep that in mind on a join-heavy dashboard.

Many Node lock libraries — [node-redlock](https://github.com/mike-marcacci/node-redlock), [proper-lockfile](https://www.npmjs.com/package/proper-lockfile) — stop at an error event or a stats object; a first-class reporter and a pluggable logger are rare — in production they are what make metrics usable.

Four metrics matter:

- **Hold duration** — histogram of `released.durationMs`, by call source, backend, and key prefix.
- **`durationTTL`** — `released.durationMs / released.ttlMs` for the same lease, same grouping. Near 1 means the critical section is close to the TTL; above 1 means it overran. It is the best signal of a lock about to fail.
- **Acquire wait** — histogram of `acquired.waitMs`, compared against `acquireTimeoutMs`. Long wait alone means contention; long wait plus a high `durationTTL` suggests a stalled section, a lock-order bug, or a deadlock-prone path.
- **Failures** — `acquireFailed.reason`. Watchdog expiry, stale release, and `notOwner`/`notFound` are WARN/ERROR logs, not reporter events; count them from logs or a thin wrapper.

Use histograms, never averages: an average hides the [tail](https://en.wikipedia.org/wiki/Tail_latency), and the tail is where the lock hurts. When the scale is unknown, logarithmic buckets starting at 10 ms with a 1.5 multiplier ([VictoriaMetrics-style `vmrange`](https://docs.victoriametrics.com/victoriametrics/keyconcepts/#histogram)) show the shape without guessing a linear range. Aggregate over one- or ten-minute windows.

Labels matter as much as values. Aggregate by call source, key prefix or namespace, backend, and operation. Call source can be the top user frame (file:line) or a constant label passed per call site; a label survives refactors, while stack capture is cheap enough unless microseconds and garbage matter. Do not use raw `contextId` as a label: its cardinality is unbounded. `workerId` is a random per-manager UUID, not a label either. Alert on rising `durationTTL` p99, expiry count, and acquire failure rate; treat any `ABNORMAL: lease expired` line as an incident.

The reporter callback:

```ts
const locks = new LockManager(store, {
  reporter: {
    acquired: (e) => wait.observe(e.waitMs, labels(e)),
    released: (e) => {
      hold.observe(e.durationMs, labels(e));
      ratio.observe(e.durationMs / e.ttlMs, labels(e));
    },
    acquireFailed: (e) => failures.inc({ ...labels(e), reason: e.reason }),
  },
});
```

Without a reporter, only logs remain. Logs and metrics report the same events at different precision: lock tracing is pointwise, selectively enabled by log attributes (specific players, usually off) — a performance compromise; metrics scale almost without limit, logs do not. Keep abnormal-expiry logs with exact key, context, and trace.

## What this is not

It is not a SAGA — and [we are not alone](https://www.ufried.com/blog/limits_of_saga_pattern/) in disliking them. For long multi-step flows we froze the resources instead. We ran the checks under the lock, reserved the assets, and moved the value only at the final commit, when everything was reserved and there was little left to fail. If something breaks, the freeze expires on its own; rollback is absent or just "unfreeze" (timed reservation, Part 1). A SAGA buys durable workflow state and compensation, and is the right tool when the workflow itself must survive failures that do not resolve on their own.

It is not a correctness proof. The lock serializes cooperating clients and bounds staleness with a TTL. A lease can expire while its holder is still running; that is deliberate, because an eternal lock is worse. Resource-side checks — a freeze with its own timeout, a version or CAS check, a delta transaction — are the only defense against a stale write.

It is not a [quorum](https://en.wikipedia.org/wiki/Quorum_%28distributed_computing%29) system. Redis is one primary; a failover can lose lock state and briefly allow overlap. A custom `LockStore` can add a quorum, but quorum is not a flag — it needs its own failure and timing model: a project, not a wrapper.

It has no renewal by design, no FIFO fairness (section "Multi-key locks without hold-and-wait"), no ReadWriteLock, semaphore, leader election, condition variables, or revocable locks. They solve different problems; keeping them out keeps this one small. A lock is not authorization, either: it does not decide who may change an account, only which cooperating task changes it next.

## The API in one screen

`runLocked()` acquires, runs, and releases; `acquire()` and `tryAcquire()` return a `Lease` (`tryAcquire()` returns `undefined` when busy), with `await using` or `finally` to release it. `runInContext(id, fn)` joins a context and `runInNewContext(fn)` starts a fire-and-forget task in a fresh one. `waitAllReleased()` and `close()` handle shutdown; `getLockInfo()` is introspection.

```ts
// runLocked: the common path
await locks.runLocked(['player:4172', 'player:9071'], async (expirySignal) => {
  // all keys or none; expires with the lease
});

// manual lease: the low-level path
await locks.runInContext(`job:${job.id}`, async () => {
  const lease = await locks.acquire('report:7', { ttlMs: 30_000 });
  try {
    // ...
  } finally {
    await lease.release(); // ownership-checked
  }
});
```

A two-worker exchange shows the shape. A buyer on worker A and a seller on worker B cannot finish the task on one worker, so A takes both player locks in one context and calls B with the context id. B joins that context, re-enters the seller lock, does its step, and returns. A waits for B, does the remaining step, and releases. The call is request/response for a reason: a fire-and-forget message would create a parallel branch under the same context, and both workers would run instead of taking turns.

Context ids must be unique per task and cheap to mint: a database sequence of worker starts, read once at startup, gives the high part; a local counter gives the low part — roughly `(workerStart << 64) + localCounter` (BigInt in JS). We use that shape for almost every id a worker creates: no [long GUIDs](https://planetscale.com/blog/the-problem-with-using-a-uuid-primary-key-in-mysql), no DB call per insert. It is the [Snowflake](https://github.com/twitter-archive/snowflake) idea — worker, time, sequence — minus the bit packing.

```ts
// Worker A: take both keys, call B with the context, wait, finish
const contextId = `exchange:${exchangeId}`;
await locks.runInContext(contextId, () =>
  locks.runLocked([`player:${buyerId}`, `player:${sellerId}`], async () => {
    await debit(buyerId, coins);
    const item = await serviceBus.request('market:take', { contextId, sellerId, itemId, coins });
    await addItem(buyerId, item);
  }),
);
```

```ts
// Worker B: join the same context; the seller lock is a re-entry
serviceBus.on('market:take', ({ contextId, sellerId, itemId, coins }) =>
  locks.runInContext(contextId, () =>
    locks.runLocked(`player:${sellerId}`, async () => {
      await credit(sellerId, coins);
      await removeItem(sellerId, itemId);
      return itemId;
    }),
  ),
);
```

A queue or [outbox](https://microservices.io/patterns/data/transactional-outbox.html) is about guaranteed delivery of the next step, not mutual exclusion. A worker crash is extremely rare for us; a freeze on resources (coins or items) with its own timeout is usually insurance enough. `runInNewContext()` is the API's acknowledgment that background work must not inherit the caller's locks; waiting for it to finish while holding a lock can deadlock. Use the lock around a bounded step; use a queue when the next step's delivery must survive.

If you take pieces from this repository, these transfer: the `LockStore` contract with per-key atomic records and ordered batch results; the task/context domain (the owner is the execution, not the worker); local refcounted reentry that costs one round-trip per task; all-or-nothing multi-key acquisition; the watchdog overrun report and cooperative expiry signal; and the reporter plus trace. The code is a reference implementation, not a drop-in library; reimplementing for your own store and failure model is normal. Decisions are the durable part.

## Conclusion: put the lock where the logic lives

Maybe this is not a grand design, and that is fine. Grand designs are often rigid: they assume the requirements that produced them and become hard to adapt when load or requirements change. This lock was accumulated under production pressure, and its two pivots changed semantics, not just features. Being able to put a lock at the edge or deep inside business logic, whichever the code needs, mattered more than looking principled.

What it gives: one round-trip per task for local reentry, an ownership model that survives a sequential worker handoff, multi-key serialization without a hold-and-wait cycle, bounded failure through a fixed TTL and a loud watchdog, and metrics that highlight degradation before the real problem. The resource keeps its own checks.

The code in this repository is new and has not run in production. It recreates a combination of ideas I use for locking in production systems; the production code cannot be shared. Most of the ideas are not new: leases go back to [Gray and Cheriton](https://doi.org/10.1145/74850.74870), the Redlock argument and fencing to [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) and [Sanfilippo](https://antirez.com/news/101), async context ownership to [`AsyncLocalStorage`](https://nodejs.org/api/async_context.html), and the shape of reentrant and queued locks to [`java.util.concurrent`](https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/util/concurrent/package-summary.html) and [Chubby](https://research.google/pubs/pub27897/). The combination — a shareable context id as the lock domain, a replaceable store behind one contract, and a fixed-TTL watchdog — is what I had not seen in one place on Node.

Part 1 already named where this fits and the closest prior art on Node: monoliths still want cheap local reentry, cross-worker reentrancy shines when one task spans services, and the Node field is thin. That is the gap this was built to fill.

## See also

- C. Gray and D. Cheriton, *Leases: An Efficient Fault-Tolerant Mechanism for Distributed File Cache Consistency* (1989). <https://doi.org/10.1145/74850.74870>
- Google, *The Chubby lock service for loosely-coupled distributed systems*. <https://research.google/pubs/pub27897/>
- etcd, *Lease API*. <https://etcd.io/docs/v3.5/learning/api/#lease-api>
- Redis, *Lua scripting*. <https://redis.io/docs/latest/develop/interact/programmability/eval-intro/>
- Redis, *Pub/Sub*. <https://redis.io/docs/latest/develop/interact/pubsub/>
- PostgreSQL, *Explicit Locking*. <https://www.postgresql.org/docs/current/explicit-locking.html>
- PostgreSQL, *NOTIFY*. <https://www.postgresql.org/docs/current/sql-notify.html>
- PostgreSQL, *Transaction Isolation*. <https://www.postgresql.org/docs/current/transaction-iso.html>
- Redis, *Distributed Locks with Redis* — the Redlock algorithm. <https://redis.io/docs/latest/develop/use/patterns/distributed-locks/>
- Martin Kleppmann, *How to do distributed locking*. <https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html>
- VictoriaMetrics, *Key concepts: histograms*. <https://docs.victoriametrics.com/victoriametrics/keyconcepts/#histogram>
- Node.js, `fs.watch`. <https://nodejs.org/api/fs.html#fswatchfilename-options-listener>
- `proper-lockfile` — file locks in Node. <https://www.npmjs.com/package/proper-lockfile>
- `node-redlock` — Redlock for Node; error events and per-attempt stats. <https://github.com/mike-marcacci/node-redlock>
- D. Zhang, B. Lynch, D. Dechev, *Fast and Scalable Queue-Based Resource Allocation Lock on Shared-Memory Multiprocessors* (MRLock). <https://doi.org/10.1007/978-3-319-03850-6_19>
- Michael Naeem, *Coordinating Work with Advisory Locks* — PostgreSQL advisory-lock patterns. <https://blog.michaelsam94.com/postgres-advisory-locks-patterns/>
- Apache Airflow, *Core Concepts*. <https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/index.html>
- Object Management Group, *Business Process Model and Notation (BPMN)*. <https://www.bpmn.org/>
- Twitter, *Snowflake* (archived) — worker id, timestamp, and sequence IDs without a central counter. <https://github.com/twitter-archive/snowflake>
- PlanetScale, *The Problem with Using a UUID Primary Key in MySQL* — width, randomness, and alternatives. <https://planetscale.com/blog/the-problem-with-using-a-uuid-primary-key-in-mysql>
- Brandur Leach, *Identity Crisis: Sequence v. UUID as Primary Key* — 64 bits is plenty; index locality. <https://www.brandur.org/nanoglyphs/026-ids>
- Uwe Friedrichsen, *The limits of the Saga pattern*. <https://www.ufried.com/blog/limits_of_saga_pattern/>
- Sergiy Yevtushenko, *The Saga Is Antipattern*. <https://dzone.com/articles/the-saga-is-antipattern>
- Oracle, *Sagas Are Great. What's the Problem?*. <https://blogs.oracle.com/database/sagas-are-great-whats-the-problem>
- Chris Richardson, *Pattern: Saga* — drawbacks and countermeasures. <https://microservices.io/patterns/data/saga>
- Hacker News, *Saga Pattern Made Easy* — discussion of compensation failure modes. <https://news.ycombinator.com/item?id=36128811>
- Hacker News, *What scares me about microservices* — reservations instead of distributed transactions. <https://news.ycombinator.com/item?id=9860594>
- Reddit, *SAGA Pattern is just a fancy name for Manual Transaction Management*. <https://www.reddit.com/r/programming/comments/1qch2h6/unpopular_opinion_saga_pattern_is_just_a_fancy/>
