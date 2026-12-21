# Architecture

`drlock` separates the **logical holder** of a lock from the **physical process**
that currently holds it. This is what makes reentrancy work across processes.
Prior art established the same separation: Google's
[Percolator](https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf)
and
[Spanner](https://storage.googleapis.com/gweb-research2023-media/pubtools/1974.pdf)
use per-transaction locks, Microsoft's
[Orleans](https://dotnet.github.io/orleans/docs/benefits/) uses stable logical
actor identities, and Uber's
[Cadence](https://cadenceworkflow.io/docs/concepts/workflows/) and the
[Temporal](https://docs.temporal.io/guides/lock-shared-resources) project use
workflow identities. None of these exposes a general-purpose cross-process
reentrant lock; `drlock` adapts that idea into one, with a context id that can
travel between workers.

## Positioning and tradeoffs

`drlock` targets game backends and similar latency- and cost-sensitive systems:
stalls and coordination latency hurt more than rare stale locks (bounded by TTL)
or brief inconsistency the application can tolerate. A small, focused API and
the fact that even strong test coverage cannot exhaust distributed failure modes
make **graceful degradation** the default: a local failure should degrade its
path through TTL, retry, or reacquisition, not cascade into a cluster-wide
outage. The locking primitives do not make failure impossible: they keep a fault
local, make degraded behavior predictable, and eliminate whole classes of
concurrency errors by construction. Failures must still stay bounded and
observable.

This is not banking/ledger-grade. Strict safety needs linearizable ownership,
strict serializability where transactions require it, durable auditable atomic
operations, and fencing/quorum. See [Comparison](comparison.md) for the feature
matrix against adjacent libraries.

## Terms

- **Resource** — a logical thing whose concurrent use must be serialized.
- **Key** — identifier of the resource being locked, e.g. `invoice:42`.
- **Context** — a bounded execution context: a user request, RPC call, timer
  call, or an event from another system. It lives for a limited time, touches a
  set of resources, and can execute on several workers over its lifetime. The
  code tracks it as `contextId`. Workflow/BPM systems also call it an execution,
  run, or process instance; a `task` is usually a step inside it.
- **Context id** — identifies the context/logical task. It is stored in
  [`AsyncLocalStorage`](https://nodejs.org/api/async_context.html) and can be
  passed to another process. It is generated once per context (UUID by default);
  a custom generator must keep ids globally unique and stable for that context.
  Treat it as a globally unique key: reusing an id joins the executions to the
  same context, so they share its locks and reentrant state instead of becoming
  separate holders.
- **Worker id** — identifies one `LockManager` instance/process. It is generated
  once per manager and is never shared.
- **Lease** — a handle for releasing the resources acquired by `acquire()` in
  this context, with an `expirySignal` (see
  [leases](https://doi.org/10.1145/74850.74870)).
- **Store** — the backend where lock records live: Redis, PostgreSQL, files, or
  process memory.

## Process model

Mutual exclusion is keyed by **context**, not by process:

- Two different contexts in one process still contend for the same key.
- One context can span several processes; each worker with that context id joins
  the same lock instead of blocking.

One process runs one `LockManager`. Its `workerId` is generated once and is not
shared or configurable; sharing a manager/id breaks holder accounting.

## Store record and local state

The store is the source of truth. Conceptually it holds, per key, the owning
context, the set of workers in that context, and one deadline. When the last
worker releases, the key is free (no record).

The record is explicit and inspectable, not an advisory session lock: it carries
the holder set and deadline, so a join can add a worker without pinning a
connection. This is why the contract is record-based rather than built on
`pg_advisory_lock` or `flock`.

Each manager also keeps local entries for what it acquired: context, reentry
count, deadline, and watchdog. Local state provides fast reentry, stale-lease
protection, and the hold watchdog. It never substitutes for the store's mutual
exclusion.

## Reentrancy

### Local reentry

A nested `acquire()` for the same context and key increments a local refcount.
The store is touched only at the `0 ↔ 1` boundaries; only the final release
reaches it.

That makes local reentry nearly free: no store round-trip, no new store lease, no
extra watchdog, just an in-memory counter. This is a deliberate ergonomics win.
You can put a lock exactly where ownership is needed, including in business-logic
calls that may already be running under a locked path. There is no lock context
to thread through business code, and no reason to skip locks to avoid latency.
Fine-grained locking becomes affordable. Self-deadlocks from nested same-key
acquires disappear. The saving is local: a cross-process join still talks to the
store.

For a worker holding context `ctx` on key `k`:

1. first acquire: the store records `ctx` + worker + deadline; local count is 1;
2. nested acquire: local count is 2, the store is untouched;
3. inner release: local count is 1, the store is untouched;
4. outer release: the store drops the worker; the key is free.

A nested acquire may request a longer TTL, but it never extends the existing
lease: the context's maximum duration is fixed at acquisition. The manager warns
because the inner code may assume the longer TTL and overrun the shared deadline.

### Cross-process join

Worker B enters the same context id and acquires the same key. The store sees a
matching context and adds B to the holder set; B re-enters instead of blocking.

1. `wA` holds the key.
2. `wB` joins the same context: the store adds `wB` and keeps the same deadline;
   each worker has its own local count of 1.
3. `wB` releases: `wB` is removed; `wA` still holds.
4. `wA` releases: the key is free.

A join **does not extend** the deadline, for the same reason: the logical task
has one deadline fixed at the first acquisition. If a join could refresh it, a
task could hop between workers and extend itself indefinitely; if more time is
needed, choose a larger TTL before acquiring. Giving each join its own fresh
deadline is rejected for the same reason: it turns worker handoff into renewal.

### Different context, same process

A second task with context `ctx2` in worker `wA` does not reuse `wA`'s local
`ctx1` entry. It goes to the store, sees `ctx1` as the owner, and waits. Local
reentry is keyed by context, not by worker or process.

## Acquire path

1. Normalize and deduplicate keys; resolve context, TTL, and deadline.
2. Reuse unexpired local entries for the current context.
3. Send the remaining keys to the store in one batch; it records the holder and
   deadline.
4. If any key is busy, release the partial set and wait for a wakeup or poll.
5. On success, record local refs and watchdogs; return a per-attempt lease.

The lease releases only the keys acquired by that attempt, in the store and in
local counts.

`tryAcquire()` uses the same path with waiting disabled: it returns `undefined`
when any key is busy. Store errors and acquire timeouts can still throw.

## Multi-key acquisition

Prefer deciding the complete key set before entering the critical section and
acquiring it in one `runLocked(keys)` / `acquire(keys)` call. Sequential
acquisitions are hold-and-wait: another task can take a later key while holding
an earlier one, which is the most common cross-key deadlock pattern.

The manager does not sort keys. It never waits while holding a partial set:
partial results are released and the whole set is retried. This makes cross-key
deadlocks impossible by construction. There is deliberately no partial-hold
waiting mode; keeping it simple was worth more than preserving a few acquired
keys.

For `acquire([k1, k2])` with `k2` busy:

1. `k1` is acquired, `k2` is busy;
2. the manager immediately releases `k1` from local state and the store;
3. it waits for `k2`, then retries the whole batch. If another task took `k1` in
   the meantime, the cycle repeats.

The partial acquisition is briefly visible to other workers, but the manager does
not wait while holding it. `tryAcquire()` releases the same partial set and
reports busy. This avoids cross-key deadlock but gives no fairness: under contention a
multi-key batch can retry repeatedly while single-key tasks pass.

A backend may add its own deadlock avoidance — PostgreSQL, for example, orders
row locks. That is an implementation choice, not part of the lock model; how a
store gets per-key atomicity is documented with that store.

## Lease lifetime

A lease is a fixed TTL, not a renewable lock. Prolongation is not a missing
feature: it would let a context outlive its intended maximum duration.

- TTL is chosen at acquisition and never extended.
- A join inherits the existing deadline.
- A watchdog runs for every locally held lock. If the deadline passes before
  release, it aborts `lease.expirySignal`, logs an abnormal warning, best-effort
  releases the store record, and drops the local entry.
- A multi-key lease expires at the earliest key deadline and aborts when any of
  its keys expires.
- A lease releases only the entries it actually acquired. If they expired or
  were replaced, the release is stale: it never removes another holder's state.
  Stale releases warn by default; strict mode can throw.
- `expirySignal` is cooperative cancellation: it only affects code that observes
  it at await/checkpoints. It cannot preempt synchronous work. Resource-side
  [conflict detection](https://en.wikipedia.org/wiki/Optimistic_concurrency_control)
  (fencing/version checks or compare-and-swap) is still required for strict
  stale-writer protection. See [fencing tokens](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html).

Expiry sequence for `wA` holding `ctxA`:

1. the lease ends at `t=10`, but `wA` keeps running;
2. after `t=10`, B acquires: the store replaces the expired record with
   `ctxB`/`wB` (or the Redis key has already expired);
3. when `wA`'s watchdog runs, it aborts `expirySignal`, attempts to release
   `wA`, is rejected as stale, and drops local state. If the watchdog ran before
   B, the key became free instead;
4. A's code may still run after the signal aborts. Only resource-side
   version/CAS/fencing prevents its stale writes.

Release removes only the caller's worker; a missing key or wrong owner is
rejected. Deleting on the last release keeps the free state simple and
inspectable.

## Wakeups and polling

A store subscription is only a **wakeup**, not an event log. Registering it
confirms that the registration is active; release, reconnect, or abort can wake
it. After every wakeup the manager re-checks state and re-attempts acquisition —
a signal never grants the lock by itself.

Signals may be missed, so polling remains the correctness net; without a wakeup
backend it is the only path. A reconnect wakes active waiters, and the next wait
re-registers lazily.

Waiter sequence: registration becomes active; A releases and the key frees; B is
woken and rechecks; if still free, B acquires, otherwise it waits again. A missed
signal is caught by the poll.

## Contexts and background work

- `runLocked()` acquires, runs in the lock context, and releases in `finally`;
  the callback receives the lease's `expirySignal`.
- `runInContext(id, fn)` joins the logical context `id`.
- `runInContext(fn)` uses the current context, or creates a fresh one when no
  context is active. It is for manual `acquire()`/`await using`; `runLocked()`
  establishes a lock context itself. Wrap `runLocked()` in `runInContext(id, ...)`
  only when you need to join a specific shared context id.
- `runInNewContext(fn)` starts a fire-and-forget task in a fresh context. It
  deliberately does not inherit the caller's locks and returns `void`.

Awaiting fresh-context work while holding a lock can deadlock: the child contends
for a lock the parent still holds. Do not await it directly or through an external
promise. Use a queue/outbox for work that must be acknowledged outside the lock.

Manual `acquire()`/`tryAcquire()` must run inside a context. Outside one, each
call gets a fresh context id, contends instead of reentering, and logs a warning.
Nested `runInContext(fn)` also warns when the outer context may hold locks,
because the inner context can deadlock.

## Store contract

Each key mutation is atomic, and batch results match input order. A batch may
return partial results; the manager releases them (no partial-hold waiting).
Redis/Postgres retry transient driver errors at-least-once. Acquire is idempotent
per `(contextId, workerId)`; a release retry may see its already-applied mutation
as missing or not owned. Failed or ambiguous attempts can still leave traces in
logs even when the final state is correct. Connections are injected and owned by
the caller; `LockManager.close()` closes the store but does not close shared
clients.

| Backend | Atomicity | Wakeup | Deployment |
|---|---|---|---|
| `MemoryStore` | In-process map | In-process listeners | One process; tests/dev. |
| `FileStore` | Lockfiles + sidecar mutex | `fs.watch` + polling | Tested for processes on one host with a local filesystem. NFS/object-store mounts are untested and not guaranteed. |
| `RedisStore` | [Lua scripts](https://redis.io/docs/latest/develop/interact/programmability/eval-intro/) | [Pub/Sub](https://redis.io/docs/latest/develop/interact/pubsub/) | Multiple machines; one dedicated Redis primary. Redis Cluster is not a target. |
| `PostgresStore` | [Row locks](https://www.postgresql.org/docs/current/explicit-locking.html) in one multi-statement transaction | [`LISTEN/NOTIFY`](https://www.postgresql.org/docs/current/sql-notify.html) | Multiple machines; PostgreSQL is the clock and lock authority. |

More details:

- [Core](../packages/core/README.md)
- [Redis](../packages/redis/README.md)
- [PostgreSQL](../packages/postgres/README.md)

## Cancellation and deadlines

Acquisition timeouts and aborts are client-side. Drivers do not support cancelling
an in-flight store call, so a late acquire can still complete after the deadline
or abort; the manager releases it best-effort. Configure driver timeouts as the
primary bound. If an abort lands after a successful acquisition, the manager
releases what it took before throwing.

## Observability

Metrics are one of the most undervalued parts of a lock system. They are usually
bolted on late and integrated badly. Here the reporter is a first-class,
duck-typed option: acquire and release events carry key, context, worker, timing,
and trace; failure events carry the reason and trace, without adding a metrics
dependency.

Instrument acquire wait time, hold duration, `durationTTL` (`released.durationMs`
divided by `released.ttlMs`), and `acquireFailed`. They must be **histograms**,
not averages: averages hide the tail. Expiry and stale-release
signals are WARN/ERROR logs; aggregate them separately unless you extend the
reporter. If the scale is unknown, use logarithmic buckets starting at 10 ms with
a 1.5 multiplier for bucket boundaries
([VictoriaMetrics-style `vmrange`](https://docs.victoriametrics.com/victoriametrics/keyconcepts/#histogram)).

Aggregated by call source and key prefix, these catch a large share of
stuck-lock, contention, and lock-order problems. This is a controlled replacement
for parsing megabytes of logs: the volume is bounded and tail latency stays
visible. Do not treat metrics as optional.

Tracing captures the call site at acquisition and reuses it on release.

## Shutdown

Safe shutdown is: stop accepting work, `waitAllReleased()`, then `close()`.
`waitAllReleased()` waits for local critical sections to finish naturally.
`close()` marks the manager closed (in-flight/after acquires reject), force-releases
anything left best-effort, stops watchdogs, clears local state, and closes the
store. Failed releases are left to TTL; a release rejected as `notOwner` leaves
the current holder's record alone. Both calls accept bounded timeouts.
`expirySignal` aborts only on lease expiry, not on normal release or close.

`close()` cannot stop running callbacks. Closing while critical sections are
still active lets another worker acquire while the old code may still write, so
wait first unless the process is being terminated anyway.

## Design boundaries

- **TTL-first**: without expiry, a crashed holder can block the resource forever.
  [Leases](https://en.wikipedia.org/wiki/Lease_(computer_science)) trade that for
  bounded failure/recovery.
- **No lease renewal (design decision, not a universal rule)**: no `setTtl`,
  auto-extend, or join-refresh. Lease renewal is common and valid in
  [Chubby](https://research.google/pubs/pub27897/) and
  [etcd](https://etcd.io/docs/v3.5/learning/api/#lease-api); this library instead
  requires a fixed task duration. Blind auto-renewal (for example
  [Redisson's watchdog](https://redisson.pro/docs/data-and-services/locks-and-synchronizers/))
  can fail operationally: if the code path that should release the lease breaks
  or stalls while the keeper keeps extending it, the lock effectively never
  frees. Renewal also does not prevent stale writes — choose a sufficient `ttlMs`
  up front.
- **No shutdown cancellation signal**: `expirySignal` is for lease expiry, not
  shutdown; `close()` does not abort running callbacks. TTL bounds holdings, and
  the safe path is `waitAllReleased()` then `close()`. A separate shutdown signal
  would add cooperative early exit, but not lock safety, and cannot replace
  fencing or TTL.
- **No extra coordination primitives**:
  ReadWriteLock, Semaphore, condition variables, and leader election are valid
  tools. They solve different problems — resource version/CAS often replaces an
  RW lock, and a token/leaky-bucket rate limiter often replaces a semaphore. They
  stay out to keep this API focused on cross-process mutual exclusion; use a
  dedicated primitive when you need one.
- **No event-stream/Rx API**: metrics and structured logging cover operational
  visibility; turning the API into a stateful event stream adds complexity without
  changing lock semantics.
- **No lock-issued fencing tokens**: the lock record is shorter-lived than the
  resource and can be recreated or lost on failover, so it is not a durable
  monotonic authority. The resource should mint/increment its own version (or use
  CAS/ETag) and reject stale writes. Without that, a stale holder can still write
  after its lease expires; see
  [Kleppmann](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html).
- **No Redlock/quorum**: a Redis outage or failover can lose locks and briefly
  break mutual exclusion; see the
  [Redis distributed-lock docs](https://redis.io/docs/latest/develop/use/patterns/distributed-locks/)
  and [Kleppmann's critique](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html).
  A correct quorum store is not a trivial wrapper: it needs its own failure/timing
  model and adversarial tests (partitions, delayed/duplicate replies, lease
  edges), which are hard to reproduce. A custom quorum store owns that burden.
- **No FIFO fairness**: this is a conscious fast-and-easy choice — all-or-nothing
  acquisition with minimal deadlock risk matters more here than arrival order.
  Fair all-or-nothing queues exist (the shared-memory
  [MRLock](https://doi.org/10.1007/978-3-319-03850-6_19), for example, uses a
  global queue of resource-request bitsets), but they add a central conflict
  scheduler, extra waiting, and complexity. Mainstream distributed locks split
  the features:
  [Redisson](https://redisson.pro/docs/data-and-services/locks-and-synchronizers/)
  has a FIFO FairLock (single key) and a MultiLock (not fair). Use a
  queue/scheduler when strict ordering is part of the contract.
- **FileStore is not a distributed filesystem claim**: local filesystem only.
  NFS/object-store semantics for atomic rename, exclusive create, mtime, and
  [`fs.watch`](https://nodejs.org/api/fs.html#fswatchfilename-options-listener)
  vary, so correctness on those mounts is not assumed; the operator owns
  validation.
- **FileStore's sidecar mutex is best-effort, not an OS lock**: a heartbeat,
  `dev/ino` ownership checks, and quarantine-based stale cleanup reduce races,
  but stale age (`mutexStaleMs`, default 10s) is independent of lease TTL. A
  process paused inside a short mutation window can be overtaken by stale-mutex
  cleanup and later rename/unlink over a newer lockfile. Strict file
  coordination needs a custom `LockStore` using OS file locks, or
  Redis/PostgreSQL plus resource-side fencing.

## References

- C. Gray, D. Cheriton, *Leases: An Efficient Fault-Tolerant Mechanism for
  Distributed File Cache Consistency* (1989) —
  https://doi.org/10.1145/74850.74870
- M. Kleppmann, *How to do distributed locking* (fencing tokens and the Redlock
  critique) — https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html
- S. Sanfilippo, *Is Redlock safe?* —
  https://antirez.com/news/101
- Redis, *Distributed Locks with Redis* —
  https://redis.io/docs/latest/develop/use/patterns/distributed-locks/
- Redis, *Lua scripting* —
  https://redis.io/docs/latest/develop/interact/programmability/eval-intro/
- Redis, *Pub/Sub* — https://redis.io/docs/latest/develop/interact/pubsub/
- PostgreSQL, *Explicit Locking* —
  https://www.postgresql.org/docs/current/explicit-locking.html
- PostgreSQL, *NOTIFY* — https://www.postgresql.org/docs/current/sql-notify.html
- Node.js, *Async context tracking* —
  https://nodejs.org/api/async_context.html
- Redisson, *Locks and synchronizers* (FairLock, MultiLock, watchdog) —
  https://redisson.pro/docs/data-and-services/locks-and-synchronizers/
- Google, *The Chubby lock service for loosely-coupled distributed systems* —
  https://research.google/pubs/pub27897/
- etcd, *Lease API* — https://etcd.io/docs/v3.5/learning/api/#lease-api
- D. Zhang, B. Lynch, D. Dechev, *Fast and Scalable Queue-Based Resource
  Allocation Lock on Shared-Memory Multiprocessors* (MRLock) —
  https://doi.org/10.1007/978-3-319-03850-6_19
- Wikipedia, *Optimistic concurrency control* —
  https://en.wikipedia.org/wiki/Optimistic_concurrency_control
- Wikipedia, *Compare-and-swap* —
  https://en.wikipedia.org/wiki/Compare-and-swap
- D. Peng, F. Dabek, *Percolator: A Distributed Transaction System for Incremental
  Processing* (OSDI 2010) —
  https://www.usenix.org/legacy/events/osdi10/tech/full_papers/Peng.pdf
- J. Corbett et al., *Spanner: Google's Globally-Distributed Database* (OSDI
  2012) — https://research.google/pubs/spanner-googles-globally-distributed-database-2/
- S. Bykov et al., *Orleans: Distributed Virtual Actors for Programmability and
  Scalability* —
  https://www.microsoft.com/en-us/research/publication/orleans-distributed-virtual-actors-for-programmability-and-scalability/
- Temporal, *Build a distributed lock and semaphore with Workflow IDs* —
  https://docs.temporal.io/guides/lock-shared-resources
