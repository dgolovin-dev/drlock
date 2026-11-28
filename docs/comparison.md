# Comparison

Feature comparison against libraries that solve adjacent Node.js/JVM locking
problems. It is a point-in-time snapshot based on public docs/source where
available; `?` means not verified from source. See
[Architecture](architecture.md) for the model and deliberate boundaries.

Legend: ✓ supported · ✗ not supported · ~ partial / different mechanism · n/a not applicable · ? not verified from source

Compared: [async-lock](https://www.npmjs.com/package/async-lock),
[async-mutex](https://www.npmjs.com/package/async-mutex),
[proper-lockfile](https://www.npmjs.com/package/proper-lockfile),
[redlock](https://www.npmjs.com/package/redlock),
[node-redisson](https://www.npmjs.com/package/node-redisson),
[etcd3](https://www.npmjs.com/package/etcd3),
[Redisson](https://redisson.pro/), [Apache Curator](https://curator.apache.org/),
[ShedLock](https://github.com/lukas-krecan/ShedLock), and
[DynamoDB Lock Client](https://github.com/awslabs/amazon-dynamodb-lock-client).
ShedLock is scheduled-task-specific; the rest are general-purpose lock APIs.

## Distinctive features

Some of these exist individually elsewhere; the combination is the point.

- **Per-context reentrancy across processes** (shareable logical context id): joins share the context's locks and deadline, and never extend it — not present in the compared projects.
- **One `LockStore` interface** across memory, file, Redis, and PostgreSQL for general-purpose locks.
- **Hold watchdog that reports and best-effort releases** overrun locks (others auto-renew, surface a compromised callback, or do nothing).
- **Ownership-checked release without a separate lock token** (proper-lockfile's `onCompromised` is the closest analogue).
- **Call-site capture** for tracing/metrics.
- **Companion ESLint plugin** for `acquire()` release.

## What others have that drlock deliberately does not

- **Lease renewal / extension in any form** (Redisson watchdog, node-redisson, redlock `using`/`extend`, etcd3 keepalive, DynamoDB heartbeat, ShedLock keep-alive) — drlock has no renewal API and rejects it as an antipattern (perpetual locks).
- **Non-blocking scheduled-task skip** (ShedLock) — drlock callers use `tryAcquire()` or their own scheduler.
- **Fairness by default** (async-lock, async-mutex, etcd3, Curator) — drlock waiters compete on wakeup.
- **ReadWriteLock / Semaphore / barriers** (Redisson, Curator, async-mutex) — out of scope.
- **Multi-instance Redlock quorum** (redlock npm, Redisson `RedLock`) — not a requirement here; the store interface and cross-worker suite are open for a custom quorum store.
- **Leader election** (Curator, etcd3) — a different primitive, out of scope.
- **Revocable locks** (Curator) — another party can revoke; out of scope.
- **Condition variables** (Redisson `RLock.newCondition()`) — out of scope.
- **Lock events / listeners** (Redisson `RLock.addListener`) — we have metrics, not a full event API.
- **Async/reactive (Rx) API** (Redisson) — we expose plain Promises by design.
- **Immediate auto-unlock via ephemeral nodes** (Curator) — we rely on TTL expiry instead.

Rows are ordered roughly by how often the feature drives a library choice.

| Feature | [drlock](../README.md) | [async-lock](https://www.npmjs.com/package/async-lock) | [async-mutex](https://www.npmjs.com/package/async-mutex) | [proper-lockfile](https://www.npmjs.com/package/proper-lockfile) | [redlock](https://www.npmjs.com/package/redlock) | [node-redisson](https://www.npmjs.com/package/node-redisson) | [etcd3](https://www.npmjs.com/package/etcd3) | [Redisson](https://redisson.pro/) | [Curator](https://curator.apache.org/) | [ShedLock](https://github.com/lukas-krecan/ShedLock) | [DynamoDB Lock Client](https://github.com/awslabs/amazon-dynamodb-lock-client) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Distributed (multi-machine) | ✓ | ✗ | ✗ | ~ (network FS) | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Reentrant (in-process) | ✓ | ~ (domain, opt-in) | ✗ ¹ | ✗ | ✗ | ? | ✗ | ✓ | ✓ | ✗ | ✗ |
| Reentrant across processes | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| Context identity | logical id (task) | domain (opt-in) | — | — | token | ? ² | lease ID | clientId:threadId | Thread | task name | ownerName:RVN |
| TTL / lease | ✓ | ✗ | ✗ | ~ (stale) | ✓ | ✓ | ✓ (lease) | ✓ | ~ (ephemeral) | ✓ (lockAtMostFor) | ✓ |
| tryAcquire (non-blocking) | ✓ | ~ | ✓ | ~ | ~ (retryCount=0) | ? | ✓ | ✓ | ✓ | ✓ (skip if held) | ✓ (tryAcquireLock) |
| Acquire timeout | ✓ | ✓ | ✓ | ✓ (retries) | ~ (retry budget) | ? | ~ (gRPC) | ✓ | ✓ | n/a (skip) | ✓ |
| Cancellation / abort | ✓ | ✗ | ~ (cancel pending) | ✗ | ✓ (using signal) | ? | ✓ | ~ (interrupt) | ~ (interrupt) | ✗ | ✗ |
| Multilock all-or-nothing | ✓ | ✗ ³ | ✗ | ✗ | ✓ | ? | ✗ | ✓ | ✓ | ✗ | ✗ |
| FIFO / fairness | ✗ | ✓ | ✓ | ✗ | ✗ | ? | ✓ | ✓ (FairLock) | ✓ | ✗ | ✗ |
| Lease renewal / extension | ✗ (none) | n/a | n/a | ~ (mtime refresh) | ✓ (using/extend) | ✓ | ✓ (lease keepalive) | ✓ | n/a | ~ (KeepAlive optional) | ~ (background heartbeat) |
| Auto-unlock on disconnect | ~ (TTL) | n/a | n/a | ~ (graceful exit; stale on crash) | ~ (TTL) | ~ (TTL) | ✓ (lease expiry) | ~ (TTL after watchdog stops) | ✓ (ephemeral) | ✓ (TTL) | ✓ (TTL/heartbeat) |
| Ownership-checked release | ✓ | ✗ | ✗ | ~ (onCompromised) | ~ (token) | ? | ~ (lease revoke) | ~ (thread-bound) | ~ (thread-bound) | ~ (provider) | ✓ (owner/RVN) |
| Hold watchdog (best-effort release + report) | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |
| Reactive wakeup (pub/sub + poll) | ✓ | n/a | n/a | ✗ (poll) | ✗ (retry) | ✓ | ~ (watch) | ✓ (pubsub) | ✓ (watcher) | n/a | ✗ (poll) |
| Introspection (info) | ✓ | ~ (isBusy) | ~ (isLocked) | ~ (check) | ~ (retryCount=0) | ? | ✓ (leaseId) | ~ | ~ | ? | ✓ (getLock) |
| Lock events / listeners | ~ (metrics) | ✗ | ✗ | ✗ | ✗ | ? | ~ (lease events) | ✓ | ✗ | ✗ | ✗ |
| Metrics reporter | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ~ | ✗ | ? | ✗ |
| Structured logger | ✓ | ✗ | ✗ | ✗ | ✗ | ? | ✗ | ✓ | ✓ | ✓ | ? |
| Language | Node/TS | Node | Node | Node | Node | Node | Node/TS | JVM | JVM | JVM | JVM |
| Backends | mem, file, redis, pg | memory | memory | file | redis | redis | etcd | redis/valkey | zookeeper | jdbc, mongo, redis, ... | dynamodb |
| Swappable store (one API) | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✓ (LockProvider) | ✗ |
| AsyncLocalStorage-based | ✓ | ✗ (domains) | ✗ | ✗ | ✗ | ✗ | ✗ | n/a | n/a | n/a | n/a |
| ReadWriteLock | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ |
| Semaphore | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ |
| Multi-instance Redlock (quorum) | ✗ | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ |
| Leader election | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✓ | ✗ | ✓ | ✗ | ~ (use case) |
| Revocable lock | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ |
| Condition variables | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ |
| Async / reactive API (Rx) | ~ (promises) | ~ | ~ | ✗ | ✗ | ? | ~ (promises) | ✓ | ✗ | ✗ | ✗ |
| Linter rule | ✓ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ | ✗ |

¹ `async-mutex` has no owner identity; a nested acquire would wait, and only the `tryAcquire` decorator rejects with `E_ALREADY_LOCKED`.
² `node-redisson` is a Redisson-compatible port; its internal identity is not a portable context id. Not verified against source.
³ `async-lock` accepts multiple keys, but acquires them as nested locks and can hold earlier keys while waiting; it is not all-or-nothing.

## Backend-level options

Consul sessions, PostgreSQL advisory locks, and raw Redis `SET NX` are
primitives rather than lock libraries, so they are not columns. They are still
valid backends for a custom `LockStore` or for systems outside `drlock`.
