# drlock

[![CI](https://github.com/dgolovin-dev/drlock/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/dgolovin-dev/drlock/actions/workflows/ci.yml)
[![CodeQL](https://github.com/dgolovin-dev/drlock/actions/workflows/codeql.yml/badge.svg?branch=main)](https://github.com/dgolovin-dev/drlock/actions/workflows/codeql.yml)
[![AI security scan](https://github.com/dgolovin-dev/drlock/actions/workflows/dynamic/github-code-scanning/ai-scan/badge.svg?branch=main)](https://github.com/dgolovin-dev/drlock/actions/workflows/dynamic/github-code-scanning/ai-scan)
[![npm version](https://img.shields.io/npm/v/@drlock/core.svg)](https://www.npmjs.com/package/@drlock/core)
[![types](https://img.shields.io/npm/types/@drlock/core.svg)](https://www.npmjs.com/package/@drlock/core)
[![license](https://img.shields.io/npm/l/@drlock/core.svg)](https://github.com/dgolovin-dev/drlock/blob/main/LICENSE)
[![node](https://img.shields.io/node/v/@drlock/core.svg)](https://www.npmjs.com/package/@drlock/core)
[![PRs welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/dgolovin-dev/drlock/blob/main/CONTRIBUTING.md)

Distributed reentrant locks for Node.js. Reentrancy follows a logical **context
id** across processes, not just the current call stack.

> Status: 1.0.1. The API follows semantic versioning: compatible additions arrive
> in minor releases, breaking changes require a major release.
>
> This is my own view of distributed locking, shaped by production experience.

## Why

Most JavaScript locks are process-local. Distributed locks usually identify the
holder by thread, connection, or a random token, so a task cannot re-enter its
own lock from another worker.

`drlock` separates two things:

- a **context id** identifies the logical task and can be passed to another
  process;
- a **worker id** identifies the manager instance (normally one per process)
  holding the lock.

Worker B can join worker A's logical context and re-enter the same lock instead
of blocking on it. The store keeps `{ contextId, workers, expiresAt }`, so lock
state stays inspectable.

Use a lock when mutual exclusion around the critical step is enough. If the
business operation needs atomicity/compensation across several steps, use a
SAGA or workflow engine; that solves a different, more expensive problem.

## Features

- Cross-process reentrancy via a shareable context id.
- Cheap local reentry: nested same-context acquires hit an in-memory counter, not
  the store, so locks can live where the business logic needs them.
- All-or-nothing multi-key acquisition: partial results are released, not held
  while waiting, so reverse-order deadlocks are avoided.
- TTL leases with ownership-checked release, a hold watchdog, and a cooperative
  `expirySignal`.
- Memory, filesystem, Redis, and PostgreSQL backends behind one `LockStore`
  interface.
- Reactive wakeups (Pub/Sub, LISTEN/NOTIFY, file watchers) with polling as the
  correctness net.
- Optional metrics reporter, structured logger, call-site tracing, and graceful
  shutdown.
- Companion ESLint rule for manual `acquire()` usage.

See [Examples](#examples) for cross-process reentrancy, manual leases,
non-blocking acquire, and shutdown.

## Quick start

Requires Node 20.11+ and a reachable Redis instance.

```ts
import Redis from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';

const client = new Redis(process.env.REDIS_URL!);
const subscriberClient = client.duplicate(); // new connection, same options
const subscriber = new ReconnectingRedisSubscriber({ client: subscriberClient });

const locks = new LockManager(
  new RedisStore({ client, subscriber }),
  { ttlMs: 10_000, acquireTimeoutMs: 50_000 },
);

await locks.runLocked(['invoice:42', 'customer:7'], async () => {
  // critical section; all keys or none
});

await locks.close();
client.disconnect();
subscriberClient.disconnect();
```

Redis needs two connections by design: a command client and a dedicated Pub/Sub
subscriber (a connection in subscriber mode cannot run regular commands).
ioredis calls the second one `duplicate()`, but it creates a **new connection
with the same options** — it does not clone the existing connection or its state.
Both are injected and owned by the caller: `locks.close()` detaches the store but
does not disconnect them. `FileStore` coordinates processes on the same host that
share a filesystem and needs no Redis. `PostgresStore` uses an existing Postgres
pool/listener instead of adding a separate Redis dependency.

## Install

From npm — [`@drlock/core`](https://www.npmjs.com/package/@drlock/core), [`@drlock/redis`](https://www.npmjs.com/package/@drlock/redis), [`@drlock/postgres`](https://www.npmjs.com/package/@drlock/postgres), [`@drlock/eslint-plugin`](https://www.npmjs.com/package/@drlock/eslint-plugin):

```sh
# Redis
npm i @drlock/core @drlock/redis ioredis

# PostgreSQL
npm i @drlock/core @drlock/postgres pg

# Single host / no external store
npm i @drlock/core
```

Optional lint rule for manual `acquire()` usage:

```sh
npm i -D eslint @drlock/eslint-plugin
```

```js
// eslint.config.js
import drlock from '@drlock/eslint-plugin';

export default [drlock.configs.recommended];
```

## Examples

Runnable, copy-pasteable examples — Redis first, then memory/file/Postgres. Each
boots a throwaway store, so no external services are needed.

- [`examples/01-redis-basic`](examples/01-redis-basic) — mutual exclusion
- [`examples/02-redis-reentrant`](examples/02-redis-reentrant) — nested `runLocked`
- [`examples/03-redis-cross-worker`](examples/03-redis-cross-worker) — two workers, one `contextId`
- [`examples/04-redis-multi-key`](examples/04-redis-multi-key) — all-or-nothing transfer
- [`examples/05-redis-using`](examples/05-redis-using) — manual lease with `await using` (Node >= 23)
- [`examples/06-memory-quickstart`](examples/06-memory-quickstart) — zero-dep intro
- [`examples/07-file-cross-worker`](examples/07-file-cross-worker) — single-host cross-process
- [`examples/08-postgres-transfer`](examples/08-postgres-transfer) — multi-key on SQL

See [`examples/README.md`](examples/README.md) for how to run them.

## Use cases

- **Worker handoff.** Pass the context id to another worker so it re-enters the
  task's lock instead of deadlocking. Sequence the handoff yourself: joined
  workers may run concurrently, so the lock does not prevent duplicate execution.
- **Multi-resource critical sections.** Acquire several keys in one all-or-nothing
  attempt and release the partial set on failure.
- **Local clusters.** Coordinate `cluster`, PM2, or child processes on one host
  with `FileStore`.
- **Distributed services.** Use Redis for low-latency wakeups, or PostgreSQL when
  it is already in the stack.
- **Graceful deploys.** Wait for local critical sections to finish before
  shutting down.

## Backends

| Package | Store | Deployment |
|---|---|---|
| `@drlock/core` | `MemoryStore` | One process; tests/dev only. |
| `@drlock/core` | `FileStore` | Processes sharing a local filesystem on one host; NFS/object-store mounts are untested. |
| `@drlock/redis` | `RedisStore` | Multiple machines; requires Redis and Pub/Sub. |
| `@drlock/postgres` | `PostgresStore` | Multiple machines; table + `LISTEN/NOTIFY`. |

## Packages

| Package | Purpose |
|---|---|
| [`@drlock/core`](packages/core/README.md) | `LockManager`, `Lease`, contexts, `LockStore`, memory/file stores. |
| [`@drlock/redis`](packages/redis/README.md) | Redis backend with Lua atomicity and Pub/Sub wakeups. |
| [`@drlock/postgres`](packages/postgres/README.md) | PostgreSQL backend with row locks and `LISTEN/NOTIFY`. |
| [`@drlock/eslint-plugin`](packages/eslint-plugin/README.md) | Requires `acquire()` leases to be released in `finally`. |

## Examples

### Cross-process reentrancy

Both workers use the same logical `contextId`; the second one re-enters instead
of blocking on the first.

```ts
const contextId = `job:${job.id}`;

// Worker A (separate process)
await locks.runInContext(contextId, async () => {
  await locks.runLocked('invoice:42', async () => {
    // ...
  });
});

// Worker B (separate process), same contextId
await locks.runInContext(contextId, async () => {
  await locks.runLocked('invoice:42', async () => {
    // re-entered the same lock; A and B may run concurrently
  });
});
```

### Manual lease and cancellation

```ts
const controller = new AbortController();

const lease = await locks.acquire('report:7', {
  ttlMs: 30_000,
  abortSignal: controller.signal, // rejects a waiting acquire
});

try {
  // ...
} finally {
  await lease.release();
}
```

### Non-blocking acquire and introspection

```ts
const lease = await locks.tryAcquire('report:7');
if (!lease) {
  // busy now; do something else
} else {
  try {
    // ...
  } finally {
    await lease.release();
  }
}

const info = await locks.getLockInfo('report:7');
if (info) {
  console.log(info.contextId, info.workers, info.remainingMs);
}
```

### Graceful shutdown

```ts
process.once('SIGTERM', async () => {
  await locks.waitAllReleased(30_000);
  await locks.close();
  client.disconnect();
  subscriberClient.disconnect();
});
```

## Design boundaries

- **TTL-first.** A lock is a lease, not a permanent mutex. A task has a
  bounded duration: leases are never renewed automatically, and joining a context
  never extends its TTL.
- **No fencing tokens.** Strict stale-writer protection belongs to the protected
  resource (version/CAS). The lock manager does not issue fencing tokens.
- **No Redlock/quorum.** The Redis backend expects one dedicated
  instance/primary; Redis Cluster is not a supported target.
- **FileStore is tested on one host with a local filesystem.** NFS and mounted
  object stores are untested and not guaranteed: correctness depends on mount
  semantics (atomic rename, exclusive create, mtime, `fs.watch`). Some NFS setups
  may work out of the box; others will not. Lockfile mutations use a best-effort
  sidecar `.mutex` (heartbeat, `dev/ino` checks, stale-age cleanup), not an OS
  file lock; a process paused in a mutation longer than `mutexStaleMs` can still
  race stale-mutex cleanup. Use Redis/PostgreSQL or a custom OS-lock store for
  strict file coordination.

## Development

```sh
npm ci
npm run check # typecheck + lint + tests
```

Tests use embedded real Redis and PostgreSQL binaries; Docker is not required.

Bug fixes should include a test that fails without the fix. See
[CONTRIBUTING.md](CONTRIBUTING.md).

## Documentation

- [Architecture](docs/architecture.md) — context/worker model, reentrancy,
  leases, wakeups, and the store contract.
- [Comparison](docs/comparison.md) — feature matrix against adjacent Node/JVM
  locking libraries.
- [Operations](docs/operations.md) — production checklist, store limits, and
  shutdown.
- [Troubleshooting](docs/troubleshooting.md) — symptoms, causes, and fixes.
- [Compatibility](docs/compatibility.md) — runtime, client, and backend
  baselines.
- [Changelog](CHANGELOG.md) — notable changes.
- [Security](SECURITY.md) — threat model and private reporting.
- Package READMEs above — setup, options, failure modes, and tests per backend.
- [Article: A distributed, reentrant lock for Node.js](docs/article-part-1.md) —
  the design story behind this lock (Part 1: cross-worker reentrancy and
  multi-key locking).
- [Article: Part 2 — the lock that survived production](docs/article-part-2.md) —
  fixed TTLs, the watchdog, wakeups, the store contract, and metrics.

## License

[MIT](LICENSE)
