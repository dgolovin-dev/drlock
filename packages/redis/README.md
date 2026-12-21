# @drlock/redis

Redis backend for `@drlock/core`: distributed, reentrant locks with atomic Lua
scripts and Pub/Sub wakeup. One batch = one round-trip (pipelined when the client
supports it).

## Install

```sh
npm i @drlock/core @drlock/redis ioredis
```

`ioredis` is not a dependency of this package — bring your own client implementing
the small `RedisCommandClient` / `RedisSubscriber` interfaces from `src/types.ts`.
ioredis works out of the box; other drivers need a thin adapter (their `eval`
signatures differ).

## Setup

```ts
import Redis from 'ioredis';
import { LockManager } from '@drlock/core';
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';

const client = new Redis(process.env.REDIS_URL!);        // commands + pipelining
const subscriberClient = client.duplicate();             // dedicated SUBSCRIBE connection
const subscriber = new ReconnectingRedisSubscriber({ client: subscriberClient });

const store = new RedisStore({
  client,
  subscriber,                 // optional: without it, acquisition falls back to polling
  keyPrefix: 'drlock:',       // namespace for lock keys
  channelPrefix: 'drlock:events:',
});

const locks = new LockManager(store, { ttlMs: 10_000, acquireTimeoutMs: 50_000 });

await locks.runLocked('invoice:42', async () => {
  // critical section; reentrant for the same context id
});

await locks.close();          // detaches handlers; connections stay open (caller owns them)
```

### Graceful shutdown

On `SIGTERM`, wait for every lock this process holds to be released naturally before
closing — so no critical section is cut short mid-work:

```ts
process.on('SIGTERM', async () => {
  await locks.waitAllReleased();   // resolves once all locks acquired by this process are released
  await locks.close();
  subscriberClient.disconnect();
  client.disconnect();
});
```

## Notes

- Requires Lua scripting and Pub/Sub.
- A lock is a single JSON string `{ ctx, ttl, workers: [workerId] }`. Expiry is
  the Redis key TTL (`PTTL` → `expiresAt`). Release removes the caller's worker,
  deletes the key when it was the last one, and publishes `released`.
- `workers: string[]` in results is the sorted worker-id list.
- `acquire`/`release`/`getState` do one `GET` + `cjson.decode`; `list` scans.
  Fresh locks use `SET ... PX`, and updates re-arm the remaining key TTL with
  `SET ... PX <PTTL>`.
- Wakeups are hints: `subscribe(key, signal)` requires an `AbortSignal` (also the
  unsubscribe). Awaiting it means `SUBSCRIBE` is active; its `awakePromise`
  resolves on release, reconnect, or abort, then waiters re-check state. An
  already-aborted signal sends no `SUBSCRIBE` and returns a resolved
  `awakePromise`; abort, failure, and `close()` unsubscribe only this store's
  channels. Without `subscriber`, `subscribe()` throws
  `LockSubscribeUnavailableError` immediately; `LockManager` treats that as
  polling-only mode instead of logging it. Polling (`pollIntervalMs`) remains the
  safety net.
- `ReconnectingRedisSubscriber` maps ioredis's second `ready` event to
  `onReconnect`; ioredis itself reconnects and (by default) resubscribes.
  Without the adapter, pass an `onReconnect` hook yourself or rely on polling.
  Reconnect is tested at store level; the shared cross-worker suite does not
  inject a reconnect proxy.
- There is no TTL renewal by design — pass a sufficient `ttlMs` up front.
- Transient errors (`ECONNRESET`, `ETIMEDOUT`, `LOADING`, `TRYAGAIN`, `READONLY`,
  closed connections, ...) are retried: `maxAttempts` (default 3),
  `retryDelayMs` (default 50, exponential). Retries are at-least-once.
- Scripts are cached with `EVALSHA` after the first `EVAL`; `NOSCRIPT` recovery
  retries only the failed calls, so commands are not double-applied.
- Multi-key `acquire`/`release` uses `client.pipeline()` when available; otherwise
  calls run sequentially.
- Run locks on a dedicated single-node/primary Redis, separate from cache/data.
  Redis Cluster is **not a supported target**: `list()` is node-local and cluster
  behavior is not exercised. Use a hash-tagged prefix (`keyPrefix:
  'drlock:{locks}:'`) only if you accept that limitation.
- No Redlock/quorum — not a requirement for this project (not designed here). If
  Redis is unavailable, lock calls fail; a failover can lose locks and briefly
  break mutual exclusion. TTL expiry, the watchdog, and resource-side
  version/CAS are the recovery story. Need quorum semantics — the `LockStore`
  interface and cross-worker suite are open; write a custom store.
- `list()` uses `SCAN` over the namespace and is single-node. The store exhausts
  the cursor inside Lua, so a large namespace can block that Redis for the
  duration. `SCAN` is also required on ElastiCache Serverless, where `KEYS` is
  unavailable.
- Connections are injected and never closed by the store; sharing instrumented
  clients is fine. Always configure Redis timeouts (`commandTimeout`,
  `connectTimeout`): manager deadlines are client-side races and cannot cancel
  an in-flight command.

Details: [`src/redis.ts`](src/redis.ts); exported interfaces (incl. `RedisStoreLogFields`): [`src/types.ts`](src/types.ts). Contract, retries and
script-cache tests: [`test/store.test.ts`](test/store.test.ts); multi-process
behavior: [`test/cross-worker.test.ts`](test/cross-worker.test.ts) (9 shared
scenarios via `packages/core/test/cross-worker-suite.ts`).
