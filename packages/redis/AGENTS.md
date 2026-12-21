# AGENTS.md — @drlock/redis

Redis backend for `@drlock/core`. A lock is one JSON string; `acquire`/`release`
each run one Lua script (atomic), and a batch is pipelined into one round-trip.
Wakeup is Pub/Sub. Reentrancy (same context id, possibly from other processes) is
the `workers` array of worker ids. Release removes only the caller's own worker
entry.

Setup and usage: see [`README.md`](README.md). Full design:
[`docs/architecture.md`](../../docs/architecture.md).

## Public API

```ts
import { RedisStore, ReconnectingRedisSubscriber } from '@drlock/redis';

const subscriber = new ReconnectingRedisSubscriber({ client: client.duplicate() });

const store = new RedisStore({
  client,                  // RedisCommandClient: eval/evalsha/pipeline (ioredis-compatible)
  subscriber,              // optional; omit => polling
  keyPrefix?,              // default 'drlock:'
  channelPrefix?,          // default 'drlock:events:'
  logger?,                 // Logger<RedisStoreLogFields>
  maxAttempts?,            // default 3
  retryDelayMs?,           // default 50 (doubles per attempt)
});

// acquire / release / subscribe / getState / list / close — the core LockStore contract
```

Typical use is `new LockManager(store, opts)` from `@drlock/core`, not the store
directly.

## Invariants specific to this store

- Release is ownership-checked: wrong context/worker => `notOwner`; missing key => `notFound`.
- Holders are the `workers` array inside the lock JSON; a lock is free when it is
  empty. APIs expose the worker ids (`workers: string[]`). Re-acquiring by a
  listed worker is idempotent (one process = one manager = one unique workerId).
- Release **deletes the key** when the last worker leaves and publishes
  `released` on `<channelPrefix><key>`. Updates re-arm the remaining TTL with
  `SET ... PX <PTTL>`.
- Expiry is the Redis key TTL: fresh locks use `SET ... PX`, updates re-arm with
  `SET ... PX <PTTL>`. `expiresAt` is derived from `PTTL`.
- `subscribe(key, signal)` requires an `AbortSignal` (also the unsubscribe) and
  resolves once `SUBSCRIBE` is active; its `awakePromise` is the wakeup. It
  resolves on next release, on reconnect, or on abort; waiters must re-check
  state. An already-aborted signal sends no `SUBSCRIBE` and returns a resolved
  `awakePromise`; abort during an in-flight subscribe, subscribe failure, and
  `close()` unsubscribe only this store's channels. Polling (`pollIntervalMs` in
  `LockManager`) is the correctness net. Without a `subscriber`, acquisition
  effectively polls and `subscribe()` throws `LockSubscribeUnavailableError`
  immediately (the manager treats it as the polling fallback, without error logs).
- `ReconnectingRedisSubscriber` is the default ioredis adapter: ioredis reconnects
  and resubscribes, the adapter maps a post-initial `ready` to `onReconnect`.
- Connections are injected and never created/closed here; sharing instrumented
  clients is fine. `close()` only detaches listeners/handlers.
- Require client timeouts (`commandTimeout`, `connectTimeout`): manager deadlines
  race but do not cancel in-flight Redis commands.
- Transient errors are retried (`ECONNRESET`, `ETIMEDOUT`, `LOADING`, `TRYAGAIN`,
  `READONLY`, connection-closed messages, ...). Retries are at-least-once.

## Key layout

- Lock value `<keyPrefix>locks:<key>`: `{"ctx": "...", "ttl": 0,
  "workers": ["workerId"]}`. `ttl` is the original lease duration in ms;
  expiry is the Redis key TTL.
- Channel `<channelPrefix><key>`, payload `released`.
- Default prefixes end with `:` and are concatenated as-is.

## Scripts, pipelining, retries

- Lua kinds: `acquire | release | getState | list`; each carries a stable
  `-- drlock:<kind>` tag.
- First call per script uses `EVAL` (populates the server cache); later calls use
  `EVALSHA`. `NOSCRIPT` (flush/failover) retries only the failed calls with `EVAL`,
  so commands are never applied twice by the recovery path.
- `acquire`/`release`/`getState` do one `GET` + `cjson.decode`; `list` scans.
  Writes use `SET ... PX`, and updates reuse `PTTL`.
- With `client.pipeline()`, multi-key `acquire`/`release` runs in one round-trip;
  without it, calls run sequentially.
- Each script's SHA-1 is derived from its body in `SCRIPTS`; if you change a Lua
  body, add/adjust a drift test.

## Redis Cluster / compatibility

- Requires Lua scripting and Pub/Sub.
- Intended topology: a dedicated single-node/primary Redis for locks, separate
  from cache/data. Redis Cluster is not a supported target (`list` is node-local);
  a hash-tagged prefix is opt-in only.
- No Redlock/quorum — not a project requirement. Redis outage/failover can lose
  locks; TTL + watchdog + resource version/CAS are the recovery path. Need
  quorum semantics — the interface and cross-worker suite are open; implement a
  custom store.
- `list()` uses a `SCAN` loop inside the script (blocking until the cursor is
  exhausted) and only sees the node it runs on — a single-node introspection
  helper. Keep `SCAN`, not `KEYS`: `KEYS` is unavailable on ElastiCache Serverless.
- ioredis matches the interfaces directly; other drivers need a thin adapter for
  `eval`, optional `evalsha`/`pipeline`, and the subscriber surface (`on`/`off`,
  optional `onReconnect`).

## Tests / files

- `src/redis.ts` — implementation and Lua scripts; `src/types.ts` — exported
  interfaces (`RedisStoreLogFields`, client shapes).
- `test/reconnecting-subscriber.test.ts` — default subscriber adapter.
- `test/store.test.ts` — contract, pipelining, NOSCRIPT, retries,
  reconnect.
- `test/cross-worker.test.ts` — 9 shared multi-process scenarios via
  `packages/core/test/cross-worker-suite.ts`.
- `test/embedded-redis.ts` — throwaway `redis-server` (`redis-memory-server`),
  no docker or external service.

```sh
npm test --workspace @drlock/redis
node --experimental-strip-types --test test/store.test.ts   # from this package
```

Code is strippable TS run natively by Node in dev; `npm run build` compiles to
`dist/` for npm publishing. Keep relative imports with `.ts` (or `@drlock/core`)
and use `node:test` only.
