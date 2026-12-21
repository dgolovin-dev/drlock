# @drlock/postgres

PostgreSQL backend for `@drlock/core`: distributed, reentrant locks stored as table
rows, with `LISTEN/NOTIFY` wakeup. One batch = one round-trip: a sorted
multi-statement SQL script in a single implicit transaction.

## Install

```sh
npm i @drlock/core @drlock/postgres pg
```

`pg` is not a dependency of this package — bring your own client implementing the
small `PgPool` / `PgListener` interfaces from `src/types.ts` (node-postgres
works out of the box).

## Setup

```ts
import { Pool, Client } from 'pg';
import { LockManager } from '@drlock/core';
import { PostgresStore, ReconnectingPgListener } from '@drlock/postgres';

const connectionString = process.env.DATABASE_URL;
const pool = new Pool({ connectionString });            // commands + transactions
const listener = new ReconnectingPgListener({
  createClient: () => new Client({ connectionString }), // dedicated LISTEN connection
});
await listener.connect();

const store = new PostgresStore({
  pool,
  listener,                    // recommended: reconnect-aware LISTEN connection
  table: 'drlock_locks',       // may be schema-qualified: 'locks.drlock_locks'
  channelPrefix: 'drlock',     // NOTIFY channel prefix
  // Keep null only if the pool/role default is READ COMMITTED or READ UNCOMMITTED
  // (PG treats RU as RC); otherwise set 'read committed' to override it (adds
  // BEGIN/COMMIT around each query).
  isolationLevel: null,
});

await store.migrateSchema();   // safe from every worker (advisory-locked)

const locks = new LockManager(store, { ttlMs: 10_000, acquireTimeoutMs: 50_000 });

await locks.runLocked('invoice:42', async () => {
  // critical section; reentrant for the same context id
});

await locks.close();           // unsubscribes; connections stay open (caller owns them)
```

### Graceful shutdown

On `SIGTERM`, wait for every lock this process holds to be released naturally before
closing — so no critical section is cut short mid-work:

```ts
process.on('SIGTERM', async () => {
  await locks.waitAllReleased();   // resolves once all locks acquired by this process are released
  await locks.close();
  await listener.close();
  await pool.end();
});
```

## Schema lifecycle

| Method | Purpose |
|---|---|
| `createSchema()` | Creates the table if missing and rebuilds a missing/wrong expiry index; a drifted table needs `migrateSchema()`. |
| `validateSchema()` | Throws `SchemaValidationError` listing every table/index mismatch. |
| `migrateSchema()` | Drops and recreates drifted objects, then validates. |

Every worker can call `migrateSchema()` at startup: it takes a per-table Postgres
advisory lock, so concurrent calls (several workers starting at once) serialize —
one migrates and the rest re-check and find nothing to do. Migrating a drifted
table drops its rows, so in-flight locks are lost — run it before serving traffic.

`createSchema()`/`validateSchema()` are for tighter control: `createSchema()`
creates without dropping a drifted table, and `validateSchema()` only checks and
throws (fail fast, no mutation) — e.g. run migrations as a separate job and have
the other workers validate.

## Notes

- Expiry is decided entirely by PostgreSQL: acquire uses `transaction_timestamp()`
  so all keys in a batch share one deadline, while `getState`/`list`/`sweep` use
  `clock_timestamp()`. The script takes TTL in and returns remaining TTL, never
  absolute client time. Client clock skew therefore does not affect lock validity;
  JS turns the remaining TTL into `expiresAt` for the manager.
- Multi-key acquire/release sort keys and run in one multi-statement transaction,
  so row locks are taken in a deterministic order and reverse-order deadlocks are
  avoided. This is a Postgres implementation choice, not part of the `LockStore`
  contract:
  per-key transactions, conditional upserts, or `NOWAIT`/`SKIP LOCKED` are
  possible with different round-trip/partial-cleanup trade-offs.
- `acquire`/`release` require **READ COMMITTED** (PostgreSQL treats `READ
  UNCOMMITTED` as equivalent). Stricter levels raise SQLSTATE `0A000`. With
  `isolationLevel: null` the pool/session default is used as-is, so it must already
  be RC/RU. Set `isolationLevel: 'read committed'` to wrap store queries in
  `SET LOCAL TRANSACTION ISOLATION LEVEL …` and override a stricter default
  (adds `BEGIN`/`COMMIT` round-trips).
- Schema-qualified `table` requires the schema to exist. The expiry index is
  `<table>_expires_idx` on `lock_expires_at`. Other indexes are not validated:
  `validateSchema()` checks the expiry index definition and `migrateSchema()`
  drops/recreates it if wrong.
- Requires PostgreSQL 18+ (`OLD` in `RETURNING`).
- `table` must be a simple SQL identifier or `schema.name` (letters/digits/`_`/`$`,
  each part ≤63 bytes, enough room for derived names); `channelPrefix` must be a
  simple identifier ≤30 bytes. Invalid values throw at construction (this also
  prevents SQL injection through config).
- NOTIFY channel per key: `<channelPrefix>_<sha256(key) first 32 hex chars>`.
- `subscribe(key, signal)` requires an `AbortSignal` (also the unsubscribe).
  Awaiting it means `LISTEN` is active; its `awakePromise` resolves on
  release/reconnect/abort. An already-aborted signal sends no `LISTEN` and
  returns an already-resolved `awakePromise`; abort, failure, and `close()` send
  per-channel `UNLISTEN` only for this store's channels. Without `listener`, it
  throws `LockSubscribeUnavailableError` immediately; `LockManager` treats it as
  polling-only mode.
- Connections are injected and never closed by the store; sharing instrumented
  clients is fine. Always configure Postgres timeouts (`statement_timeout` /
  `query_timeout`, pool `connectionTimeoutMillis`): lock-manager deadlines are
  client-side races and cannot cancel an in-flight query.
- The setup uses `ReconnectingPgListener`: raw `pg.Client` does not auto-reconnect,
  and a dropped LISTEN connection is normal in production. Without a reconnect
  hook, correctness falls back to polling; `ReconnectingPgListener` reconnects
  with backoff and wakes waiters. Reconnect is tested at store level; the shared
  cross-worker suite does not inject a reconnect proxy.
- There is no TTL renewal by design — pass a sufficient `ttlMs` up front.
- Release deletes the lock row when the last worker leaves; call `sweep()`
  periodically to drop expired/orphan rows. `sweep()` is maintenance, not a
  correctness requirement: acquire ignores/replaces expired rows without it.
- Transient driver errors (`ECONNRESET`, `57P03`, deadlock `40P01`, ...) are retried:
  `maxAttempts` (default 3), `retryDelayMs` (default 50, exponential). Retries are
  at-least-once, so an ambiguous drop can re-apply a query.

Details: [`src/postgres.ts`](src/postgres.ts); exported interfaces (incl. `PostgresStoreApi`): [`src/types.ts`](src/types.ts). Contract, isolation and schema-drift
tests: [`test/store.test.ts`](test/store.test.ts); multi-process behavior:
[`test/cross-worker.test.ts`](test/cross-worker.test.ts) (9 shared scenarios via
`packages/core/test/cross-worker-suite.ts`).
