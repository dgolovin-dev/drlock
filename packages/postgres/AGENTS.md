# AGENTS.md — @drlock/postgres

PostgreSQL backend for `@drlock/core`. The lock is a table row; `acquire`/`release`
each run one sorted multi-statement SQL script (one round-trip per batch, one
implicit transaction), serialized by row locks. Requires PostgreSQL 18+ (`OLD` in
`RETURNING`). Wakeup is `LISTEN/NOTIFY`. Reentrancy (same context id, possibly from
other processes) is a JSONB array of worker ids; release removes only the caller's
own worker entry.

Setup and usage: see [`README.md`](README.md). Full design:
[`docs/architecture.md`](../../docs/architecture.md).

## Public API

```ts
import { PostgresStore, ReconnectingPgListener, SchemaValidationError } from '@drlock/postgres';

const store = new PostgresStore({
  pool,                  // PgPool: query() + connect() (node-postgres)
  listener?,             // PgListener: dedicated LISTEN connection; omit => polling only
  table?,                // default 'drlock_locks'; may be 'schema.table'
  channelPrefix?,        // default 'drlock'
  logger?,               // structured logger for background errors
  isolationLevel?,         // null = pool default (must be RC/RU); 'read committed' to override
});

await store.migrateSchema();  // safe from every worker (advisory-locked)
// acquire / release / subscribe / getState / list / close — the core LockStore contract
```

`ReconnectingPgListener` is the default LISTEN adapter:
`new ReconnectingPgListener({ createClient: () => new Client(cfg) })`, then
`await listener.connect()`; it
reconnects with backoff and drives `onReconnect`. Typical use is
`new LockManager(store, opts)` from `@drlock/core`, not the store directly.
`LockManager.waitAllReleased()` is the graceful-shutdown helper.

## Invariants specific to this store

- `acquire`/`release` require **READ COMMITTED** (`READ UNCOMMITTED` is
  equivalent); stricter levels raise SQLSTATE `0A000`. `SELECT … FOR UPDATE`
  under RR/SERIALIZABLE is nondeterministic.
- All expiry decisions use the database clock: acquire uses `transaction_timestamp()`
  (one deadline per batch) and returns `remaining_ms` + `ttl_ms`;
  `getState`/`list`/`sweep` use `clock_timestamp()`. No client timestamp enters
  SQL. JS derives `expiresAt = Date.now() + remaining_ms` (same pattern as Redis),
  so host clock skew does not affect lock validity.
- `isolationLevel` optionally wraps each store query or script in a transaction
  with `SET LOCAL TRANSACTION ISOLATION LEVEL …`, so the store works even if the
  pool's default is stricter. It adds `BEGIN`/`COMMIT` round-trips; `null` (default)
  leaves the connection default untouched, so that default must already be
  READ COMMITTED/READ UNCOMMITTED (the script's first statement raises, translated
  to SQLSTATE `0A000`, otherwise).
- Scripts are simple-query multi-statements (no bind params): string literals go
  through `sqlLiteral()`. The first statement is the isolation guard; keep it
  first so stricter isolation aborts before any DML.
- Release is ownership-checked: wrong context/worker => `notOwner`; missing row => `notFound`.
- Multi-key `acquire`/`release` sort keys before emitting statements (global
  order) to prevent reverse-order deadlocks, then restore the caller's input order
  in the result array.
- `workers` is the set of worker ids; a lock is free when `workers = []`. APIs expose
  the worker ids (`workers: string[]`).
- Release **deletes the row** when the last worker leaves. `sweep()` removes
  expired/orphan rows.
- `subscribe(key, signal)` requires an `AbortSignal` (also the unsubscribe) and
  resolves once `LISTEN` is active; its `awakePromise` is the wakeup. It
  resolves on next release, on reconnect, or on abort — a hint;
  waiters must re-check state. An already-aborted signal sends no `LISTEN` and
  returns a resolved `awakePromise`; abort during an in-flight `LISTEN`, failure,
  and `close()` use per-channel `UNLISTEN` (never `UNLISTEN *` on a shared
  connection). Polling (`pollIntervalMs` in `LockManager`) is the correctness
  net. Without a `listener`, `subscribe()` throws
  `LockSubscribeUnavailableError` immediately (the manager treats it as the
  polling fallback, without error logs).
- Reconnect wakeups depend on `listener.onReconnect`; raw `pg.Client` does not
  reconnect by itself. Use the bundled `ReconnectingPgListener` (or your own
  wrapper), otherwise polling is the fallback.
- Connections are injected and never created/closed here; share instrumented
  clients freely. Require `statement_timeout`/`query_timeout`/pool connect
  timeouts: manager deadlines do not cancel in-flight queries.
- Transient driver errors are retried (`maxAttempts` 3, exponential backoff;
  `retryDelayMs` 50). Retries are at-least-once — don't assume a command ran 0 or 1 times.

## Schema lifecycle

- `createSchema()` — creates the table if missing and rebuilds a missing/wrong
  expiry index; a drifted table needs `migrateSchema()`.
- `validateSchema()` — throws `SchemaValidationError` listing every mismatch
  (table existence/columns/PK via `pg_attribute`+`pg_constraint`; expiry index
  validity/table/column definition).
- `migrateSchema()` — replaces drifted objects, then validates. **Replacing a
  drifted table drops its rows** (in-flight locks lost).
- `createSchema()`/`migrateSchema()` take a per-table advisory lock
  (`drlock:schema:<table>`), so concurrent calls serialize their DDL. Recommended:
  every worker calls `migrateSchema()` at startup (one migrates, the rest no-op).
  Use `createSchema()` (no drops) / `validateSchema()` (check-only, fail fast) when
  you want tighter control, e.g. a separate migration job.

Changing DDL? Update `EXPECTED_COLUMNS` alongside `tableSql()`; validation compares
live schema to the generated SQL automatically (columns, PK, expiry index). Add a
drift test to `test/store.test.ts`.

## Naming details

- Expiry index: `<table>_expires_idx` on `(lock_expires_at)` for `sweep()`/`list()`.
- `table`/`channelPrefix` are validated in the constructor: simple SQL
  identifiers (table may be `schema.name`), derived-name length fits 63 bytes,
  channel prefix ≤30 bytes. This prevents SQL injection via config.
- A schema-qualified `table` (`'locks.drlock_locks'`) works if the schema already
  exists.
- NOTIFY channel per key: `<channelPrefix>_<sha256(key) first 32 hex chars>`.

## Tests / files

- `src/postgres.ts` — implementation; `src/types.ts` — exported interfaces (incl. `PostgresStoreApi`).
- `test/store.test.ts` — contract, isolation guard, schema drift/migration, reconnect.
- `test/reconnecting-listener.test.ts` — default LISTEN adapter (reconnect, notification forwarding).
- `test/cross-worker.test.ts` — 9 shared multi-process scenarios via
  `packages/core/test/cross-worker-suite.ts`.
- `test/embedded-pg.ts` — throwaway real Postgres (`embedded-postgres`), no docker.

```sh
npm test --workspace @drlock/postgres
node --experimental-strip-types --test test/store.test.ts   # from this package
```

Code is strippable TS run natively by Node in dev; `npm run build` compiles to
`dist/` for npm publishing. Keep relative imports with `.ts` and use `node:test`
only.
