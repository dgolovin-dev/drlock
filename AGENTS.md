# AGENTS.md

Fast orientation for AI agents working on `drlock`.

## What this is

`drlock` = Distributed Reentrant Lock: a TypeScript monorepo (npm workspaces) of
lock-manager + swappable lock stores. The headline idea: the lock context is a
shareable logical id (AsyncLocalStorage), so reentrancy works **across processes**,
not just per thread.

Read [`docs/architecture.md`](docs/architecture.md) first — public design (features,
rejected ideas, storage contract). A local gitignored `PLAN.md` may hold deeper
notes; `docs/comparison.md` is the feature matrix vs prior art. Keep docs in sync
with code.

## Layout

```
packages/core/          @drlock/core          LockManager, Lease, contexts, LockStore interface, MemoryStore, FileStore (zero runtime deps)
packages/redis/         @drlock/redis         RedisStore (Lua + Pub/Sub)
packages/postgres/      @drlock/postgres      PostgresStore (table + LISTEN/NOTIFY)
packages/eslint-plugin/ @drlock/eslint-plugin ESLint rules for manual lock APIs (plain ESM JS, no build)
```

The shared cross-worker suite lives in `packages/core/test/cross-worker-suite.ts`
and is imported by the core, redis, and postgres test programs.

Each runtime package: `src/` and `test/`, its own `package.json`/`tsconfig.json`
plus a `tsconfig.build.json`. Dev runs `.ts` natively (no build step); publishing
compiles to `dist/` (gitignored), and `exports` points at `dist`. The ESLint
plugin is the exception: plain ESM JS + `src/index.d.ts`, never built.

## Commands

```sh
npm run build                             # tsc -> dist for core, redis, postgres (publish output)
npm test                                  # build + all workspaces
npm run lint                              # ESLint (incl. @drlock/require-release)
npm run typecheck                         # build + all workspaces (tsc, noEmit)
npm run check                             # build + typecheck + lint + tests
npm test --workspace @drlock/postgres     # one package
npm test --workspace @drlock/eslint-plugin
node --experimental-strip-types --test packages/postgres/test/store.test.ts   # one file
```

Tests run against embedded real binaries (`redis-memory-server`,
`embedded-postgres`); docker is not needed. `dist/` is build output only, never
committed. `prepublishOnly` rebuilds before `npm publish`.

## Hard constraints

- **Strippable TypeScript** (`erasableSyntaxOnly`) in runtime packages: no
  `enum`, `namespace`, parameter properties, or anything needing codegen. Node
  runs `.ts` natively.
- Relative runtime imports carry the `.ts` extension; type-only imports use
  `import type`.
- ESLint plugin is plain ESM JS (`// @ts-check`) so ESLint can import it without
  a loader/build; keep it that way.
- Repo lint uses `eslint.config.js` with Babel's TypeScript parser (the
  typescript-eslint parser rejects TS 7). The `require-release` rule applies to
  manager-like receivers (`locks`, `lockManager`, `manager`) so raw
  `LockStore.acquire()` calls are not flagged.
- `node:test` + `node:assert/strict` only; no test framework.
- `@drlock/core` stays dependency-free; drivers are injected via duck-typed
  interfaces.
- Keep comments sparse and about *why*: invariants, failure modes, non-obvious
  trade-offs. No narration of the next line, no duplicated docs.
- `tsconfig` is strict with `noUncheckedIndexedAccess`.

## Invariants (do not break)

- Store ops are atomic per call and return results in input order.
- Lock record = `{ contextId, workers (set of worker ids), expiresAt }`;
  one process runs one `LockManager` with a unique auto-generated `workerId`, so a
  worker appears at most once and repeated acquire by it is idempotent.
- Records are **deleted on release** (file lockfile too); `getState()` returns
  `null` when free.
- `release` removes only the caller's worker entry; missing/wrong ownership
  returns `'notFound'`/`'notOwner'`.
- TTL is never prolonged (no auto-renewal). The watchdog always runs: when a
  lease deadline passes before release it logs an abnormal warning, best-effort
  releases the store record, and drops the stale local entry.
- `subscribe()` is a wakeup **hint**; the manager re-checks state and polls
  (`pollIntervalMs`) as the correctness net.
- Local reentrancy counting lives in `LockManager`; the store is touched only at
  the 0↔1 hold boundary.
- Postgres `acquire`/`release` require **READ COMMITTED** (the guard raises
  SQLSTATE `0A000`); `SELECT … FOR UPDATE` under stricter levels is
  nondeterministic. Optional
  `isolationLevel` wraps store queries in `SET LOCAL` transactions to override a
  stricter pool default. Expiry uses the database clock: acquire takes TTL,
  returns remaining TTL; client clocks never enter SQL.
- Redis/Postgres stores retry transient driver errors (`maxAttempts` 3,
  exponential backoff). Retries are at-least-once: an ambiguous connection drop
  may re-apply a command.
- Always configure driver timeouts (Redis command/connect; Postgres
  `statement_timeout`/`query_timeout`). `acquireTimeoutMs` races in-flight
  acquires client-side but cannot cancel the server operation.

## Lint

- `npm run lint` scans all `.ts`/`.js`; `npm run check` includes it.
- Tests intentionally exercising raw lease lifecycle use
  `// eslint-disable-next-line @drlock/require-release -- intentional test
  violation: ...` on the acquisition line. Do not disable the rule for a whole
  test file.

## ESLint plugin specifics

- `@drlock/eslint-plugin` exposes `require-release` plus a flat `recommended`
  config.
- Rules are name-based heuristics (no type info): direct `.release()` in
  `finally`; `await using`, `runLocked()`, and `tryAcquire()` are exempt.
- Tests use ESLint `RuleTester` wired to `node:test`; add valid false-positive
  cases before broadening detection.

## Postgres package specifics

- `PostgresStore({ pool, listener?, table?, channelPrefix?, logger?, isolationLevel? })`;
  the store never creates or closes connections. `ReconnectingPgListener` is the
  bundled reconnect-aware LISTEN adapter (`pg.Client` does not reconnect).
- Schema lifecycle: `createSchema()` creates/replaces functions, creates the
  table if missing, and rebuilds the expiry index. Recommended: every worker calls
  `migrateSchema()` at startup — a per-table advisory lock serializes concurrent
  calls, so one migrates and the rest no-op. `createSchema()` (no drops) /
  `validateSchema()` (check-only, throws `SchemaValidationError`) are for tighter
  control. Migrating a drifted table drops its rows.
- `table` may be schema-qualified (`'locks.drlock_locks'`); the schema must exist.
  Helper functions are `<table>_acquire` / `<table>_release`; the expiry index is
  `<table>_expires_idx`. `table`/`channelPrefix` are validated as simple
  identifiers (no SQL injection via config); the expiry index definition is
  checked by `validateSchema()` and rebuilt by `createSchema()`/`migrateSchema()`.
- NOTIFY channel: `<channelPrefix>_<sha256(key)[0:32]>`.
- Files: `src/postgres.ts` (implementation), `src/types.ts` (interfaces incl.
  `PostgresStoreApi`), `test/store.test.ts` (contract, isolation guard, schema
  drift), `test/cross-worker.test.ts` (9 shared multi-process scenarios),
  `test/embedded-pg.ts` (throwaway cluster).

## When changing the schema

Bump nothing manually: `validateSchema()` compares live columns/PK, the expiry
index, and each function's exact `prosrc` against the SQL generated in
`postgres.ts`. Any change to
`tableSql()`/`acquireFnSql()`/`releaseFnSql()` is detected automatically; update
`EXPECTED_COLUMNS` alongside the table DDL. Add a drift test to
`test/store.test.ts`.
