# Changelog

All notable changes to this project are documented here. From 1.0.0, the
packages follow semantic versioning: compatible additions arrive in minor
releases, breaking API or custom-store contract changes require a major release.

## 1.0.1 - 2026-12-21

Patch release for `@drlock/core`, `@drlock/redis`, and `@drlock/postgres`.
`@drlock/eslint-plugin` is unchanged and remains `1.0.0`.

### Fixed

- `@drlock/core` lock ordering: process every result in a multi-key store
  response, merge concurrent same-context acquisitions instead of overwriting
  their local state, and roll back local reentry counts when an acquire fails or
  times out. Release/expiry now use per-key barriers, active-acquire accounting,
  and per-key generations so stale, expired, or late store results cannot return
  an invalid lease or delete a newer holder's store record. Reentered local keys
  are revalidated after awaits, and `watchdog` timers cannot wrap on large TTLs.
- `@drlock/core` validation/introspection: reject timer values above
  `2_147_483_647` ms (`ttlMs`, `acquireTimeoutMs`, `pollIntervalMs`), clamp the
  watchdog delay, and keep lock names such as `__proto__` as ordinary own
  properties in `getLockInfoAll()`.
- `@drlock/core` `FileStore`: remove the in-memory fast path so a join is
  persisted before another worker can release; propagate non-`ENOENT` read
  errors instead of treating a live lock as free; add mutex heartbeat,
  `dev/ino` ownership checks, quarantine-based stale cleanup, and an ownership
  recheck immediately before atomic rename; roll back partial multi-key
  acquisition when a later key throws; encode unpaired UTF-16 surrogates
  injectively (`u16~` prefix + UTF-16LE); create new directories/files with modes
  `0700`/`0600`.
- `@drlock/redis`/`@drlock/postgres`: stop leaking backend subscriptions when
  `subscribe()` receives an already-aborted signal, is aborted during
  `SUBSCRIBE`/`LISTEN`, fails, or the store closes; clean up only this store's
  channels (per-channel `UNSUBSCRIBE`/`UNLISTEN`, never `UNLISTEN *`).
- Documentation: describe the FileStore sidecar mutex as best-effort (stale
  cleanup is independent of lease TTL; a paused-owner mutation race remains
  without OS file locks), update subscribe semantics, timer limits, permissions,
  key encoding, and add regression-test coverage for the fixes above.

## 1.0.0 - 2026-12-20

First stable release: all four packages are versioned `1.0.0` and the documented
API follows semantic versioning.

### Changed

- All packages now follow semantic versioning from `1.0.0`: compatible additions
  arrive in minor releases, breaking API or store-contract changes require a
  major release.
- `@drlock/postgres` includes the `0.0.6` rewrite: `acquire`/`release` run as one
  sorted multi-statement SQL script instead of plpgsql helper functions, schema
  validation covers only the table and expiry index, and legacy
  `<table>_acquire`/`_release` functions are dropped. Requires PostgreSQL 18+
  (`OLD` in `RETURNING`). `@drlock/postgres@0.0.6` is superseded by `1.0.0`.
- `@drlock/core`, `@drlock/redis`, and `@drlock/eslint-plugin` are re-released at
  `1.0.0` with their existing API.

## 0.0.6 - 2026-12-20

### Changed

- `@drlock/postgres`: `acquire`/`release` now run as one sorted multi-statement
  SQL script in a single implicit transaction instead of plpgsql helper
  functions; schema validation covers the table and expiry index only, and
  `createSchema()`/`migrateSchema()` drop legacy `<table>_acquire`/`_release`
  functions. Requires PostgreSQL 18+ (`OLD` in `RETURNING`).

Only `@drlock/postgres` changed in this release; the other packages stay at
`0.0.5`.

## 0.0.5 - 2026-11-28

### Changed

- `@drlock/postgres`: `createSchema()`/`migrateSchema()` take a per-table advisory
  lock (`drlock:schema:<table>`) and run all schema DDL on one locked connection,
  so concurrent schema setup (several workers starting at once) serializes instead
  of racing. `migrateSchema()` is now safe to call from every worker;
  `createSchema()`/`validateSchema()` remain for tighter control.
- Published packages now require **Node 20.11+** (was 22.6+); the shipped `dist`
  uses no Node 22-only APIs. The repository still develops/tests `.ts` on Node
  22.6+ natively, or through `tsx` on Node 20.

### Added

- `examples/` — runnable Redis/memory/file/PostgreSQL examples that boot throwaway
  stores (no external services); run in CI.
- CI: full test suite on Node 20.11 (`compat` job) plus examples on every run.

Note: the earlier `@drlock/postgres@0.0.4` staging was never published; its
changes ship here.

## 0.0.3 - 2026-11-28

### Added

- Cross-process reentrant locks keyed by a portable `contextId`; each worker
  keeps its own local refcount and the store keeps the worker set.
- All-or-nothing multi-key acquisition with partial release and whole-set retry.
- TTL leases with ownership-checked release, cooperative `expirySignal`, and a
  per-process hold watchdog.
- `LockStore` implementations for memory, local files, Redis, and PostgreSQL.
- Reactive wakeups with polling as the safety net; reconnect-aware Redis and
  PostgreSQL subscription adapters.
- `runLocked()`, context helpers, `tryAcquire()`, introspection, bounded
  `waitAllReleased()`/`close()`, tracing, logger, and optional metrics reporter.
- `@drlock/eslint-plugin` with the `require-release` rule.
- Public architecture, comparison, operations, troubleshooting, compatibility,
  and security documentation.

Earlier public releases: `0.0.1` (first npm publish) and `0.0.2` (added inline
source maps). `0.0.3` refreshes the README examples.
