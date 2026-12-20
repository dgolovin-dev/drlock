# Changelog

All notable changes to this project are documented here. The project is
pre-1.0; breaking changes are possible.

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
