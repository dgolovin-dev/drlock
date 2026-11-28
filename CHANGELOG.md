# Changelog

All notable changes to this project are documented here. The project is
pre-1.0; breaking changes are possible.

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
