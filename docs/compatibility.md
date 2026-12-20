# Compatibility

`drlock` follows semantic versioning from 1.0.0: compatible additions arrive in
minor releases, and breaking API or custom-store contract changes require a
major release. See [CHANGELOG.md](../CHANGELOG.md).

## Runtime

| Item | Requirement |
|---|---|
| Node.js | Published packages: `>=20.11.0` — the real runtime floor (`import.meta.filename`; `Symbol.asyncDispose` needs 20.5+). Repo dev/tests run `.ts` on Node 22.6+ natively, or through `tsx` on Node 20 (CI has a 20.11 compat job). Reference development uses Node 24. |
| Module system | ESM only (`"type": "module"`); no CommonJS entrypoints. |
| TypeScript | Repository sources are erasable `.ts` and run directly on Node; no `tsc` is needed at runtime. Published packages ship compiled JavaScript in `dist/` with declarations and source maps, because Node refuses to strip types under `node_modules` ([docs](https://nodejs.org/api/typescript.html#type-stripping-in-dependencies)). `await using`/`Symbol.asyncDispose` typings need TypeScript 5.2+; repo checks with TypeScript 7.0.2. |
| Runtime APIs | `AsyncLocalStorage`, `AbortSignal`, and explicit resource management typings. |
| Browser/edge | Not supported. The manager and stores use Node APIs. |
| `@drlock/core` | Zero runtime dependencies. |

## ESLint plugin

`@drlock/eslint-plugin` supports ESLint `^8.57.0`, `^9.0.0`, and `^10.0.0`.
It is plain ESM JavaScript and does not need a TypeScript build step.

## Backends

| Backend | Tested baseline | Requirements and limits |
|---|---|---|
| `MemoryStore` | In-process tests | One process only; tests/dev. |
| `FileStore` | Local filesystem tests | One host and a local filesystem. NFS/object-store mounts are untested and not guaranteed. |
| `RedisStore` | Redis 8.12 (current `redis-memory-server` download; not pinned) | Lua scripting and Pub/Sub. `ioredis` 5 is the reference client; compatible clients work through the duck-typed interface. One dedicated primary; Redis Cluster is not a target. |
| `PostgresStore` | PostgreSQL 18.7 (embedded test binary) | `jsonb`, `FOR UPDATE`, `LISTEN/NOTIFY`, `transaction_timestamp()`, and `OLD` in `RETURNING` (PostgreSQL 18+). READ COMMITTED is required. Older server versions are not in the test matrix. |

`ioredis` and `pg` are reference clients, not hard dependencies of the core. A
custom client must satisfy the minimal exported interfaces.

## Compatibility policy

- From 1.0.0, breaking API or custom-store contract changes require a major
  release; compatible additions arrive in minor releases.
- Custom `LockStore` implementations are the most likely to break: store
  operations, result order, and subscription readiness are part of the contract.
- Run `npm run check` against your pinned Node version when upgrading.
- Reconnect behavior is tested at store level; cross-worker reconnect is not in
  the shared suite.
