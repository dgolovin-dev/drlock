# Examples

Runnable, copy-pasteable examples. Ordered from the canonical distributed
backend (**Redis**) first, then simpler local stores. Every example boots the
store it needs (a throwaway Redis / Postgres) via [`embedded.ts`](./embedded.ts),
so there is **no docker-compose or external service** to start — just run it.

| # | Example | Store | Shows |
|---|---|---|---|
| 01 | [`01-redis-basic`](./01-redis-basic) | Redis | mutual exclusion on one key |
| 02 | [`02-redis-reentrant`](./02-redis-reentrant) | Redis | nested `runLocked` re-enters, no deadlock |
| 03 | [`03-redis-cross-worker`](./03-redis-cross-worker) | Redis | two workers join one `contextId` |
| 04 | [`04-redis-multi-key`](./04-redis-multi-key) | Redis | all-or-nothing transfer across two keys |
| 05 | [`05-redis-using`](./05-redis-using) | Redis | manual lease with `await using` (Node >= 23) |
| 06 | [`06-memory-quickstart`](./06-memory-quickstart) | Memory | zero-dep API intro |
| 07 | [`07-file-cross-worker`](./07-file-cross-worker) | File | cross-process join on one host, no services |
| 08 | [`08-postgres-transfer`](./08-postgres-transfer) | Postgres | multi-key transfer on SQL + LISTEN/NOTIFY |

## Run

Run from the repository root (paths below are relative to it):

```sh
npm install
npm run build            # examples import the built packages
```

On **Node 22.6+** (native type stripping):

```sh
node --experimental-strip-types examples/01-redis-basic/index.ts
```

On **Node 24** the flag is optional: `node examples/01-redis-basic/index.ts`.

On **Node 20** there is no native type stripping — run examples through the
bundled `tsx`:

```sh
npx tsx examples/01-redis-basic/index.ts
```

`05-redis-using` uses the `using` syntax and needs **Node >= 23**, so skip it on
Node 20/22. Every example boots its own throwaway Redis/Postgres, so there are no
external services to start.

`npm run examples:check` type-checks all examples and runs them on the current
Node — native stripping on 22.6+, `tsx` on 20, skipping `05` below Node 23 — so
they do not bit-rot.
