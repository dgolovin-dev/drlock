# Examples

Runnable, copy-pasteable examples. Ordered from the canonical distributed
backend (**Redis**) first, then simpler local stores.

> `01`–`04` and `07` expect services from [`docker-compose.yml`](./docker-compose.yml).
> `05` and `06` need no external services.

| # | Example | Store | Shows |
|---|---|---|---|
| 01 | [`01-redis-basic`](./01-redis-basic) | Redis | mutual exclusion on one key |
| 02 | [`02-redis-reentrant`](./02-redis-reentrant) | Redis | nested `runLocked` re-enters, no deadlock |
| 03 | [`03-redis-cross-worker`](./03-redis-cross-worker) | Redis | two workers join one `contextId` |
| 04 | [`04-redis-multi-key`](./04-redis-multi-key) | Redis | all-or-nothing transfer across two keys |
| 05 | [`05-memory-quickstart`](./05-memory-quickstart) | Memory | zero-dep API intro |
| 06 | [`06-file-cross-worker`](./06-file-cross-worker) | File | cross-process join on one host, no services |
| 07 | [`07-postgres-transfer`](./07-postgres-transfer) | Postgres | multi-key transfer on SQL + LISTEN/NOTIFY |

## Run

```sh
npm install
npm run build            # examples import the built packages

docker compose -f examples/docker-compose.yml up -d redis postgres

REDIS_URL=redis://localhost:6379 \
  node --experimental-strip-types examples/01-redis-basic/index.ts

DATABASE_URL=postgres://postgres:postgres@localhost:5432/drlock \
  node --experimental-strip-types examples/07-postgres-transfer/index.ts

# zero-dependency
node --experimental-strip-types examples/05-memory-quickstart/index.ts
node --experimental-strip-types examples/06-file-cross-worker/index.ts
```

On Node 24 `--experimental-strip-types` is optional.

`npm run examples:check` type-checks all examples and runs the zero-dependency
ones, so they do not bit-rot.
