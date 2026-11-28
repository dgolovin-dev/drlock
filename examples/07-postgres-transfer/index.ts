// 07 — multi-key transfer on PostgreSQL (row locks + LISTEN/NOTIFY).
// Same pattern as 04, but the store lives in SQL instead of Redis.
//
//   docker compose -f examples/docker-compose.yml up -d postgres
//   DATABASE_URL=postgres://postgres:postgres@localhost:5432/drlock \
//     node --experimental-strip-types examples/07-postgres-transfer/index.ts
import { Client, Pool } from 'pg';
import { LockManager } from '@drlock/core';
import { PostgresStore, ReconnectingPgListener } from '@drlock/postgres';

const connectionString =
  process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/drlock';

const pool = new Pool({ connectionString });
const listener = new ReconnectingPgListener({
  createClient: () => new Client({ connectionString }),
});
await listener.connect();

const store = new PostgresStore({ pool, listener, table: 'drlock_locks', channelPrefix: 'drlock' });
await store.createSchema();

const locks = new LockManager(store, { ttlMs: 10_000, acquireTimeoutMs: 5_000 });
const balances: Record<string, number> = { a: 100, b: 0 };

async function transfer(from: string, to: string, amount: number): Promise<void> {
  await locks.runLocked([`player:${from}`, `player:${to}`], async () => {
    const available = balances[from]!;
    if (available < amount) throw new Error(`insufficient balance for ${from}`);
    balances[from] = available - amount;
    balances[to] = balances[to]! + amount;
  });
}

await Promise.all([transfer('a', 'b', 25), transfer('a', 'b', 35)]);
console.log(balances); // { a: 40, b: 60 }

await locks.close();
await listener.close();
await pool.end();
