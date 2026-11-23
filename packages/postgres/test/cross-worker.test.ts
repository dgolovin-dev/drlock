import { before, after } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client, Pool } from 'pg';
import { LockManager } from '@drlock/core';
import { PostgresStore } from '../src/postgres.ts';
import { startEmbeddedPostgres } from './embedded-pg.ts';
import type { PgConnection } from './embedded-pg.ts';
import { crossWorkerSuite, runWorker } from '../../../test-support/cross-worker-suite.ts';
import type { CrossWorkerHarness, CrossWorkerMode, CrossWorkerResult } from '../../../test-support/cross-worker-suite.ts';

const CHILD = fileURLToPath(new URL('./cross-worker.child.ts', import.meta.url));

let connection: PgConnection;
let stopPg: () => Promise<void>;

before(async () => {
  const pg = await startEmbeddedPostgres();
  connection = pg.connection;
  stopPg = pg.stop;
});

after(async () => {
  await stopPg();
});

function runChild(
  keys: string[],
  ctxId: string,
  mode: CrossWorkerMode,
  onOutput?: (line: string) => void,
): Promise<CrossWorkerResult> {
  return runWorker([CHILD, JSON.stringify(connection), JSON.stringify(keys), ctxId, mode], onOutput);
}

crossWorkerSuite<void>('postgres', {
  async setup() {
    const pool = new Pool(connection);
    const listener = new Client(connection);
    await listener.connect();
    const store = new PostgresStore({ pool, listener });
    await store.createSchema();
    const locks = new LockManager(store, { ttlMs: 30_000 });
    return {
      locks,
      context: undefined,
      async close() {
        await locks.close();
        await listener.end();
        await pool.end();
      },
    };
  },
  runChild: (_context, keys, ctxId, mode, onOutput) => runChild(keys, ctxId, mode, onOutput),
} satisfies CrossWorkerHarness<void>);
