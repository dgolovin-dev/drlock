import { createServer } from 'node:net';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import EmbeddedPostgres from 'embedded-postgres';

export interface PgConnection {
  host: string;
  port: number;
  user: string;
  password: string;
  database: string;
}

export interface EmbeddedPg {
  connection: PgConnection;
  stop: () => Promise<void>;
}

/** Starts a throwaway Postgres cluster on a free port for the test file. */
export async function startEmbeddedPostgres(): Promise<EmbeddedPg> {
  const port = await freePort();
  const pg = new EmbeddedPostgres({
    databaseDir: await mkdtemp(join(tmpdir(), 'drlock-pg-')),
    port,
    user: 'postgres',
    password: 'postgres',
    persistent: false,
  });
  await pg.initialise();
  await pg.start();
  return {
    connection: { host: '127.0.0.1', port, user: 'postgres', password: 'postgres', database: 'postgres' },
    async stop() {
      await pg.stop();
    },
  };
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const address = srv.address();
      if (address && typeof address === 'object') {
        srv.close((err) => (err ? reject(err) : resolve(address.port)));
      } else {
        srv.close(() => reject(new Error('failed to resolve a free port')));
      }
    });
  });
}
