// Boots throwaway Redis / Postgres for the examples, so no docker-compose or
// external services are needed. Mirrors what the test suites do.
import { createServer } from 'node:net';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RedisMemoryServer } from 'redis-memory-server';
import EmbeddedPostgres from 'embedded-postgres';

export interface EmbeddedRedis {
  url: string;
  stop: () => Promise<void>;
}

/** Starts a throwaway `redis-server` on a free port. */
export async function startEmbeddedRedis(): Promise<EmbeddedRedis> {
  const server = new RedisMemoryServer();
  const host = await server.getHost();
  const port = await server.getPort();
  return {
    url: `redis://${host}:${port}`,
    async stop() {
      await server.stop();
    },
  };
}

export interface EmbeddedPg {
  connectionString: string;
  stop: () => Promise<void>;
}

/** Starts a throwaway Postgres cluster on a free port. */
export async function startEmbeddedPostgres(): Promise<EmbeddedPg> {
  const port = await freePort();
  const pg = new EmbeddedPostgres({
    databaseDir: await mkdtemp(join(tmpdir(), 'drlock-example-pg-')),
    port,
    user: 'postgres',
    password: 'postgres',
    persistent: false,
  });
  await pg.initialise();
  await pg.start();
  return {
    connectionString: `postgres://postgres:postgres@127.0.0.1:${port}/postgres`,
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
