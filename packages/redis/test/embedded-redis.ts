import { RedisMemoryServer } from 'redis-memory-server';

export interface EmbeddedRedis {
  url: string;
  stop: () => Promise<void>;
}

/** Starts a throwaway `redis-server` on a free port for the test file. */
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
