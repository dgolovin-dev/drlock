// 06 — zero-dependency quickstart with MemoryStore (process-local; for an API
// intro only — it does not coordinate other processes).
//
//   node --experimental-strip-types examples/06-memory-quickstart/index.ts
import { LockManager, MemoryStore } from '@drlock/core';

const locks = new LockManager(new MemoryStore(), { ttlMs: 5_000, acquireTimeoutMs: 1_000 });

await locks.runLocked('demo', async () => {
  console.log('inside the lock');
  await locks.runLocked('demo', async () => {
    console.log('re-entered the same lock');
  });
});

await locks.close();
console.log('done');
