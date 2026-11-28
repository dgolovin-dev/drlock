// 07 — cross-process join on one host with FileStore (no external services).
// Two managers act as two workers sharing a local directory. In production these
// would be separate processes on the same host / shared volume.
//
//   node --experimental-strip-types examples/07-file-cross-worker/index.ts
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { FileStore, LockManager } from '@drlock/core';

const dir = await mkdtemp(path.join(tmpdir(), 'drlock-example-'));
const makeWorker = () =>
  new LockManager(new FileStore({ dir }), { ttlMs: 5_000, acquireTimeoutMs: 2_000 });

const a = makeWorker();
const b = makeWorker();
const ctx = 'job:1';

try {
  await a.runInContext(ctx, async () => {
    await a.runLocked('resource', async () => {
      console.log('A holds resource (pid', process.pid, ')');
      await b.runInContext(ctx, () =>
        b.runLocked('resource', async () => {
          console.log('B joined the SAME context (no block)');
        }),
      );
    });
  });
} finally {
  await a.close();
  await b.close();
  await rm(dir, { recursive: true, force: true });
}
