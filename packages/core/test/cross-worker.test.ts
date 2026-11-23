import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { LockManager } from '../src/lock-manager.ts';
import { FileStore } from '../src/file.ts';
import { crossWorkerSuite, runWorker } from '../../../test-support/cross-worker-suite.ts';
import type { CrossWorkerHarness, CrossWorkerMode, CrossWorkerResult } from '../../../test-support/cross-worker-suite.ts';

const CHILD = fileURLToPath(new URL('./cross-worker.child.ts', import.meta.url));

function runChild(
  dir: string,
  keys: string[],
  ctxId: string,
  mode: CrossWorkerMode,
  onOutput?: (line: string) => void,
): Promise<CrossWorkerResult> {
  return runWorker([CHILD, dir, JSON.stringify(keys), ctxId, mode], onOutput);
}

crossWorkerSuite<string>('file', {
  async setup() {
    const dir = await mkdtemp(path.join(tmpdir(), 'drlock-xw-'));
    const store = new FileStore({ dir });
    const locks = new LockManager(store, { ttlMs: 30_000 });
    return {
      locks,
      context: dir,
      async close() {
        await locks.close();
        await rm(dir, { recursive: true, force: true });
      },
    };
  },
  runChild: (dir, keys, ctxId, mode, onOutput) => runChild(dir, keys, ctxId, mode, onOutput),
} satisfies CrossWorkerHarness<string>);
