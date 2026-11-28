import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LockManager } from '../src/lock-manager.ts';
import { MemoryStore } from '../src/memory.ts';
import { defaultCaptureTrace } from '../src/call-site.ts';
import type { CallSite } from '../src/types.ts';

test('captured trace leads to the user acquire() call (stack + trace)', async () => {
  const traces: Record<string, unknown>[] = [];
  const releasedTtl: number[] = [];
  const reporter = {
    acquired: (e: { trace: Record<string, unknown> }) => { traces.push(e.trace); },
    released: (e: { trace: Record<string, unknown>; ttlMs: number }) => {
      traces.push(e.trace);
      releasedTtl.push(e.ttlMs);
    },
  };
  const locks = new LockManager(new MemoryStore(), {
    ttlMs: 1000,
    reporter,
    captureTrace: () => ({ ...defaultCaptureTrace(), traceId: 't-123' }),
  });

  // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
  const lease = await locks.acquire('k', { trace: { requestId: 'r-1' } });
  await lease.release();

  assert.equal(traces.length, 2);
  assert.equal(traces[1], traces[0]); // trace captured at acquire is reused on release
  assert.deepEqual(releasedTtl, [1000]);
  const t = traces[0]! as { callSite: CallSite; stack: CallSite[]; traceId?: string; requestId?: string };

  // top frame leads to THIS file (user code)
  assert.ok(t.callSite.file.includes('call-site.test.ts'), `expected user code, got ${t.callSite.file}`);
  assert.ok(t.stack.length >= 1);
  // trace merged: injectable captureTrace + explicit per-call trace
  assert.equal(t.traceId, 't-123');
  assert.equal(t.requestId, 'r-1');
});
