import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import type { LockManager } from '@drlock/core';

export type CrossWorkerMode = 'join' | 'block' | 'wait' | 'wait-hold' | 'join-hold' | 'crash';

export interface CrossWorkerResult {
  acquired: boolean;
  released: boolean;
}

export interface CrossWorkerHarness<T = void> {
  /** Parent manager plus store-specific child context. */
  setup(): Promise<{ locks: LockManager; close: () => Promise<void>; context: T }>;
  /** Runs a child against the same store. */
  runChild(
    context: T,
    keys: string[],
    ctxId: string,
    mode: CrossWorkerMode,
    onOutput?: (line: string) => void,
  ): Promise<CrossWorkerResult>;
}

function tsLoaderFlags(): string[] {
  // Native type stripping is Node 22.6+; older Node loads .ts through tsx.
  const [major = 0, minor = 0] = process.versions.node.split('.').map(Number);
  const nativeStrip = major > 22 || (major === 22 && minor >= 6);
  return nativeStrip ? ['--experimental-strip-types'] : ['--import', 'tsx'];
}

/** Spawns a child, streams stdout lines, and parses its result. */
export function runWorker(args: string[], onOutput?: (line: string) => void): Promise<CrossWorkerResult> {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [...tsLoaderFlags(), ...args], {
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    let buffer = '';
    const push = (chunk: string) => {
      buffer += chunk;
      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop() ?? '';
      for (const line of lines) onOutput?.(line);
    };
    let out = '';
    child.stdout.on('data', (d: Buffer) => {
      const text = d.toString();
      out += text;
      push(text);
    });
    const timer = setTimeout(() => child.kill(), 10_000);
    child.on('exit', () => {
      clearTimeout(timer);
      if (buffer !== '') onOutput?.(buffer);
      resolve({ acquired: out.includes('CHILD_ACQUIRED'), released: out.includes('CHILD_RELEASED') });
    });
  });
}

async function waitFor(predicate: () => boolean, timeoutMs = 5000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error('cross-worker wait timeout');
    await new Promise((r) => setTimeout(r, 5));
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/**
 * Shared cross-process suite: harnesses provide setup and child spawning;
 * scenarios (join, block, wakeup, expiry, multi-key, crash, introspection,
 * join TTL) live here.
 */
export function crossWorkerSuite<T>(label: string, harness: CrossWorkerHarness<T>): void {
  const name = (title: string) => `[${label}] ${title}`;

  test(name('child with the same context id joins the lock acquired by the parent'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-join:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;

    let acquired = false;
    await parent.locks.runInContext(ctxId, async () => {
      // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
      const lease = await parent.locks.acquire(resource);
      acquired = (await harness.runChild(parent.context, [resource], ctxId, 'join')).acquired;
      await lease.release();
    });
    assert.equal(acquired, true);
  });

  test(name('child with a different context id does not join (blocks)'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-block:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;

    let acquired = false;
    await parent.locks.runInContext(ctxId, async () => {
      // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
      const lease = await parent.locks.acquire(resource);
      acquired = (await harness.runChild(parent.context, [resource], ctxId, 'block')).acquired;
      await lease.release();
    });
    assert.equal(acquired, false);
  });

  test(name('joined child release does not steal the parent lock'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-join-release:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;

    await parent.locks.runInContext(ctxId, async () => {
      // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
      const lease = await parent.locks.acquire(resource);
      const { acquired, released } = await harness.runChild(parent.context, [resource], ctxId, 'join');
      assert.equal(acquired, true);
      assert.equal(released, true);
      const info = await parent.locks.getLockInfo(resource);
      assert.ok(info);
      assert.equal(info.acquiredInThisContext, true);
      await lease.release();
    });
  });

  test(name('waiting child acquires after the parent releases'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-wakeup:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;
    const events: string[] = [];

    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await parent.locks.acquire(resource);
    const child = harness.runChild(parent.context, [resource], ctxId, 'wait', (line) => events.push(line));
    await waitFor(() => events.includes('CHILD_WAITING'));
    await sleep(50);
    await lease.release();
    const result = await child;
    assert.equal(result.acquired, true);
    assert.equal(result.released, true);
  });

  test(name('expired parent does not steal the child lock on late release'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-expiry:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;
    const childCtx = `${ctxId}-other`;
    const events: string[] = [];

    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await parent.locks.acquire(resource, { ttlMs: 50 });
    const child = harness.runChild(parent.context, [resource], ctxId, 'wait-hold', (line) => events.push(line));
    await waitFor(() => events.includes('CHILD_ACQUIRED'));
    const before = await parent.locks.getLockInfo(resource);
    assert.ok(before);
    assert.equal(before.contextId, childCtx);

    await lease.release(); // stale parent lease: must not touch the child
    const after = await parent.locks.getLockInfo(resource);
    assert.ok(after);
    assert.equal(after.contextId, childCtx);

    const result = await child;
    assert.equal(result.acquired, true);
    assert.equal(result.released, true);
  });

  test(name('reverse-order multi-key child waits and then acquires without deadlock'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const a = `xw-multi-a:${randomUUID()}`;
    const b = `xw-multi-b:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;
    const events: string[] = [];

    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await parent.locks.acquire([a, b]);
    const child = harness.runChild(parent.context, [b, a], ctxId, 'wait', (line) => events.push(line));
    await waitFor(() => events.includes('CHILD_WAITING'));
    await sleep(50);
    await lease.release();
    const result = await child;
    assert.equal(result.acquired, true);
    assert.equal(result.released, true);
  });

  test(name('child crash leaves a lock that expires by TTL'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-crash:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;

    const crashed = await harness.runChild(parent.context, [resource], ctxId, 'crash');
    assert.equal(crashed.acquired, true);
    await sleep(200); // child TTL is 100ms
    // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
    const lease = await parent.locks.acquire(resource);
    await lease.release();
  });

  test(name('join is visible in list/getLockInfo and releases only its worker'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-introspect:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;
    const events: string[] = [];

    await parent.locks.runInContext(ctxId, async () => {
      // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
      const lease = await parent.locks.acquire(resource);
      const child = harness.runChild(parent.context, [resource], ctxId, 'join-hold', (line) => events.push(line));
      await waitFor(() => events.includes('CHILD_ACQUIRED'));

      const info = await parent.locks.getLockInfo(resource);
      assert.ok(info);
      assert.equal(info.contextId, ctxId);
      assert.equal(info.workers.length, 2);
      assert.ok(resource in (await parent.locks.getLockInfoAll()));

      const result = await child;
      assert.equal(result.released, true);
      const after = await parent.locks.getLockInfo(resource);
      assert.ok(after);
      assert.equal(after.workers.length, 1);
      assert.ok(info.workers.includes(after.workers[0]!));
      await lease.release();
    });
  });

  test(name('joining does not extend the parent TTL'), async (t) => {
    const parent = await harness.setup();
    t.after(() => parent.close());
    const resource = `xw-join-ttl:${randomUUID()}`;
    const ctxId = `ctx-${randomUUID()}`;

    const lease = await parent.locks.runInContext(ctxId, async () => {
      // eslint-disable-next-line @drlock/require-release -- intentional test violation: exercises raw lease lifecycle
      const lease = await parent.locks.acquire(resource, { ttlMs: 50 });
      const child = await harness.runChild(parent.context, [resource], ctxId, 'join');
      assert.equal(child.acquired, true);
      assert.equal(child.released, true);
      return lease;
    });
    await sleep(100);
    assert.equal(await parent.locks.getLockInfo(resource), null);
    await lease.release();
  });
}
