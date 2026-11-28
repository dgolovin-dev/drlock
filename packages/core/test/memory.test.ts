import { test } from 'node:test';
import assert from 'node:assert/strict';
import { MemoryStore } from '../src/memory.ts';
import { expectAcquired } from './helpers.ts';

test('acquire/release basics', async () => {
  const s = new MemoryStore();
  const [r1] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r1);
  assert.deepEqual(r1.workers, ['worker']);

  const acquired = await s.getState('k');
  assert.ok(acquired);
  assert.equal(acquired.contextId, 'context');

  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel, 'ok');

  const free = await s.getState('k');
  assert.equal(free, null);
});

test('acquire by the same worker is idempotent', async () => {
  const s = new MemoryStore();
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  const [r2] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'worker', ttlMs: 1000 });
  expectAcquired(r2);
  assert.equal(r2.isNew, false);
  assert.deepEqual(r2.workers, ['worker']);

  const [rel1] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel1, 'ok');
  assert.equal(await s.getState('k'), null);
  const [rel2] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'worker' });
  assert.equal(rel2, 'notFound');
});

test('release by a different worker is notOwner', async () => {
  const s = new MemoryStore();
  await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  const [wrong] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h2' });
  assert.equal(wrong, 'notOwner');
  assert.deepEqual((await s.getState('k'))!.workers, ['h1']);
  const [ok] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(ok, 'ok');
});

test('different context is denied', async () => {
  const s = new MemoryStore();
  await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1000 });
  const [r] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 });
  assert.equal(r, null);
});

test('join: same context across processes (workers) is reentrant', async () => {
  const s = new MemoryStore();
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processA', ttlMs: 1000 });
  expectAcquired(a);
  const [b] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'processB', ttlMs: 5000 }); // join with a different TTL
  expectAcquired(b);
  assert.equal(b.ttlMs, a.ttlMs); // keeps the parent's initial TTL

  const [relA] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processA' });
  assert.equal(relA, 'ok');
  const [relB] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'processB' });
  assert.equal(relB, 'ok');
});

test('stale release after expiry is notOwner', async () => {
  const s = new MemoryStore();
  const [c] = await s.acquire({ keys: ['k'], contextId: 'contextA', workerId: 'h1', ttlMs: 1 }); // expires almost immediately
  expectAcquired(c);
  await new Promise((r) => setTimeout(r, 5));
  const [d] = await s.acquire({ keys: ['k'], contextId: 'contextB', workerId: 'h2', ttlMs: 1000 }); // re-acquired after expiry
  expectAcquired(d);

  const [rel] = await s.release({ keys: ['k'], contextId: 'contextA', workerId: 'h1' });
  assert.equal(rel, 'notOwner');
});

test('subscribe resolves on release', async () => {
  const s = new MemoryStore();
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  const [a] = await s.acquire({ keys: ['k'], contextId: 'context', workerId: 'h1', ttlMs: 1000 });
  expectAcquired(a);
  const [rel] = await s.release({ keys: ['k'], contextId: 'context', workerId: 'h1' });
  assert.equal(rel, 'ok');
  await awakePromise;
});

test('subscribe resolves on abort', async () => {
  const s = new MemoryStore();
  const ac = new AbortController();
  const { awakePromise } = await s.subscribe('k', ac.signal);
  ac.abort();
  await awakePromise;
});

test('list returns only currently acquired keys', async () => {
  const s = new MemoryStore();
  const [a] = await s.acquire({ keys: ['k1'], contextId: 'c1', workerId: 'w1', ttlMs: 1000 });
  expectAcquired(a);
  await s.acquire({ keys: ['k2'], contextId: 'c2', workerId: 'w2', ttlMs: 1000 });
  assert.deepEqual((await s.list()).sort(), ['k1', 'k2']);

  await s.release({ keys: ['k1'], contextId: 'c1', workerId: 'w1' });
  assert.deepEqual(await s.list(), ['k2']);
});

test('batch acquire/release handles multiple keys at once', async () => {
  const s = new MemoryStore();
  const [a, b] = await s.acquire({ keys: ['a', 'b'], contextId: 'context', workerId: 'w', ttlMs: 1000 });
  expectAcquired(a);
  expectAcquired(b);
  assert.deepEqual((await s.list()).sort(), ['a', 'b']);

  const [ra, rb] = await s.release({ keys: ['a', 'b'], contextId: 'context', workerId: 'w' });
  assert.equal(ra, 'ok');
  assert.equal(rb, 'ok');
  assert.deepEqual(await s.list(), []);
});


