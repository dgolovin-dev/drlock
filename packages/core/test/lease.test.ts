import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Lease } from '../src/lease.ts';

function makeLease(sources: AbortSignal[]): Lease {
  return new Lease(async () => {}, Date.now() + 1000, ['k'], {}, sources);
}

test('lease expirySignal aborts when a source lock expires', async () => {
  const source = new AbortController();
  const lease = makeLease([source.signal]);
  assert.equal(lease.expirySignal.aborted, false);
  source.abort();
  assert.equal(lease.expirySignal.aborted, true);
  await lease.release();
});

test('lease release detaches expiry source listeners', async () => {
  const source = new AbortController();
  const lease = makeLease([source.signal]);
  await lease.release();
  source.abort();
  assert.equal(lease.expirySignal.aborted, false);
});
