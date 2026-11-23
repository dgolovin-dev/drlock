import assert from 'node:assert/strict';

/** Asserts an acquire result (null means busy). */
export function expectAcquired<T>(result: T | null | undefined): asserts result is T {
  assert.ok(result != null);
}
