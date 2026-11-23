import assert from 'node:assert/strict';
import { test } from 'node:test';
import plugin from '../src/index.js';

test('exports rules and a flat recommended config', () => {
  assert.ok(plugin.rules['require-release']);
  assert.equal(plugin.configs.recommended.plugins['@drlock'], plugin);
  assert.equal(
    plugin.configs.recommended.rules['@drlock/require-release'],
    'error',
  );
});
