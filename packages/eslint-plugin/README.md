# @drlock/eslint-plugin

ESLint rule for `drlock`'s manual lock API. The plugin is plain ESM JavaScript with
hand-written types, so it runs without a build step.

Published as `@drlock/eslint-plugin`; the repository consumes it through the npm
workspace.

## Install

```sh
npm install --save-dev eslint @drlock/eslint-plugin
```

## Flat config

```js
import drlock from '@drlock/eslint-plugin';

export default [drlock.configs.recommended];
```

Or enable rules individually:

```js
import drlock from '@drlock/eslint-plugin';

export default [
  {
    plugins: { '@drlock': drlock },
    rules: {
      '@drlock/require-release': 'error',
    },
  },
];
```

TypeScript projects still need their own `@typescript-eslint/parser`; these rules
are parser-agnostic.

## Rules

### `@drlock/require-release`

Reports an awaited `acquire()` whose lease is not released directly in a
`finally` block:

```js
const lease = await locks.acquire('k');
try {
  await work();
} finally {
  await lease.release();
}
```

Safe forms:

- `await using lease = await locks.acquire('k')`;
- `runLocked()`;
- `tryAcquire()`, which is not checked.

The check is name-based (`acquire`, `release`) because rules do not have type
information. It tracks `const`/`let`/`var` declarators, not later assignments.
Releasing through a helper (`releaseLease(lease)`) or returning a lease is
reported; use `runLocked()` or a justified disable when ownership is transferred.

If code also calls raw `LockStore.acquire()`, restrict the rule to manager-like
receivers:

```js
'@drlock/require-release': [
  'error',
  { objectNames: ['locks', 'lockManager', 'manager'] },
],
```

`objectNames` matches an identifier or the last property of a member receiver
(e.g. `locks`, `parent.locks`). Bare `acquire(...)` calls are ignored when the
option is set.

## Development

```sh
npm test --workspace @drlock/eslint-plugin
npm run typecheck --workspace @drlock/eslint-plugin
```

Tests use ESLint `RuleTester` plus a plugin-config smoke test.
