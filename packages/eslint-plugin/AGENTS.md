# AGENTS.md

Package-specific notes for `@drlock/eslint-plugin`.

## What it is

Companion ESLint plugin for manual `acquire()` usage. It is
plain ESM JavaScript (`src/*.js`) with `// @ts-check` and a hand-written
`src/index.d.ts`; do not add a build step or `dist/`. ESLint must be able to
`import()` the published entry directly.

## Rule

- `require-release` — flags an awaited `acquire()` lease not released directly
  (`.release()`, optional/computed variants) in a `finally` within the same
  function. `await using`, `runLocked()`, and `tryAcquire()` are exempt.

Rules are name-based heuristics because they have no type information. Do not
silently broaden them into ownership-transfer analysis; document false positives
instead.

## Tests

- `test/require-release.test.js` uses ESLint `RuleTester` wired to `node:test`
  (`RuleTester.describe`/`RuleTester.it`).
- `test/plugin.test.js` verifies the exported rules and flat recommended config.
- Add valid cases for each false-positive class before changing detection.

Commands:

```sh
npm test --workspace @drlock/eslint-plugin
npm run typecheck --workspace @drlock/eslint-plugin
```
