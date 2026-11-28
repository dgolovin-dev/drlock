# Contributing

Fork the repository, create a focused branch, and open a pull request. Issues are
welcome too, especially with a minimal reproduction.

## Bug reports and fixes

If you found a bug, include a test case that fails before the fix and passes
after it. For concurrency or multi-process issues, describe the sequence and,
where possible, add it to the cross-worker suite instead of only a unit test.

Do not include credentials, customer data, or sensitive logs in an issue or PR.

## Development setup

Requirements: Node.js 22.6+ and npm.

```sh
npm ci
npm run check
```

`npm run check` runs typecheck, ESLint, and all workspace tests. Tests start
embedded Redis and PostgreSQL binaries, so Docker is not required.

Useful commands:

```sh
npm test
npm run lint
npm run typecheck
npm test --workspace @drlock/postgres
npm test --workspace @drlock/eslint-plugin
node --experimental-strip-types --test packages/core/test/lock-manager.test.ts
```

## Code expectations

- Runtime packages use strippable TypeScript and run directly on Node; do not add
  a build step for repository development. npm packaging is a separate decision:
  Node refuses to strip types under `node_modules`.
- ESM only. Relative runtime imports use `.ts`; type-only imports use
  `import type`.
- `@drlock/core` stays dependency-free. Drivers are injected through duck-typed
  interfaces.
- Use `node:test` and `node:assert/strict`.
- Keep comments about invariants, failure modes, and non-obvious trade-offs.
- Update the relevant README, architecture, comparison, operations, or
  troubleshooting page when behavior or limits change.
- Tests that intentionally exercise raw lease lifecycle use a line-level
  `// eslint-disable-next-line @drlock/require-release -- intentional ...`
  comment, not a file-wide disable.

## Pull requests

Keep changes reviewable. Include:

- the problem and the chosen behavior;
- tests for the failure mode, not only the happy path;
- documentation updates for public API or operational changes;
- a note for any breaking change.

By contributing, you agree that your contribution is licensed under the MIT
License in [LICENSE](LICENSE).

## Security

Do not open a public issue for a suspected vulnerability. See
[SECURITY.md](SECURITY.md).
