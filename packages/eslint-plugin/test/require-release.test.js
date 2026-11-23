import { describe, it } from 'node:test';
import { RuleTester } from 'eslint';
import rule from '../src/rules/require-release.js';

RuleTester.describe = describe;
RuleTester.it = it;

const tester = new RuleTester({
  languageOptions: {
    ecmaVersion: 'latest',
    sourceType: 'module',
  },
});

tester.run('require-release', rule, {
  valid: [
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } finally {
            await lease.release();
          }
        }
      `,
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } finally {
            await lease?.release();
          }
        }
      `,
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } finally {
            await lease['release']();
          }
        }
      `,
    },
    {
      code: `
        async function run(locks) {
          await using lease = await locks.acquire('k');
          await work();
        }
      `,
    },
    {
      code: `
        async function run(locks) {
          await locks.runLocked('k', () => work());
        }
      `,
    },
    {
      code: `
        async function run(locks) {
          const maybeLease = await locks.tryAcquire('k');
          if (maybeLease) await maybeLease.release();
        }
      `,
    },
    {
      code: `
        async function run(store) {
          const lease = await store.acquire('k');
          await lease.release();
        }
      `,
      options: [{ objectNames: ['locks'] }],
    },
    {
      code: `
        async function run(parent) {
          const lease = await parent.locks.acquire('k');
          try {
            await work();
          } finally {
            await lease.release();
          }
        }
      `,
      options: [{ objectNames: ['locks'] }],
    },
  ],
  invalid: [
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          await lease.release();
        }
      `,
      errors: [{ messageId: 'releaseOutsideFinally' }],
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } finally {
            await cleanup();
          }
        }
      `,
      errors: [{ messageId: 'missingRelease' }],
    },
    {
      code: `
        async function run(locks) {
          await locks.acquire('k');
        }
      `,
      errors: [{ messageId: 'discardedLease' }],
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } catch {
            await lease.release();
          }
        }
      `,
      errors: [{ messageId: 'releaseOutsideFinally' }],
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          try {
            await work();
          } finally {
            const later = async () => lease.release();
          }
        }
      `,
      errors: [{ messageId: 'releaseOutsideFinally' }],
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          return lease;
        }
      `,
      errors: [{ messageId: 'missingRelease' }],
    },
    {
      code: `
        async function run(locks) {
          return await locks.acquire('k');
        }
      `,
      errors: [{ messageId: 'missingRelease' }],
    },
    {
      code: `
        async function run(locks) {
          const lease = await locks.acquire('k');
          await lease.release();
        }
      `,
      options: [{ objectNames: ['locks'] }],
      errors: [{ messageId: 'releaseOutsideFinally' }],
    },
  ],
});
