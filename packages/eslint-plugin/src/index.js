// @ts-check

import requireRelease from './rules/require-release.js';

/**
 * @type {import('eslint').ESLint.Plugin & {
 *   configs: any;
 *   rules: Record<string, import('eslint').Rule.RuleModule>;
 * }}
 */
const plugin = {
  meta: {
    name: '@drlock/eslint-plugin',
    version: '0.0.1',
  },
  rules: {
    'require-release': requireRelease,
  },
  configs: {},
};

plugin.configs.recommended = {
  name: '@drlock/recommended',
  plugins: {
    '@drlock': plugin,
  },
  rules: {
    '@drlock/require-release': 'error',
  },
};

export default plugin;
