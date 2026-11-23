import babelParser from '@babel/eslint-parser';
import drlock from '@drlock/eslint-plugin';

export default [
  {
    ignores: ['**/node_modules/**', '**/dist/**'],
  },
  {
    files: ['**/*.{js,ts}'],
    plugins: {
      '@drlock': drlock,
    },
    rules: {
      '@drlock/require-release': [
        'error',
        { objectNames: ['locks', 'lockManager', 'manager'] },
      ],
    },
  },
  {
    files: ['**/*.ts'],
    languageOptions: {
      parser: babelParser,
      parserOptions: {
        ecmaVersion: 'latest',
        sourceType: 'module',
        requireConfigFile: false,
        babelOptions: {
          presets: ['@babel/preset-typescript'],
        },
      },
    },
  },
];
