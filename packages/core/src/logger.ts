import type { Logger } from './types.ts';

export const noopLogger: Logger = Object.freeze({
  warn() {},
  error() {},
});

export function consoleLogger<F = Record<string, unknown>>(): Logger<F> {
  return {
    warn: (m, f) => console.warn('[drlock]', m, f ?? ''),
    error: (m, f) => console.error('[drlock]', m, f ?? ''),
  };
}
