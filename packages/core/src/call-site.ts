import { dirname } from 'node:path';
import type { CallSite } from './types.ts';

// Skip library-internal frames.
const SRC_DIR = dirname(import.meta.filename);

/**
 * User call site. Call synchronously at the API entry; after an async boundary
 * the user frame is gone.
 */
export function captureCallSite(): CallSite {
  return captureStack()[0] ?? { file: '<unknown>', line: 0, column: 0 };
}

/** User stack frames (library internals skipped). */
export function captureStack(): CallSite[] {
  const stack = new Error().stack ?? '';
  const frames: CallSite[] = [];
  for (const line of stack.split('\n')) {
    const parsed = parseLine(line);
    if (!parsed) continue;
    if (parsed.file.startsWith(SRC_DIR)) continue;
    frames.push(parsed);
  }
  return frames;
}

/** Default trace: stack plus its top frame. */
export function defaultCaptureTrace(): Record<string, unknown> {
  const stack = captureStack();
  return { callSite: stack[0] ?? { file: '<unknown>', line: 0, column: 0 }, stack };
}

function parseLine(line: string): CallSite | undefined {
  const trimmed = line.trim();
  // at fnName (/path/file.ts:12:34)
  let m = /^at (.+) \((.+):(\d+):(\d+)\)$/.exec(trimmed);
  if (m) return { functionName: m[1], file: stripScheme(m[2]!), line: Number(m[3]), column: Number(m[4]) };
  // at /path/file.ts:12:34
  m = /^at (.+):(\d+):(\d+)$/.exec(trimmed);
  if (m) return { file: stripScheme(m[1]!), line: Number(m[2]), column: Number(m[3]) };
  return undefined;
}

function stripScheme(file: string): string {
  return file.startsWith('file://') ? file.slice('file://'.length) : file;
}
