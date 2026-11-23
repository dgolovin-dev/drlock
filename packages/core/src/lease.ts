import { LockReleaseError } from './lock-manager.ts';
import type { ReleaseOnNotOwner } from './types.ts';

export class Lease {
  private readonly releaseFn: (onNotOwner: ReleaseOnNotOwner | undefined, trace: Record<string, unknown>) => Promise<void>;
  private readonly _expiresAt: number;
  private readonly keys: string[];
  private readonly trace: Record<string, unknown>;
  private released = false;

  constructor(
    releaseFn: (onNotOwner: ReleaseOnNotOwner | undefined, trace: Record<string, unknown>) => Promise<void>,
    expiresAt: number,
    keys: string[],
    trace: Record<string, unknown>,
  ) {
    this.releaseFn = releaseFn;
    this._expiresAt = expiresAt;
    this.keys = keys;
    this.trace = trace;
  }

  /**
   * Explicit release; double-release is a no-op unless `onNotOwner` is `'throw'`.
   * @throws {LockReleaseError} with `'throw'` when not the owner.
   */
  async release(onNotOwner?: ReleaseOnNotOwner): Promise<void> {
    if (this.released) {
      if (onNotOwner === 'throw') {
        throw new LockReleaseError(this.keys[0] ?? '', 'notFound', 'Lock already released');
      }
      return;
    }
    this.released = true;
    await this.releaseFn(onNotOwner, this.trace);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.release();
  }

  get remainingMs(): number {
    return Math.max(0, this._expiresAt - Date.now());
  }

  get expiresAt(): number {
    return this._expiresAt;
  }
}
