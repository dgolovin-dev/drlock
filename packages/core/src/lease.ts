import { LockReleaseError } from './lock-manager.ts';
import type { ReleaseOnNotOwner } from './types.ts';

export class Lease {
  private readonly releaseFn: (onNotOwner: ReleaseOnNotOwner | undefined, trace: Record<string, unknown>) => Promise<void>;
  private readonly onAlreadyReleased: (keys: string[], trace: Record<string, unknown>) => void;
  private readonly expirySources: AbortSignal[];
  private readonly expiryController = new AbortController();
  private readonly _expiresAt: number;
  private readonly keys: string[];
  private readonly trace: Record<string, unknown>;
  private released = false;

  /** Aborts when this lease expires before release. */
  readonly expirySignal: AbortSignal;

  constructor(
    releaseFn: (onNotOwner: ReleaseOnNotOwner | undefined, trace: Record<string, unknown>) => Promise<void>,
    expiresAt: number,
    keys: string[],
    trace: Record<string, unknown>,
    expirySources: AbortSignal[],
    onAlreadyReleased: (keys: string[], trace: Record<string, unknown>) => void = () => {},
  ) {
    this.releaseFn = releaseFn;
    this._expiresAt = expiresAt;
    this.keys = keys;
    this.trace = trace;
    this.expirySources = expirySources;
    this.expirySignal = this.expiryController.signal;
    this.onAlreadyReleased = onAlreadyReleased;

    for (const signal of expirySources) {
      signal.addEventListener('abort', this.onExpiry, { once: true });
    }
    if (expirySources.some((signal) => signal.aborted)) this.onExpiry();
  }

  private readonly onExpiry = (): void => {
    this.detachExpiryListeners();
    this.expiryController.abort();
  };

  private detachExpiryListeners(): void {
    for (const signal of this.expirySources) {
      signal.removeEventListener('abort', this.onExpiry);
    }
  }

  /**
   * Explicit release. A second release warns by default, throws with `'throw'`,
   * and is silent with `'ignore'`.
   * @throws {LockReleaseError} with `'throw'` when not the owner.
   */
  async release(onNotOwner?: ReleaseOnNotOwner): Promise<void> {
    if (this.released) {
      if (onNotOwner === 'throw') {
        throw new LockReleaseError(this.keys[0] ?? '', 'notFound', 'Lock already released');
      }
      if (onNotOwner !== 'ignore') this.onAlreadyReleased(this.keys, this.trace);
      return;
    }
    this.released = true;
    try {
      await this.releaseFn(onNotOwner, this.trace);
    } finally {
      this.detachExpiryListeners();
    }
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
