/* SPDX-License-Identifier: GPL-3.0-only */

type PerAttempt = number | ((index: number) => number);

export interface StaggeredRaceOptions<T> {
  /**
   * Delay before attempt `index` starts while earlier attempts are still connecting
   * (RFC 8305 "Connection Attempt Delay"). A failed attempt is replaced at once instead.
   */
  staggerMs: PerAttempt;
  /** Deadline for attempt `index`; 0 or absent disables it. A timed-out attempt is aborted through its signal. */
  attemptTimeoutMs?: PerAttempt;
  /** Cancels every attempt and rejects the race. */
  signal?: AbortSignal | undefined;
  /**
   * Grants capacity for an attempt started by the stagger timer and returns its release
   * function, or null to retry at the next stagger tick. The first attempt runs in the
   * caller's capacity, and an attempt that replaces a failed one inherits that capacity,
   * so the attempts in flight never exceed what the caller and `admit` allow.
   */
  admit?: (() => (() => void) | null) | undefined;
  /**
   * Whether attempt `index` may replace a failed attempt at once while other attempts are
   * still pending (default true). When false it waits for its stagger delay, or starts at
   * once only when nothing else is pending. Used to keep a less efficient fallback out of
   * the race until the preferred attempts have failed or stalled.
   */
  replaceAtOnce?: ((index: number) => boolean) | undefined;
  /** Releases a value that completed after the race was already decided. */
  dispose(value: T): void;
  /** Observes an attempt that failed while the race was still undecided. */
  onFailure?(index: number, error: unknown, elapsedMs: number): void;
}

export interface StaggeredRaceResult<T> {
  value: T;
  /** Index of the winning attempt. */
  index: number;
  /** Number of attempts that were started. */
  started: number;
  /** Milliseconds from the start of the winning attempt to its completion. */
  elapsedMs: number;
}

/**
 * Starts attempt `index`. `connected()` reports that its transport is established and only
 * a quick local step remains (for example writing a transport marker); no further attempt
 * is staggered in while such an attempt is pending.
 */
export type RaceAttempt<T> = (index: number, signal: AbortSignal, connected: () => void) => Promise<T>;

interface Attempt {
  readonly controller: AbortController;
  release: (() => void) | undefined;
  timer: ReturnType<typeof setTimeout> | undefined;
  done: boolean;
  connected: boolean;
}

function valueFor(option: PerAttempt | undefined, index: number): number {
  if (option === undefined) return 0;
  return typeof option === 'number' ? option : option(index);
}

/**
 * Happy Eyeballs style race (RFC 8305 section 5). Attempt 0 starts at once. While attempts
 * are still connecting, the next one starts after its stagger delay; a failed attempt is
 * replaced at once. The first success wins, every other attempt is aborted, and a value
 * that still arrives later is disposed. When the first attempt connects within the stagger
 * delay, the normal case, nothing else is started.
 *
 * Every timer is cleared when the race is decided.
 */
export function staggeredRace<T>(count: number, start: RaceAttempt<T>, options: StaggeredRaceOptions<T>): Promise<StaggeredRaceResult<T>> {
  return new Promise<StaggeredRaceResult<T>>((resolve, reject) => {
    if (!Number.isInteger(count) || count <= 0) { reject(new Error('nothing to race')); return; }
    const parent = options.signal;
    if (parent?.aborted) { reject(new Error('race cancelled')); return; }
    const attempts: Attempt[] = [];
    let next = 0;
    let running = 0;
    let connectedPending = 0;
    let decided = false;
    let lastError: unknown;
    let stagger: ReturnType<typeof setTimeout> | undefined;

    const releaseCapacity = (attempt: Attempt): void => {
      const release = attempt.release;
      attempt.release = undefined;
      release?.();
    };

    const clearStagger = (): void => {
      if (stagger) clearTimeout(stagger);
      stagger = undefined;
    };

    const decide = (winner: Attempt | undefined): void => {
      decided = true;
      clearStagger();
      parent?.removeEventListener('abort', onAbort);
      for (const attempt of attempts) {
        if (attempt.timer) clearTimeout(attempt.timer);
        attempt.timer = undefined;
        // Only attempts still in flight are cancelled; settled ones have nothing to abort.
        if (attempt !== winner && !attempt.done) attempt.controller.abort();
        releaseCapacity(attempt);
      }
    };

    function onAbort(): void {
      if (decided) return;
      decide(undefined);
      reject(new Error('race cancelled'));
    }

    const dispose = (value: T): void => {
      try { options.dispose(value); } catch { /* disposal is best effort */ }
    };

    const armStagger = (): void => {
      if (decided || next >= count || stagger || connectedPending > 0) return;
      stagger = setTimeout(() => {
        stagger = undefined;
        if (decided || next >= count || connectedPending > 0) return;
        let release: (() => void) | undefined;
        if (options.admit) {
          const granted = options.admit();
          if (!granted) { armStagger(); return; }
          release = granted;
        }
        launch(release);
      }, Math.max(0, valueFor(options.staggerMs, next)));
    };

    const launch = (release: (() => void) | undefined): void => {
      clearStagger();
      const index = next++;
      const attempt: Attempt = { controller: new AbortController(), release, timer: undefined, done: false, connected: false };
      attempts.push(attempt);
      running++;
      const began = Date.now();

      const settle = (): void => {
        attempt.done = true;
        running--;
        if (attempt.connected) { attempt.connected = false; connectedPending--; }
        if (attempt.timer) clearTimeout(attempt.timer);
        attempt.timer = undefined;
      };

      const fail = (error: unknown): void => {
        if (attempt.done) return;
        settle();
        if (decided) { releaseCapacity(attempt); return; }
        lastError = error;
        options.onFailure?.(index, error, Date.now() - began);
        if (next < count && (running === 0 || (options.replaceAtOnce?.(next) ?? true))) {
          // The replacement inherits this attempt's capacity and starts at once.
          const inherited = attempt.release;
          attempt.release = undefined;
          launch(inherited);
          return;
        }
        releaseCapacity(attempt);
        if (next < count) armStagger();
        else if (running === 0) {
          decide(undefined);
          reject(lastError instanceof Error ? lastError : new Error('all attempts failed'));
        }
      };

      const connected = (): void => {
        if (attempt.done || attempt.connected || decided) return;
        attempt.connected = true;
        connectedPending++;
        clearStagger();
      };

      const timeoutMs = valueFor(options.attemptTimeoutMs, index);
      if (timeoutMs > 0) {
        attempt.timer = setTimeout(() => {
          attempt.timer = undefined;
          if (attempt.done) return;
          attempt.controller.abort();
          fail(new Error('dial timeout'));
        }, timeoutMs);
      }

      let pending: Promise<T>;
      try { pending = start(index, attempt.controller.signal, connected); }
      catch (error) { pending = Promise.reject(error); }
      pending.then((value) => {
        if (attempt.done || decided) {
          if (!attempt.done) { settle(); releaseCapacity(attempt); }
          dispose(value);
          return;
        }
        settle();
        decide(attempt);
        resolve({ value, index, started: next, elapsedMs: Date.now() - began });
      }, fail);
      armStagger();
    };

    parent?.addEventListener('abort', onAbort, { once: true });
    launch(undefined);
  });
}
