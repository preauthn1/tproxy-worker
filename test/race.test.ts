/* SPDX-License-Identifier: GPL-3.0-only */
import { describe, expect, it, vi } from 'vitest';
import { staggeredRace } from '../src/race';
import { DialLimiter } from '../src/dial-limiter';

type Plan = { ms: number; ok: boolean };

function attempts(plan: Plan[], log: string[]) {
  return (index: number, signal: AbortSignal, connected: () => void) => new Promise<string>((resolve, reject) => {
    log.push(`start${index}`);
    const timer = setTimeout(() => {
      if (plan[index]!.ok) { connected(); resolve(`v${index}`); } else reject(new Error(`e${index}`));
    }, plan[index]!.ms);
    signal.addEventListener('abort', () => { clearTimeout(timer); log.push(`abort${index}`); reject(new Error('aborted')); }, { once: true });
  });
}

describe('staggered dial race (RFC 8305 style)', () => {
  it('opens no extra connection when the first endpoint connects within the stagger delay', async () => {
    vi.useFakeTimers();
    try {
      const log: string[] = [];
      const race = staggeredRace(3, attempts([{ ms: 5, ok: true }, { ms: 5, ok: true }, { ms: 5, ok: true }], log), { staggerMs: 50, dispose: vi.fn() });
      await vi.advanceTimersByTimeAsync(5);
      await expect(race).resolves.toMatchObject({ index: 0, started: 1 });
      await vi.advanceTimersByTimeAsync(100);
      expect(log).toEqual(['start0']);
      expect(vi.getTimerCount()).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it('starts the next endpoint after the stagger delay and aborts the slower one', async () => {
    vi.useFakeTimers();
    try {
      const log: string[] = [];
      const race = staggeredRace(2, attempts([{ ms: 400, ok: true }, { ms: 10, ok: true }], log), { staggerMs: 30, dispose: vi.fn() });
      await vi.advanceTimersByTimeAsync(40);
      await expect(race).resolves.toMatchObject({ index: 1, started: 2 });
      expect(log).toEqual(['start0', 'start1', 'abort0']);
      expect(vi.getTimerCount()).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it('replaces a failed attempt at once instead of waiting for the stagger delay', async () => {
    vi.useFakeTimers();
    try {
      const log: string[] = [];
      const race = staggeredRace(2, attempts([{ ms: 5, ok: false }, { ms: 5, ok: true }], log), { staggerMs: 1000, dispose: vi.fn() });
      await vi.advanceTimersByTimeAsync(10);
      await expect(race).resolves.toMatchObject({ index: 1 });
    } finally { vi.useRealTimers(); }
  });

  it('keeps a fallback attempt behind its own stagger while preferred attempts are pending', async () => {
    vi.useFakeTimers();
    try {
      const log: string[] = [];
      const race = staggeredRace(3, attempts([{ ms: 5, ok: false }, { ms: 300, ok: true }, { ms: 5, ok: true }], log), {
        staggerMs: (index) => index < 2 ? 10 : 80, replaceAtOnce: (index) => index < 2, dispose: vi.fn()
      });
      await vi.advanceTimersByTimeAsync(60);
      expect(log).toEqual(['start0', 'start1']);
      await vi.advanceTimersByTimeAsync(40);
      await expect(race).resolves.toMatchObject({ index: 2 });
      expect(log).toEqual(['start0', 'start1', 'start2', 'abort1']);
    } finally { vi.useRealTimers(); }
  });

  it('rejects once every attempt failed', async () => {
    const log: string[] = [];
    await expect(staggeredRace(2, attempts([{ ms: 1, ok: false }, { ms: 1, ok: false }], log), { staggerMs: 1000, dispose: vi.fn() })).rejects.toThrow('e1');
  });

  it('disposes a connection that completes after another attempt won', async () => {
    const dispose = vi.fn();
    const race = await staggeredRace(2, (index) => new Promise<string>((resolve) => setTimeout(() => resolve(`v${index}`), index === 0 ? 30 : 1)), { staggerMs: 1, dispose });
    expect(race.index).toBe(1);
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(dispose).toHaveBeenCalledWith('v0');
  });

  it('takes extra attempts only from free dial slots and releases them', async () => {
    vi.useFakeTimers();
    try {
      const limiter = new DialLimiter(2, 8);
      const held = await limiter.acquire();
      const log: string[] = [];
      const race = staggeredRace(3, attempts([{ ms: 200, ok: true }, { ms: 200, ok: true }, { ms: 5, ok: true }], log), {
        staggerMs: 10, admit: () => limiter.tryAcquire(2), dispose: vi.fn()
      });
      await vi.advanceTimersByTimeAsync(200);
      await race;
      expect(log.filter((entry) => entry.startsWith('start'))).toEqual(['start0', 'start1']);
      expect(limiter.active).toBe(1);
      held();
      expect(limiter.active).toBe(0);
    } finally { vi.useRealTimers(); }
  });

  it('never lets an extra attempt delay a queued first dial', async () => {
    const limiter = new DialLimiter(1, 8);
    const release = await limiter.acquire();
    const queued = limiter.acquire();
    expect(limiter.tryAcquire()).toBeNull();
    release();
    (await queued)();
    expect(limiter.active).toBe(0);
  });

  it('cancels every attempt on an external abort', async () => {
    const controller = new AbortController();
    const log: string[] = [];
    const race = staggeredRace(2, attempts([{ ms: 500, ok: true }, { ms: 500, ok: true }], log), { staggerMs: 5, signal: controller.signal, dispose: vi.fn() });
    await new Promise((resolve) => setTimeout(resolve, 20));
    controller.abort();
    await expect(race).rejects.toThrow(/cancelled/);
    expect(log).toEqual(['start0', 'start1', 'abort0', 'abort1']);
  });
});
