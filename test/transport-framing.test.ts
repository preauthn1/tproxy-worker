/* SPDX-License-Identifier: GPL-3.0-only */
import { describe, expect, it } from 'vitest';
import { TRANSPORT_ABRIDGED, TRANSPORT_INTERMEDIATE, TRANSPORT_PADDED, TransportPacketTracker } from '../src/transport-framing';

function intermediate(sizes: number[]): { stream: Uint8Array; boundaries: number[] } {
  const parts: number[] = [];
  const boundaries: number[] = [];
  for (const size of sizes) {
    parts.push(size & 0xff, (size >> 8) & 0xff, (size >> 16) & 0xff, (size >>> 24) & 0xff, ...new Array<number>(size).fill(7));
    boundaries.push(parts.length);
  }
  return { stream: Uint8Array.from(parts), boundaries };
}

function walk(tracker: TransportPacketTracker, stream: Uint8Array, boundaries: number[], extra: number): void {
  let offset = 0;
  while (offset < stream.byteLength) {
    const wanted = tracker.wanted;
    const boundary = boundaries.find((value) => value > offset)!;
    expect(offset + wanted).toBeLessThanOrEqual(boundary);
    const take = Math.min(stream.byteLength - offset, wanted + extra);
    tracker.consume(stream.subarray(offset, offset + take));
    offset += take;
  }
}

describe('MTProto transport packet tracking', () => {
  it('never asks for bytes beyond the current intermediate packet', () => {
    for (const tag of [TRANSPORT_INTERMEDIATE, TRANSPORT_PADDED]) {
      for (const extra of [0, 1, 3, 4096]) {
        const { stream, boundaries } = intermediate([4, 508, 131132, 92, 8, 70000]);
        const tracker = new TransportPacketTracker(tag);
        walk(tracker, stream, boundaries, extra);
        expect(tracker.enabled).toBe(true);
        expect(tracker.wanted).toBe(4);
      }
    }
  });

  it('reports the remaining packet bytes after a header', () => {
    const tracker = new TransportPacketTracker(TRANSPORT_INTERMEDIATE);
    tracker.consume(Uint8Array.of(0x00, 0x00, 0x02, 0x00));
    expect(tracker.wanted).toBe(131072);
    tracker.consume(new Uint8Array(1000));
    expect(tracker.wanted).toBe(130072);
  });

  it('treats an intermediate quick ACK token as a standalone 4-byte packet', () => {
    const tracker = new TransportPacketTracker(TRANSPORT_INTERMEDIATE);
    tracker.consume(Uint8Array.of(0x12, 0x34, 0x56, 0x89));
    expect(tracker.wanted).toBe(4);
    expect(tracker.enabled).toBe(true);
  });

  it('follows abridged short, long and quick ACK headers', () => {
    const tracker = new TransportPacketTracker(TRANSPORT_ABRIDGED);
    tracker.consume(Uint8Array.of(0x02));
    expect(tracker.wanted).toBe(8);
    tracker.consume(new Uint8Array(8));
    expect(tracker.wanted).toBe(1);
    tracker.consume(Uint8Array.of(0x7f));
    expect(tracker.wanted).toBe(3);
    tracker.consume(Uint8Array.of(0x00, 0x80, 0x00));
    expect(tracker.wanted).toBe(0x8000 * 4);
    tracker.consume(new Uint8Array(0x8000 * 4));
    tracker.consume(Uint8Array.of(0x91));
    expect(tracker.wanted).toBe(3);
    tracker.consume(Uint8Array.of(1, 2, 3));
    expect(tracker.wanted).toBe(1);
  });

  it('switches itself off on an implausible stream instead of over-asking', () => {
    const unaligned = new TransportPacketTracker(TRANSPORT_INTERMEDIATE);
    unaligned.consume(Uint8Array.of(3, 0, 0, 0));
    expect(unaligned.enabled).toBe(false);
    expect(unaligned.wanted).toBe(1);
    const huge = new TransportPacketTracker(TRANSPORT_PADDED);
    huge.consume(Uint8Array.of(0xff, 0xff, 0xff, 0x7f));
    expect(huge.wanted).toBe(1);
    expect(new TransportPacketTracker(undefined).wanted).toBe(1);
  });
});
