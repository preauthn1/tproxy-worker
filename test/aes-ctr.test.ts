/* SPDX-License-Identifier: GPL-3.0-only */
import { webcrypto } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { DIRECT_TRANSFORM_BYTES, KEYSTREAM_PREFETCH_BYTES, StreamingAes256Ctr, TRANSFORM_BACK_ROOM, TRANSFORM_FRONT_ROOM, TRANSFORM_MAX_ROOM, transformStats } from '../src/aes-ctr';
import { concatenate } from './obfuscated2-vectors';

async function reference(key: Uint8Array, counter: Uint8Array, input: Uint8Array): Promise<Uint8Array> {
  const imported = await webcrypto.subtle.importKey('raw', key, 'AES-CTR', false, ['encrypt']);
  return new Uint8Array(await webcrypto.subtle.encrypt({ name: 'AES-CTR', counter, length: 128 }, imported, input));
}

describe('StreamingAes256Ctr', () => {
  it('is byte-exact across arbitrary partial-block chunk boundaries', async () => {
    const key = Uint8Array.from({ length: 32 }, (_, index) => index * 3);
    const counter = Uint8Array.from({ length: 16 }, (_, index) => 255 - index * 5);
    const input = Uint8Array.from({ length: 513 }, (_, index) => (index * 17 + 41) & 0xff);
    const expected = await reference(key, counter, input);
    const cipher = await StreamingAes256Ctr.create(key, counter);
    const sizes = [1, 15, 2, 31, 16, 7, 64, 3, 129, 5, 240];
    const output: Uint8Array[] = [];
    let offset = 0;
    for (const size of sizes) {
      const end = Math.min(input.byteLength, offset + size);
      if (end > offset) output.push(await cipher.transform(input.slice(offset, end)));
      offset = end;
    }
    if (offset < input.byteLength) output.push(await cipher.transform(input.slice(offset)));
    expect(concatenate(...output)).toEqual(expected);
  });

  it('does not restart the counter for consecutive sub-16-byte chunks', async () => {
    const key = new Uint8Array(32).fill(0x42);
    const counter = new Uint8Array(16).fill(0x24);
    const cipher = await StreamingAes256Ctr.create(key, counter);
    const output = concatenate(await cipher.transform(new Uint8Array([1])), await cipher.transform(new Uint8Array(15).fill(2)), await cipher.transform(new Uint8Array([3])));
    expect(output).toEqual(await reference(key, counter, concatenate(new Uint8Array([1]), new Uint8Array(15).fill(2), new Uint8Array([3]))));
  });

  it('is byte-exact when small prefetched chunks and large direct chunks interleave', async () => {
    const key = Uint8Array.from({ length: 32 }, (_, index) => (index * 11 + 5) & 0xff);
    // Low counter half is 2^64 - 2, so the stream carries into the high half.
    const counter = new Uint8Array(16).fill(0xff);
    counter.set([1, 2, 3, 4, 5, 6, 7, 8]);
    counter[15] = 0xfe;
    const sizes = [3, DIRECT_TRANSFORM_BYTES, 1, DIRECT_TRANSFORM_BYTES + 5, 15, 64 * 1024, 64 * 1024 + 7, 200, KEYSTREAM_PREFETCH_BYTES + 1, 9, DIRECT_TRANSFORM_BYTES - 1, 16, 4096 * 5];
    const input = Uint8Array.from({ length: sizes.reduce((sum, size) => sum + size, 0) }, (_, index) => (index * 31 + 7) & 0xff);
    const expected = await reference(key, counter, input);
    for (const headroom of [0, 8]) {
      const cipher = await StreamingAes256Ctr.create(key, counter);
      const output: Uint8Array[] = [];
      let offset = 0;
      for (const size of sizes) {
        const chunk = await cipher.transform(input.subarray(offset, offset + size), headroom);
        expect(chunk.byteLength).toBe(size);
        expect(chunk.byteOffset).toBeGreaterThanOrEqual(headroom);
        output.push(chunk.slice());
        offset += size;
      }
      expect(concatenate(...output)).toEqual(expected);
      cipher.close();
    }
  });

  it('does not let a returned buffer alias retained keystream', async () => {
    const key = new Uint8Array(32).fill(9);
    const counter = new Uint8Array(16).fill(1);
    const input = new Uint8Array(DIRECT_TRANSFORM_BYTES + 20).fill(0x5a);
    const expected = await reference(key, counter, input);
    const cipher = await StreamingAes256Ctr.create(key, counter);
    const first = await cipher.transform(input.subarray(0, DIRECT_TRANSFORM_BYTES + 3), 8);
    // The caller owns the whole returned buffer and may overwrite it (frame header, zeroing).
    new Uint8Array(first.buffer).fill(0);
    const second = await cipher.transform(input.subarray(DIRECT_TRANSFORM_BYTES + 3));
    expect(second).toEqual(expected.subarray(DIRECT_TRANSFORM_BYTES + 3));
  });

  it('reads a roomy input in place, never writes it, and leaves no keystream around the output', async () => {
    const key = Uint8Array.from({ length: 32 }, (_, index) => index + 1);
    const counter = new Uint8Array(16).fill(0xfe);
    const sizes = [7, 64 * 1024, 9, 70_000 + 3, DIRECT_TRANSFORM_BYTES + 1];
    const input = Uint8Array.from({ length: sizes.reduce((sum, size) => sum + size, 0) }, (_, index) => (index * 13 + 1) & 0xff);
    const expected = await reference(key, counter, input);
    const cipher = await StreamingAes256Ctr.create(key, counter);
    transformStats.inPlace = 0; transformStats.copied = 0;
    const output: Uint8Array[] = [];
    let offset = 0;
    for (const size of sizes) {
      const buffer = new Uint8Array(TRANSFORM_FRONT_ROOM + size + TRANSFORM_BACK_ROOM).fill(0xa5);
      buffer.set(input.subarray(offset, offset + size), TRANSFORM_FRONT_ROOM);
      const before = buffer.slice();
      const result = await cipher.transform(buffer.subarray(TRANSFORM_FRONT_ROOM, TRANSFORM_FRONT_ROOM + size), 8, TRANSFORM_MAX_ROOM);
      expect(buffer).toEqual(before);
      expect(result.byteOffset).toBeGreaterThanOrEqual(8);
      expect(result.buffer.byteLength - result.byteOffset - size).toBeGreaterThanOrEqual(TRANSFORM_MAX_ROOM);
      const whole = new Uint8Array(result.buffer);
      expect(whole.subarray(0, result.byteOffset).every((value) => value === 0)).toBe(true);
      expect(whole.subarray(result.byteOffset + size).every((value) => value === 0)).toBe(true);
      output.push(result.slice());
      offset += size;
    }
    expect(concatenate(...output)).toEqual(expected);
    expect(transformStats.copied).toBe(0);
    expect(transformStats.inPlace).toBe(3);
  });

  it('rejects use after close', async () => {
    const cipher = await StreamingAes256Ctr.create(new Uint8Array(32), new Uint8Array(16));
    cipher.close();
    await expect(cipher.transform(new Uint8Array(DIRECT_TRANSFORM_BYTES))).rejects.toThrow(/closed/);
    await expect(cipher.transform(new Uint8Array(1))).rejects.toThrow(/closed/);
  });
});
