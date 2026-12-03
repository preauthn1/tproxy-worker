/* SPDX-License-Identifier: GPL-3.0-only */

/** Minimum keystream generated per WebCrypto call; amortizes per-call overhead for small chunks. */
export const KEYSTREAM_PREFETCH_BYTES = 16 * 1024;
/**
 * Inputs at least this large that are not already covered by prefetched keystream are
 * encrypted by WebCrypto directly: one native pass instead of keystream generation
 * plus a JavaScript XOR pass and two extra buffer allocations.
 */
export const DIRECT_TRANSFORM_BYTES = 6 * 1024;

const BLOCK = 16;
const COUNTER_MASK = (1n << 128n) - 1n;
const EMPTY = new Uint8Array();

/**
 * Streaming AES-256-CTR with an explicit 128-bit counter and byte position.
 * The counter block for any stream position is derived from the initial counter
 * and the position, so calls of any size are byte-identical to one call.
 *
 * Small inputs are XORed against keystream generated ahead in at least
 * KEYSTREAM_PREFETCH_BYTES, so a stream of small MTProto packets costs one
 * WebCrypto round trip per prefetch window instead of one per packet. Large
 * inputs are handed to WebCrypto directly, zero-padded to block boundaries; the
 * padding's ciphertext is the unused keystream of the final block and is kept
 * for the next call. Neither path changes any output byte.
 */
export class StreamingAes256Ctr {
  readonly #key: CryptoKey;
  readonly #initial: bigint;
  /** Bytes transformed so far. */
  #position = 0;
  /** Cached keystream for stream positions [#keystreamStart, #keystreamStart + #keystream.byteLength). */
  #keystream: Uint8Array = EMPTY;
  #keystreamStart = 0;
  #closed = false;

  private constructor(key: CryptoKey, initial: bigint) {
    this.#key = key;
    this.#initial = initial;
  }

  static async create(key: Uint8Array, counter: Uint8Array): Promise<StreamingAes256Ctr> {
    if (key.byteLength !== 32) throw new Error('AES-256 key must be 32 bytes');
    if (counter.byteLength !== 16) throw new Error('AES-CTR counter must be 16 bytes');
    const temporary = key.slice();
    try {
      const imported = await crypto.subtle.importKey('raw', temporary, 'AES-CTR', false, ['encrypt']);
      const view = new DataView(counter.buffer, counter.byteOffset, BLOCK);
      return new StreamingAes256Ctr(imported, (view.getBigUint64(0) << 64n) | view.getBigUint64(8));
    } finally { temporary.fill(0); }
  }

  /**
   * Transforms `input` and advances the stream. With `headroom`, the returned view
   * starts at least that many bytes into its buffer and the caller owns those
   * leading bytes (used to prepend a frame header without copying the payload).
   */
  async transform(input: Uint8Array, headroom = 0): Promise<Uint8Array> {
    if (this.#closed) throw new Error('AES-CTR state is closed');
    const length = input.byteLength;
    if (length >= DIRECT_TRANSFORM_BYTES && !this.#cached(length)) return this.#direct(input, headroom);
    const output = headroom ? new Uint8Array(headroom + length).subarray(headroom) : new Uint8Array(length);
    let offset = 0;
    while (offset < length) {
      if (!this.#cached(1)) {
        await this.#refill(length - offset);
        if (this.#closed) throw new Error('AES-CTR state is closed');
      }
      const streamOffset = this.#position - this.#keystreamStart;
      const count = Math.min(length - offset, this.#keystream.byteLength - streamOffset);
      xorInto(output, offset, input, offset, this.#keystream, streamOffset, count);
      this.#position += count;
      offset += count;
    }
    return output;
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#keystream.fill(0);
    this.#keystream = EMPTY;
  }

  /** True when cached keystream covers the next `bytes` stream positions. */
  #cached(bytes: number): boolean {
    const offset = this.#position - this.#keystreamStart;
    return offset >= 0 && offset + bytes <= this.#keystream.byteLength;
  }

  #counterAt(block: number): Uint8Array<ArrayBuffer> {
    const value = (this.#initial + BigInt(block)) & COUNTER_MASK;
    const counter = new Uint8Array(BLOCK);
    const view = new DataView(counter.buffer);
    view.setBigUint64(0, value >> 64n);
    view.setBigUint64(8, value & 0xffffffffffffffffn);
    return counter;
  }

  async #direct(input: Uint8Array, headroom: number): Promise<Uint8Array> {
    const length = input.byteLength;
    const position = this.#position;
    const lead = position % BLOCK;
    // Whole extra blocks in front of the stream position provide the requested headroom.
    const extraBlocks = headroom > lead ? Math.ceil((headroom - lead) / BLOCK) : 0;
    const prefix = lead + extraBlocks * BLOCK;
    const total = prefix + length;
    const paddedLength = Math.ceil(total / BLOCK) * BLOCK;
    let source = input;
    if (paddedLength !== length) {
      source = new Uint8Array(paddedLength);
      source.set(input, prefix);
    }
    const counter = this.#counterAt((position - lead) / BLOCK - extraBlocks);
    // Advance before awaiting so state stays consistent even if a caller races.
    const end = position + length;
    this.#position = end;
    let result: Uint8Array;
    try {
      result = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-CTR', counter, length: 128 }, this.#key, source as Uint8Array<ArrayBuffer>));
    } finally { if (source !== input) source.fill(0); }
    if (this.#closed) { result.fill(0); throw new Error('AES-CTR state is closed'); }
    if (this.#position === end) {
      // Zero padding encrypts to the rest of the final block's keystream.
      this.#keystream.fill(0);
      this.#keystream = total === paddedLength ? EMPTY : result.slice(total);
      this.#keystreamStart = end;
    }
    return total === length && paddedLength === length ? result : result.subarray(prefix, total);
  }

  async #refill(needed: number): Promise<void> {
    const position = this.#position;
    const lead = position % BLOCK;
    const blocks = Math.ceil(Math.max(needed + lead, KEYSTREAM_PREFETCH_BYTES) / BLOCK);
    const keystream = new Uint8Array(await crypto.subtle.encrypt(
      { name: 'AES-CTR', counter: this.#counterAt((position - lead) / BLOCK), length: 128 },
      this.#key,
      new Uint8Array(blocks * BLOCK)
    ));
    this.#keystream.fill(0);
    this.#keystream = keystream;
    this.#keystreamStart = position - lead;
  }
}

function xorInto(
  output: Uint8Array, outputOffset: number,
  input: Uint8Array, inputOffset: number,
  stream: Uint8Array, streamOffset: number,
  length: number
): void {
  let index = 0;
  const outAddress = output.byteOffset + outputOffset;
  const inAddress = input.byteOffset + inputOffset;
  const streamAddress = stream.byteOffset + streamOffset;
  // Word-wise XOR when all three views share 4-byte alignment.
  if (length >= 64 && (outAddress & 3) === 0 && (inAddress & 3) === 0 && (streamAddress & 3) === 0) {
    const words = length >>> 2;
    const out32 = new Uint32Array(output.buffer, outAddress, words);
    const in32 = new Uint32Array(input.buffer, inAddress, words);
    const ks32 = new Uint32Array(stream.buffer, streamAddress, words);
    for (let word = 0; word < words; word++) out32[word] = in32[word]! ^ ks32[word]!;
    index = words << 2;
  }
  for (; index < length; index++) {
    output[outputOffset + index] = input[inputOffset + index]! ^ stream[streamOffset + index]!;
  }
}
