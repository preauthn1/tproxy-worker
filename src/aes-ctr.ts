/* SPDX-License-Identifier: GPL-3.0-only */

/** Minimum keystream generated per WebCrypto call; amortizes per-call overhead for small chunks. */
export const KEYSTREAM_PREFETCH_BYTES = 16 * 1024;
/**
 * Inputs at least this large that are not already covered by prefetched keystream are
 * encrypted by WebCrypto directly: one native pass instead of keystream generation
 * plus a JavaScript XOR pass and two extra buffer allocations.
 */
export const DIRECT_TRANSFORM_BYTES = 6 * 1024;

/**
 * Spare bytes a producer leaves in front of and after a view in its own buffer (socket
 * reads, merged upload grains, a transform's own output) so that a later transform of it
 * asking for at most TRANSFORM_MAX_ROOM bytes of headroom and of tailroom reads it in place
 * instead of copying it. A direct transform needs at most 15 + headroom rounded up to a
 * block in front and 15 + tailroom after.
 */
export const TRANSFORM_FRONT_ROOM = 32;
export const TRANSFORM_BACK_ROOM = 32;
export const TRANSFORM_MAX_ROOM = 16;

/** Diagnostic counters for benchmarks and checks: direct transforms by input handling. */
export const transformStats = { inPlace: 0, copied: 0 };

const BLOCK = 16;
const COUNTER_MASK = (1n << 128n) - 1n;
const EMPTY = new Uint8Array();
/** Read-only zero input for keystream generation; never written, so it is shared by every cipher. */
const ZERO_INPUT = new Uint8Array(KEYSTREAM_PREFETCH_BYTES + BLOCK);

/**
 * Streaming AES-256-CTR with an explicit 128-bit counter and byte position.
 * The counter block for any stream position is derived from the initial counter
 * and the position, so calls of any size are byte-identical to one call.
 *
 * Small inputs are XORed against keystream generated ahead in at least
 * KEYSTREAM_PREFETCH_BYTES, so a stream of small MTProto packets costs one
 * WebCrypto round trip per prefetch window instead of one per packet. Large
 * inputs are handed to WebCrypto directly, extended to block boundaries. When the
 * input's own buffer holds the bytes just before and after the view (a socket read
 * buffer with slack, a frame inside a carrier message, a grain allocated with slack)
 * those neighbor bytes are encrypted along with it instead of copying the input
 * into a padded buffer; they are only read, never written. The neighbors' output
 * is discarded in front, and XORed back into keystream at the end, which is kept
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
    // importKey copies the key bytes; the caller zeroizes its own buffer.
    const imported = await crypto.subtle.importKey('raw', key as Uint8Array<ArrayBuffer>, 'AES-CTR', false, ['encrypt']);
    const view = new DataView(counter.buffer, counter.byteOffset, BLOCK);
    return new StreamingAes256Ctr(imported, (view.getBigUint64(0) << 64n) | view.getBigUint64(8));
  }

  /**
   * Transforms `input` and advances the stream. With `headroom`, the returned view
   * starts at least that many bytes into its buffer and the caller owns those
   * leading bytes (used to prepend a frame header without copying the payload).
   * With `tailroom`, the returned view also has at least that many bytes after it in its
   * buffer, so it can itself be transformed again without a copy.
   */
  async transform(input: Uint8Array, headroom = 0, tailroom = 0): Promise<Uint8Array> {
    if (this.#closed) throw new Error('AES-CTR state is closed');
    const length = input.byteLength;
    if (length >= DIRECT_TRANSFORM_BYTES && !this.#cached(length)) return this.#direct(input, headroom, tailroom);
    const output = headroom || tailroom ? new Uint8Array(headroom + length + tailroom).subarray(headroom, headroom + length) : new Uint8Array(length);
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

  async #direct(input: Uint8Array, headroom: number, tailroom: number): Promise<Uint8Array> {
    const length = input.byteLength;
    const position = this.#position;
    const lead = position % BLOCK;
    // Whole extra blocks in front of the stream position provide the requested headroom.
    const extraBlocks = headroom > lead ? Math.ceil((headroom - lead) / BLOCK) : 0;
    const prefix = lead + extraBlocks * BLOCK;
    const total = prefix + length;
    const paddedLength = Math.ceil((total + tailroom) / BLOCK) * BLOCK;
    const tail = paddedLength - total;
    let source: Uint8Array<ArrayBuffer>;
    let copied = false;
    let tailInput: Uint8Array | undefined;
    const buffer = input.buffer;
    if (buffer instanceof ArrayBuffer && input.byteOffset >= prefix && buffer.byteLength - input.byteOffset - length >= tail) {
      // Zero-copy: encrypt the view together with its neighbors in the same buffer.
      source = new Uint8Array(buffer, input.byteOffset - prefix, paddedLength);
      // Snapshot the few trailing neighbor bytes now; they turn ciphertext back into keystream.
      if (tail) tailInput = source.slice(total);
      transformStats.inPlace++;
    } else {
      source = new Uint8Array(paddedLength);
      source.set(input, prefix);
      copied = true;
      transformStats.copied++;
    }
    const counter = this.#counterAt((position - lead) / BLOCK - extraBlocks);
    // Advance before awaiting so state stays consistent even if a caller races.
    const end = position + length;
    this.#position = end;
    let result: Uint8Array;
    try {
      result = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-CTR', counter, length: 128 }, this.#key, source));
    } finally { if (copied) source.fill(0); }
    if (this.#closed) { result.fill(0); throw new Error('AES-CTR state is closed'); }
    if (this.#position === end) {
      this.#keystream.fill(0);
      if (tail === 0) this.#keystream = EMPTY;
      else {
        // Ciphertext XOR plaintext is keystream; a copied source's padding is zero.
        const keystream = result.slice(total);
        if (tailInput) for (let index = 0; index < tail; index++) keystream[index]! ^= tailInput[index]!;
        this.#keystream = keystream;
      }
      this.#keystreamStart = end;
    }
    // Only the output view leaves this method: the bytes around it are spare room for the
    // caller and must not carry keystream or neighbor plaintext.
    if (prefix) result.fill(0, 0, prefix);
    if (tail) result.fill(0, total);
    return prefix === 0 && tail === 0 ? result : result.subarray(prefix, total);
  }

  async #refill(needed: number): Promise<void> {
    const position = this.#position;
    const lead = position % BLOCK;
    const blocks = Math.ceil(Math.max(needed + lead, KEYSTREAM_PREFETCH_BYTES) / BLOCK);
    const bytes = blocks * BLOCK;
    const keystream = new Uint8Array(await crypto.subtle.encrypt(
      { name: 'AES-CTR', counter: this.#counterAt((position - lead) / BLOCK), length: 128 },
      this.#key,
      bytes <= ZERO_INPUT.byteLength ? ZERO_INPUT.subarray(0, bytes) : new Uint8Array(bytes)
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
