/* SPDX-License-Identifier: GPL-3.0-only */
// MTProto transport framing as sent by a Telegram DC (core.telegram.org/mtproto/mtproto-transports,
// tdlib td/mtproto/TcpTransport.cpp): abridged, intermediate and padded intermediate.

export const TRANSPORT_ABRIDGED = 0xefefefef;
export const TRANSPORT_INTERMEDIATE = 0xeeeeeeee;
export const TRANSPORT_PADDED = 0xdddddddd;

/** A length beyond this means the tracker lost sync; it then stops asking for more than one byte. */
const MAX_PACKET_BYTES = 32 * 1024 * 1024;

/**
 * Follows the packet boundaries of the plaintext a DC sends on a direct TCP connection, so the
 * reader knows how many bytes are certain to follow: the rest of the current header or packet.
 * A socket read may then wait for that many bytes (ReadableStreamBYOBReader readAtLeast) instead
 * of returning every small chunk the runtime delivers, without ever waiting for bytes that are
 * not already on their way.
 *
 * - intermediate / padded: 4-byte little-endian length, then that many bytes. A length with the
 *   top bit set is a standalone 4-byte quick ACK token (tdlib IntermediateTransport).
 * - abridged: one byte length/4 below 0x7f; 0x7f followed by a 3-byte little-endian length/4; a
 *   first byte with the top bit set starts a standalone 4-byte quick ACK token.
 *
 * Anything implausible (a packet above MAX_PACKET_BYTES, an intermediate length that is not a
 * multiple of 4) switches the tracker off for the connection: `wanted` is then always 1, the
 * behavior without it.
 */
export class TransportPacketTracker {
  readonly #tag: number;
  #enabled: boolean;
  #headerHave = 0;
  #headerNeed: number;
  #first = 0;
  #value = 0;
  #remaining = 0;

  constructor(tag: number | undefined) {
    this.#tag = tag ?? 0;
    this.#enabled = tag === TRANSPORT_ABRIDGED || tag === TRANSPORT_INTERMEDIATE || tag === TRANSPORT_PADDED;
    this.#headerNeed = this.#headerSize();
  }

  get enabled(): boolean { return this.#enabled; }

  /** Bytes certain to follow on the stream: at least 1. */
  get wanted(): number {
    if (!this.#enabled) return 1;
    return this.#remaining > 0 ? this.#remaining : this.#headerNeed - this.#headerHave;
  }

  /** Advances over bytes received from the DC, in stream order. */
  consume(bytes: Uint8Array): void {
    if (!this.#enabled) return;
    const length = bytes.byteLength;
    let offset = 0;
    while (offset < length) {
      if (this.#remaining > 0) {
        const take = Math.min(this.#remaining, length - offset);
        this.#remaining -= take;
        offset += take;
        continue;
      }
      const byte = bytes[offset++]!;
      if (this.#tag === TRANSPORT_ABRIDGED) {
        if (this.#headerHave === 0) {
          if (byte < 0x7f) { this.#remaining = byte * 4; continue; }
          // 0x7f: 3-byte length follows. Top bit set: rest of a 4-byte quick ACK token.
          this.#first = byte;
          this.#value = 0;
          this.#headerHave = 1;
          this.#headerNeed = 4;
          continue;
        }
        this.#value += byte * 2 ** (8 * (this.#headerHave - 1));
      } else {
        this.#value += byte * 2 ** (8 * this.#headerHave);
      }
      if (++this.#headerHave < this.#headerNeed) continue;
      let size: number;
      if (this.#tag === TRANSPORT_ABRIDGED) size = this.#first === 0x7f ? this.#value * 4 : 0;
      else if (this.#value >= 0x80000000) size = 0;
      else {
        size = this.#value;
        if (this.#tag === TRANSPORT_INTERMEDIATE && size % 4 !== 0) { this.#enabled = false; return; }
      }
      if (size > MAX_PACKET_BYTES) { this.#enabled = false; return; }
      this.#headerHave = 0;
      this.#value = 0;
      this.#headerNeed = this.#headerSize();
      this.#remaining = size;
    }
  }

  #headerSize(): number { return this.#tag === TRANSPORT_ABRIDGED ? 1 : 4; }
}
