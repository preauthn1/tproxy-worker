/*
 * SPDX-License-Identifier: GPL-3.0-only
 * Derived from ToiCF/GrainTCP commit 1d22628 (HiinEnkelte).
 * Modified by preauthn1 on 2026-08-23. See ../THIRD_PARTY_NOTICES.md.
 */

export interface GrainOptions {
  /** Spare bytes allocated in front of and after every buffer this collector creates. */
  frontRoom?: number;
  backRoom?: number;
  /** A lone pushed view shorter than this is copied, so it does not keep its whole source buffer alive. */
  copyBelow?: number;
  /**
   * Merge into one isolate-wide scratch buffer instead of a fresh allocation. A merged view
   * is then valid only until the next take() on any reusing collector, so the consumer must
   * finish with it synchronously. WebSocket.send() copies the bytes during the call.
   */
  reuse?: boolean;
}

const MAX_SCRATCH_BYTES = 2 * 1024 * 1024;
let scratch = new Uint8Array(0);

/** A bounded small-chunk collector adapted from GrainTCP's mkK/mkQ grain core. */
export class GrainCollector {
  readonly #capacity: number;
  readonly #front: number;
  readonly #back: number;
  readonly #copyBelow: number;
  readonly #reuse: boolean;
  #queue: Array<Uint8Array | undefined> = [];
  #head = 0;
  #bytes = 0;

  constructor(capacity: number, options: GrainOptions = {}) {
    if (!Number.isInteger(capacity) || capacity <= 0) throw new Error('capacity must be positive');
    this.#capacity = capacity;
    this.#front = options.frontRoom ?? 0;
    this.#back = options.backRoom ?? 0;
    this.#copyBelow = options.copyBelow ?? 0;
    this.#reuse = options.reuse === true && capacity <= MAX_SCRATCH_BYTES;
  }

  get bytes(): number { return this.#bytes; }
  get empty(): boolean { return this.#head === this.#queue.length; }
  get retainedItems(): number { return this.#queue.length; }

  push(value: Uint8Array): void {
    if (value.byteLength === 0) return;
    this.#queue.push(value);
    this.#bytes += value.byteLength;
  }

  /**
   * Returns the next grain: adjacent items merged up to the capacity with one copy, or a
   * single item as is (copied only when it is shorter than `copyBelow`).
   */
  take(): Uint8Array | null {
    const first = this.#queue[this.#head];
    if (!first) return null;
    this.#queue[this.#head++] = undefined;
    this.#bytes -= first.byteLength;
    let total = first.byteLength;
    let count = 0;
    if (total < this.#capacity) {
      while (this.#head + count < this.#queue.length && total + this.#queue[this.#head + count]!.byteLength <= this.#capacity) {
        total += this.#queue[this.#head + count]!.byteLength;
        count++;
      }
    }
    if (count === 0) {
      this.#compact();
      if (first.byteLength >= this.#copyBelow) return first;
      const copy = this.#allocate(first.byteLength);
      copy.set(first);
      return copy;
    }
    const result = this.#allocate(total);
    result.set(first);
    let offset = first.byteLength;
    for (let index = 0; index < count; index++) {
      const value = this.#queue[this.#head]!;
      this.#queue[this.#head++] = undefined;
      result.set(value, offset);
      offset += value.byteLength;
      this.#bytes -= value.byteLength;
    }
    this.#compact();
    return result;
  }

  clear(): void { this.#queue = []; this.#head = 0; this.#bytes = 0; }

  #allocate(size: number): Uint8Array {
    if (this.#reuse) {
      if (scratch.byteLength < size) scratch = new Uint8Array(Math.min(MAX_SCRATCH_BYTES, Math.max(size, scratch.byteLength * 2, 64 * 1024)));
      return scratch.subarray(0, size);
    }
    if (this.#front === 0 && this.#back === 0) return new Uint8Array(size);
    return new Uint8Array(this.#front + size + this.#back).subarray(this.#front, this.#front + size);
  }

  #compact(): void {
    if (this.#head === this.#queue.length) {
      this.#queue = [];
      this.#head = 0;
    } else if (this.#head >= 1024 && this.#head * 2 >= this.#queue.length) {
      this.#queue = this.#queue.slice(this.#head);
      this.#head = 0;
    }
  }
}
