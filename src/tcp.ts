/*
 * SPDX-License-Identifier: GPL-3.0-only
 * Incorporates adapted GrainTCP BYOB-first read behavior.
 * Modified by preauthn1 on 2026-08-23. See ../THIRD_PARTY_NOTICES.md.
 */
import { connect } from 'cloudflare:sockets';
import { TRANSFORM_BACK_ROOM, TRANSFORM_FRONT_ROOM } from './aes-ctr';
import type { DirectTelegramConnection, TelegramDialer } from './mtproxy';
import { RELAY_DATA_CHUNK } from './frame';
import type { TelegramEndpoint } from './telegram-dc';
import { TransportPacketTracker } from './transport-framing';

/** workerd's BYOB reader extension: resolves once at least `minimum` bytes are in `view` (or at EOF). */
type ReadAtLeast = (minimum: number, view: Uint8Array<ArrayBuffer>) => Promise<ReadableStreamReadResult<Uint8Array<ArrayBuffer>>>;

/** Spare bytes around the 64 KiB read window let the cipher read the view in place. */
const READ_BUFFER_BYTES = TRANSFORM_FRONT_ROOM + RELAY_DATA_CHUNK + TRANSFORM_BACK_ROOM;

class CloudflareTelegramConnection implements DirectTelegramConnection {
  readonly #socket: ReturnType<typeof connect>;
  readonly #writer: WritableStreamDefaultWriter<Uint8Array>;
  readonly #transportTag: number | undefined;
  #closed = false;

  constructor(socket: ReturnType<typeof connect>, transportTag: number | undefined) {
    this.#socket = socket;
    this.#writer = socket.writable.getWriter();
    this.#transportTag = transportTag;
  }

  async write(data: Uint8Array): Promise<void> { await this.#writer.write(data); }

  async *read(): AsyncIterable<Uint8Array> {
    let byob: ReadableStreamBYOBReader | undefined;
    try {
      byob = this.#socket.readable.getReader({ mode: 'byob' });
      const reader = byob;
      const readAtLeast = (reader as unknown as { readAtLeast?: ReadAtLeast }).readAtLeast?.bind(reader);
      // The runtime hands socket data to a read in small pieces (4 KiB in workerd) unless the
      // read asks for more. Each read waits for the rest of the current MTProto packet (or
      // header), which the DC is already sending, so a 64 KiB read costs one transform, one
      // frame and one loop turn instead of sixteen, and a small reply is never held back.
      const packets = new TransportPacketTracker(this.#transportTag);
      let buffer = new ArrayBuffer(READ_BUFFER_BYTES);
      while (!this.#closed) {
        const view = new Uint8Array(buffer, TRANSFORM_FRONT_ROOM, RELAY_DATA_CHUNK);
        const wanted = Math.min(packets.wanted, RELAY_DATA_CHUNK);
        const { done, value } = await (wanted > 1 && readAtLeast ? readAtLeast(wanted, view) : reader.read(view));
        if (done) return;
        // The read transferred the buffer; the next read reuses the one it came back in.
        buffer = value?.buffer instanceof ArrayBuffer && value.buffer.byteLength === READ_BUFFER_BYTES ? value.buffer : new ArrayBuffer(READ_BUFFER_BYTES);
        if (!value?.byteLength) continue;
        packets.consume(value);
        // The view is valid only until the next pull. The sole consumer (MtProxyTerminator)
        // transforms it into a new buffer first; the cipher may read, never write, the
        // spare bytes around it.
        yield value;
      }
    } catch (error) {
      if (byob || this.#closed) throw error;
      const reader = this.#socket.readable.getReader();
      try {
        while (!this.#closed) {
          const { done, value } = await reader.read();
          if (done) return;
          if (value?.byteLength) yield value;
        }
      } finally { reader.releaseLock(); }
    } finally { try { byob?.releaseLock(); } catch { /* already released */ } }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    try { this.#writer.releaseLock(); } catch { /* already released */ }
    try { this.#socket.close(); } catch { /* already closed */ }
  }
}

export class CloudflareTelegramDialer implements TelegramDialer {
  async connect(endpoint: TelegramEndpoint, signal?: AbortSignal, transportTag?: number): Promise<DirectTelegramConnection> {
    const socket = connect(endpoint, { allowHalfOpen: false });
    const abort = () => { try { socket.close(); } catch { /* already closed */ } };
    signal?.addEventListener('abort', abort, { once: true });
    try {
      if (signal?.aborted) throw new Error('dial cancelled');
      await socket.opened;
      if (signal?.aborted) throw new Error('dial cancelled');
    } catch (error) {
      abort();
      throw error;
    } finally { signal?.removeEventListener('abort', abort); }
    return new CloudflareTelegramConnection(socket, transportTag);
  }
}
