/* SPDX-License-Identifier: GPL-3.0-only */
// Obfuscated2 derivation is based on TelegramMessenger/MTProxy commit
// f36d8af769ffaeac36978d38c2c0f6d1104c2137 (LGPL-2.0-or-later).
import { StreamingAes256Ctr } from './aes-ctr';
import { telegramDcCandidates, type TelegramEndpoint } from './telegram-dc';
import type { DialLimiter } from './dial-limiter';
import { diag, errorKind } from './diag';
import { FRAME_HEADER_BYTES } from './frame';
import { staggeredRace } from './race';

const HEADER_BYTES = 64;
const DEFAULT_HANDSHAKE_TIMEOUT_MS = 30_000;
const DEFAULT_DIAL_TIMEOUT_MS = 5_000;
/**
 * RFC 8305 "Connection Attempt Delay". TCP connects from Workers to Telegram DCs took
 * 80-180 ms at p90 on the test deployment, so the next allowlisted endpoint only joins
 * when the current one is unusually slow, and a failed one is replaced at once.
 */
export const DIAL_STAGGER_MS = 250;
/** Delay before the WSS fallback joins while every TCP attempt is still pending. */
export const WSS_STAGGER_MS = 1_500;
/** A staggered extra attempt takes a session dial slot only while fewer than this many are in use. */
const RACE_SLOT_CEILING = 4;
const VALID_TAGS = new Set([0xeeeeeeee, 0xdddddddd, 0xefefefef]);
const EMPTY = new Uint8Array();
/** Outbound fallback dialer (e.g. Telegram web WSS); receives the validated signed DC and transport tag. */
export type TelegramFallbackDialer = (signedDc: number, tag: number, signal: AbortSignal) => Promise<DirectTelegramConnection>;

export interface MtProxyOptions {
  handshakeTimeoutMs?: number;
  dialTimeoutMs?: number;
  /** Overrides DIAL_STAGGER_MS / WSS_STAGGER_MS (tests). */
  dialStaggerMs?: number;
  wssStaggerMs?: number;
  limiter?: DialLimiter;
  fallback?: TelegramFallbackDialer | undefined;
  /** Skip TCP and use only the fallback dialer. */
  fallbackOnly?: boolean;
  streamId?: number;
}

function transportMarker(tag: number): Uint8Array {
  if (tag === 0xeeeeeeee) return Uint8Array.of(0xee, 0xee, 0xee, 0xee);
  if (tag === 0xdddddddd) return Uint8Array.of(0xdd, 0xdd, 0xdd, 0xdd);
  if (tag === 0xefefefef) return Uint8Array.of(0xef);
  throw new Error('invalid MTProxy transport tag');
}

export interface DirectTelegramConnection {
  write(data: Uint8Array): Promise<void>;
  read(): AsyncIterable<Uint8Array>;
  close(): void;
  /**
   * Set when write() transforms its input again (the WSS fallback re-encrypts it): the
   * terminator then decrypts into a buffer with this much spare room around the output,
   * at most TRANSFORM_MAX_ROOM, so that second transform reads it in place.
   */
  readonly writeRoom?: number;
}

export interface TelegramDialer {
  /**
   * `transportTag` is the MTProto transport the client selected (0xeeeeeeee, 0xdddddddd or
   * 0xefefefef); the connection may use it to follow packet boundaries when reading.
   */
  connect(endpoint: TelegramEndpoint, signal?: AbortSignal, transportTag?: number): Promise<DirectTelegramConnection>;
}

export function normalizeMtProxySecret(secret: Uint8Array): Uint8Array {
  if (secret.byteLength === 16) return secret.slice();
  if (secret.byteLength === 17 && secret[0] === 0xdd) return secret.slice(1);
  throw new Error('MTProxy secret must be 16 bytes, optionally prefixed with dd');
}

export class MtProxyTerminator implements DirectTelegramConnection {
  readonly #secret: Uint8Array;
  readonly #dialer: TelegramDialer;
  readonly #header = new Uint8Array(HEADER_BYTES);
  #headerBytes = 0;
  #inbound: StreamingAes256Ctr | undefined;
  #outbound: StreamingAes256Ctr | undefined;
  #connection: DirectTelegramConnection | undefined;
  #closed = false;
  #readySettled = false;
  readonly #ready: Promise<void>;
  readonly #resolveReady: () => void;
  readonly #rejectReady: (error: Error) => void;
  readonly #handshakeTimer: ReturnType<typeof setTimeout>;
  readonly #options: MtProxyOptions;
  readonly #abort = new AbortController();
  /** read() yields freshly encrypted buffers with room for a relay frame header in front. */
  readonly readHeadroom = FRAME_HEADER_BYTES;

  constructor(secret: Uint8Array, dialer: TelegramDialer, options: MtProxyOptions | number = {}) {
    this.#options = typeof options === 'number' ? { handshakeTimeoutMs: options } : options;
    const handshakeTimeoutMs = this.#options.handshakeTimeoutMs ?? DEFAULT_HANDSHAKE_TIMEOUT_MS;
    this.#secret = normalizeMtProxySecret(secret);
    this.#dialer = dialer;
    let resolveReady!: () => void;
    let rejectReady!: (error: Error) => void;
    this.#ready = new Promise<void>((resolve, reject) => { resolveReady = resolve; rejectReady = reject; });
    // A read may not have attached yet when this fires; mark the promise handled
    // while preserving its rejection for the eventual reader.
    void this.#ready.catch(() => undefined);
    this.#resolveReady = resolveReady;
    this.#rejectReady = rejectReady;
    this.#handshakeTimer = setTimeout(() => {
      const error = new Error('MTProxy handshake deadline exceeded');
      this.#settleReady(error);
      this.close(error);
    }, handshakeTimeoutMs);
  }

  async write(data: Uint8Array): Promise<void> {
    if (this.#closed) throw new Error('MTProxy terminator closed');
    let offset = 0;
    if (this.#headerBytes < HEADER_BYTES) {
      const length = Math.min(HEADER_BYTES - this.#headerBytes, data.byteLength);
      this.#header.set(data.subarray(0, length), this.#headerBytes);
      this.#headerBytes += length;
      offset = length;
      if (this.#headerBytes < HEADER_BYTES) return;
      await this.#initialize();
    }
    if (offset < data.byteLength) {
      const connection = this.#connection!;
      const room = connection.writeRoom ?? 0;
      const clear = await this.#inbound!.transform(data.subarray(offset), room, room);
      try { await connection.write(clear); }
      finally { clear.fill(0); }
    }
  }

  async *read(): AsyncIterable<Uint8Array> {
    await this.#ready;
    if (this.#closed || !this.#connection || !this.#outbound) return;
    for await (const clear of this.#connection.read()) {
      if (this.#closed) return;
      yield await this.#outbound.transform(clear, FRAME_HEADER_BYTES);
    }
  }

  close(error = new Error('MTProxy terminator closed')): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#abort.abort();
    clearTimeout(this.#handshakeTimer);
    this.#settleReady(error);
    this.#connection?.close();
    this.#inbound?.close();
    this.#outbound?.close();
    this.#secret.fill(0);
    this.#header.fill(0);
  }

  async #initialize(): Promise<void> {
    const header = this.#header;
    const secret = this.#secret;
    // Inbound key: SHA-256(header[8..40) || secret), IV header[40..56).
    // Outbound key and IV come from header[8..56) reversed: key source reversed[0..32) is
    // header[55..24], IV reversed[32..48) is header[23..8].
    const inboundMaterial = new Uint8Array(32 + secret.byteLength);
    inboundMaterial.set(header.subarray(8, 40));
    inboundMaterial.set(secret, 32);
    const outboundMaterial = new Uint8Array(32 + secret.byteLength);
    for (let index = 0; index < 32; index++) outboundMaterial[index] = header[55 - index]!;
    outboundMaterial.set(secret, 32);
    const outboundIv = new Uint8Array(16);
    for (let index = 0; index < 16; index++) outboundIv[index] = header[23 - index]!;
    let inboundKey: Uint8Array = EMPTY;
    let outboundKey: Uint8Array = EMPTY;
    let decrypted: Uint8Array = EMPTY;
    try {
      const [inboundDigest, outboundDigest] = await Promise.all([
        crypto.subtle.digest('SHA-256', inboundMaterial),
        crypto.subtle.digest('SHA-256', outboundMaterial)
      ]);
      inboundKey = new Uint8Array(inboundDigest);
      outboundKey = new Uint8Array(outboundDigest);
      const [inbound, outbound] = await Promise.all([
        StreamingAes256Ctr.create(inboundKey, header.subarray(40, 56)),
        StreamingAes256Ctr.create(outboundKey, outboundIv)
      ]);
      this.#inbound = inbound;
      this.#outbound = outbound;
      if (this.#closed) { inbound.close(); outbound.close(); throw new Error('MTProxy terminator closed'); }
      // The small-input path never writes its input, so the header is decrypted without a copy.
      decrypted = await inbound.transform(header);
      const view = new DataView(decrypted.buffer, decrypted.byteOffset, decrypted.byteLength);
      const tag = view.getUint32(56, true);
      if (!VALID_TAGS.has(tag)) throw new Error('invalid MTProxy transport tag');
      const marker = transportMarker(tag);
      const dc = view.getInt16(60, true);
      const candidates = telegramDcCandidates(dc);
      await this.#dial(dc, tag, marker, candidates);
    } catch (error) {
      this.close(error instanceof Error ? error : new Error('MTProxy initialization failed'));
      throw error;
    } finally {
      inboundMaterial.fill(0); outboundMaterial.fill(0); outboundIv.fill(0);
      inboundKey.fill(0); outboundKey.fill(0); decrypted.fill(0);
    }
  }

  /**
   * Races the allowlisted endpoints of the DC in order (RFC 8305 style), then the WSS
   * fallback. Normally the first endpoint connects within the stagger delay and no other
   * connection is opened.
   */
  async #dial(dc: number, tag: number, marker: Uint8Array, candidates: readonly TelegramEndpoint[]): Promise<void> {
    const options = this.#options;
    const tcp = options.fallbackOnly ? [] : candidates;
    const fallback = options.fallback;
    const total = tcp.length + (fallback ? 1 : 0);
    if (total === 0) throw new Error('Telegram DC dial failed');
    const streamId = options.streamId;
    const limiter = options.limiter;
    const dialTimeoutMs = options.dialTimeoutMs ?? DEFAULT_DIAL_TIMEOUT_MS;
    const dialStaggerMs = options.dialStaggerMs ?? DIAL_STAGGER_MS;
    const wssStaggerMs = options.wssStaggerMs ?? WSS_STAGGER_MS;
    const describe = (index: number) => index < tcp.length
      ? { via: 'tcp', ipv6: tcp[index]!.hostname.includes(':') }
      : { via: 'wss' };
    const started = Date.now();
    let release: (() => void) | undefined;
    try {
      if (limiter) {
        const queuedAt = Date.now();
        release = await limiter.acquire(this.#abort.signal);
        const waited = Date.now() - queuedAt;
        if (waited > 50) diag('dial_queued', { stream: streamId, dc, waitMs: waited });
      }
      if (this.#closed) throw new Error('MTProxy terminator closed');
      const result = await staggeredRace<DirectTelegramConnection>(total, async (index, signal, connected) => {
        if (index >= tcp.length) return fallback!(dc, tag, signal);
        const connection = await this.#dialer.connect(tcp[index]!, signal, tag);
        // A losing or timed-out attempt stuck in the marker write is closed, not leaked.
        const abort = () => connection.close();
        signal.addEventListener('abort', abort, { once: true });
        try {
          connected();
          if (signal.aborted) throw new Error('dial cancelled');
          await connection.write(marker);
          if (signal.aborted) throw new Error('dial cancelled');
        } catch (error) {
          connection.close();
          throw error;
        } finally { signal.removeEventListener('abort', abort); }
        return connection;
      }, {
        staggerMs: (index) => index < tcp.length ? dialStaggerMs : wssStaggerMs,
        // The WSS dialer enforces its own per-host deadline.
        attemptTimeoutMs: (index) => index < tcp.length ? dialTimeoutMs : 0,
        signal: this.#abort.signal,
        admit: limiter ? () => limiter.tryAcquire(RACE_SLOT_CEILING) : undefined,
        // A fast TCP failure is replaced by the next TCP endpoint at once; WSS (one more AES
        // pass per byte) joins only when every TCP attempt failed or after its stagger.
        replaceAtOnce: (index) => index < tcp.length,
        dispose: (connection) => connection.close(),
        onFailure: (index, error, ms) => diag('dc_dial_failed', { stream: streamId, dc, ...describe(index), ms, error: errorKind(error) })
      });
      if (this.#closed) { result.value.close(); throw new Error('MTProxy terminator closed'); }
      this.#adopt(result.value);
      diag('dc_connected', { stream: streamId, dc, ...describe(result.index), connectMs: result.elapsedMs, totalMs: Date.now() - started, attempts: result.started });
    } catch (error) {
      if (this.#closed) throw new Error('MTProxy terminator closed');
      throw error instanceof Error ? error : new Error('Telegram DC dial failed');
    } finally { release?.(); }
  }

  #adopt(connection: DirectTelegramConnection): void {
    this.#connection = connection;
    clearTimeout(this.#handshakeTimer);
    this.#settleReady();
  }

  #settleReady(error?: Error): void {
    if (this.#readySettled) return;
    this.#readySettled = true;
    if (error) this.#rejectReady(error);
    else this.#resolveReady();
  }
}

export class TelegramConnector {
  readonly #secret: Uint8Array;
  readonly #dialer: TelegramDialer;
  readonly #options: MtProxyOptions;
  #closed = false;
  constructor(secret: Uint8Array, dialer: TelegramDialer, options: MtProxyOptions = {}) {
    this.#secret = normalizeMtProxySecret(secret);
    this.#dialer = dialer;
    this.#options = options;
  }
  open(streamId?: number): MtProxyTerminator {
    if (this.#closed) throw new Error('Telegram connector closed');
    return new MtProxyTerminator(this.#secret, this.#dialer, streamId === undefined ? this.#options : { ...this.#options, streamId });
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#options.limiter?.close();
    this.#secret.fill(0);
  }
}
