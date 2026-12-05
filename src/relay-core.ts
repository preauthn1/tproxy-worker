import { TRANSFORM_BACK_ROOM, TRANSFORM_FRONT_ROOM } from './aes-ctr';
import { diag, errorKind } from './diag';
import { FRAME_HEADER_BYTES, FrameType, INITIAL_STREAM_CREDIT, RELAY_DATA_CHUNK, encodeFrame, encodeFrameInPlace, parseClientBatch, windowAmount, windowPayload, type Frame } from './frame';
import { GrainCollector } from './grain';
import { DEFAULT_LIMITS, QUEUE_ITEM_COST, type RelayLimits } from './limits';

export const WINDOW_FLUSH_BYTES = 256 * 1024;
export const WINDOW_FLUSH_DELAY_MS = 20;
const MAX_STREAM_PENDING_BYTES = 8 * 1024 * 1024;
const MAX_STREAM_PENDING_ITEMS = 1024;
const WRITER_WORK_ITEMS = 256;
const DEFAULT_WRITE_TIMEOUT_MS = 30_000;
/**
 * Upload grains: adjacent DATA payloads of one stream are merged with a single copy into a
 * buffer that leaves the cipher room to decrypt it in place. A lone payload shorter than
 * half a chunk is copied so it does not keep the whole carrier message alive; a larger one
 * is passed on as a view of the message without a copy.
 */
const UPLOAD_GRAIN = { frontRoom: TRANSFORM_FRONT_ROOM, backRoom: TRANSFORM_BACK_ROOM, copyBelow: RELAY_DATA_CHUNK / 2 } as const;

function wakeAll(waiters: Array<() => void>): void {
  if (waiters.length === 0) return;
  const pending = waiters.slice();
  waiters.length = 0;
  for (const wake of pending) wake();
}

export interface TelegramConnection {
  write(data: Uint8Array): Promise<void>;
  read(): AsyncIterable<Uint8Array>;
  close(): void;
  /**
   * When set, every view yielded by read() starts at least this many bytes into a
   * buffer that the reader exclusively owns, so a frame header can be written in
   * front of the payload instead of copying it.
   */
  readonly readHeadroom?: number;
}

export interface TelegramConnectorLike {
  open(streamId?: number): TelegramConnection;
  close?(): void;
}

interface StreamState {
  connection: TelegramConnection;
  /** Reused per carrier message; always drained before #apply returns. */
  upload: GrainCollector;
  receiveCredit: number;
  sendCredit: number;
  creditWaiters: Array<() => void>;
  pendingDownlinkBytes: number;
  writes: Array<Uint8Array | undefined>;
  writeHead: number;
  writerRunning: boolean;
  /** Resolves the idle writer pump; a stream has at most one writer. */
  writeWake: (() => void) | undefined;
  /** Epoch ms by which the in-flight backend write must settle; 0 when none is in flight. */
  writeDeadline: number;
  pendingWriteCost: number;
  pendingWriteItems: number;
  pendingWindow: number;
  openedAt: number;
  upBytes: number;
  downBytes: number;
  firstDownMs: number;
  closeReason?: string;
}

export interface RelayCoreOptions {
  limits?: RelayLimits;
  connector: TelegramConnectorLike;
  send(batch: Uint8Array, control?: boolean): void;
  closeCarrier(): void;
  writeTimeoutMs?: number;
  onValidationSnapshotCount?(count: number): void;
}

interface Snapshot {
  receiveCredit: number;
  sendCredit: number;
  pendingWriteCost: number;
  pendingWriteItems: number;
}

export class RelayCore {
  readonly #options: RelayCoreOptions;
  readonly #limits: RelayLimits;
  readonly #streams = new Map<number, StreamState>();
  readonly #closed = new Set<number>();
  readonly #closedOrder: number[] = [];
  #closedStart = 0;
  #pendingBytes = 0;
  #pendingItems = 0;
  #pendingDownlinkBytes = 0;
  readonly #downlinkWaiters: Array<() => void> = [];
  /** Streams that received DATA in the carrier message being applied; reused, emptied after use. */
  readonly #uploadIds: number[] = [];
  #windowTimer: ReturnType<typeof setTimeout> | undefined;
  #writeTimer: ReturnType<typeof setTimeout> | undefined;
  readonly #writeTimeoutMs: number;
  #ended = false;

  constructor(options: RelayCoreOptions) {
    this.#options = options;
    this.#limits = options.limits ?? DEFAULT_LIMITS;
    this.#writeTimeoutMs = options.writeTimeoutMs ?? DEFAULT_WRITE_TIMEOUT_MS;
  }

  get pendingBytes(): number { return this.#pendingBytes; }
  get pendingItems(): number { return this.#pendingItems; }

  async receive(batch: Uint8Array): Promise<void> {
    if (this.#ended) throw new Error('session closed');
    const frames = parseClientBatch(batch);
    const reservation = this.#validateAndReserve(frames);
    this.#pendingBytes += reservation.bytes;
    this.#pendingItems += reservation.items;
    this.#apply(frames, reservation);
  }

  #validateAndReserve(frames: Frame[]): { bytes: number; items: number } {
    const touched = new Map<number, Snapshot | null>();
    const closedInBatch = new Set<number>();
    let bytes = 0;
    let items = 0;
    const streamByteLimit = Math.min(this.#limits.maxPendingBytes, MAX_STREAM_PENDING_BYTES);
    const streamItemLimit = Math.min(this.#limits.maxPendingItems, MAX_STREAM_PENDING_ITEMS);
    for (const frame of frames) {
      if (frame.streamId === 0) continue;
      let previous: Snapshot | undefined;
      if (touched.has(frame.streamId)) previous = touched.get(frame.streamId) ?? undefined;
      else {
        const stream = this.#streams.get(frame.streamId);
        if (stream) {
          previous = {
            receiveCredit: stream.receiveCredit,
            sendCredit: stream.sendCredit,
            pendingWriteCost: stream.pendingWriteCost,
            pendingWriteItems: stream.pendingWriteItems
          };
          touched.set(frame.streamId, previous);
        }
      }
      const closed = this.#closed.has(frame.streamId) || closedInBatch.has(frame.streamId);
      if (frame.type === FrameType.Open) {
        if (previous || closed) throw new Error('stream id reuse');
        touched.set(frame.streamId, {
          receiveCredit: INITIAL_STREAM_CREDIT,
          sendCredit: INITIAL_STREAM_CREDIT,
          pendingWriteCost: 0,
          pendingWriteItems: 0
        });
      } else if (frame.type === FrameType.Data) {
        if (closed) continue;
        if (!previous) throw new Error('DATA for unknown stream');
        if (frame.payload.byteLength > previous.receiveCredit) throw new Error('DATA beyond receive credit');
        const cost = frame.payload.byteLength + QUEUE_ITEM_COST;
        if (previous.pendingWriteCost + cost > streamByteLimit || previous.pendingWriteItems + 1 > streamItemLimit) {
          throw new Error('stream pending queue overflow');
        }
        previous.receiveCredit -= frame.payload.byteLength;
        previous.pendingWriteCost += cost;
        previous.pendingWriteItems++;
        bytes += cost;
        items++;
      } else if (frame.type === FrameType.Window) {
        if (closed) continue;
        if (!previous) throw new Error('WINDOW for unknown stream');
        previous.sendCredit = Math.min(0xffffffff, previous.sendCredit + windowAmount(frame.payload));
      } else if (frame.type === FrameType.Close) {
        if (closed) continue;
        if (!previous) throw new Error('CLOSE for unknown stream');
        touched.set(frame.streamId, null);
        closedInBatch.add(frame.streamId);
      }
    }
    this.#options.onValidationSnapshotCount?.(touched.size);
    if (this.#pendingBytes + bytes > this.#limits.maxPendingBytes || this.#pendingItems + items > this.#limits.maxPendingItems) {
      throw new Error('pending queue overflow');
    }
    return { bytes, items };
  }

  #apply(frames: Frame[], reservation: { bytes: number; items: number }): void {
    let unusedBytes = reservation.bytes;
    let unusedItems = reservation.items;
    const uploadIds = this.#uploadIds;
    try {
      for (const frame of frames) {
        if (frame.streamId === 0) continue;
        if (frame.type === FrameType.Open) {
          if (this.#streams.size >= this.#limits.maxStreams) {
            diag('stream_refused', { stream: frame.streamId, reason: 'max_streams', active: this.#streams.size });
            this.#rememberClosed(frame.streamId);
            this.#sendControl(encodeFrame(FrameType.Close, frame.streamId));
            continue;
          }
          let connection: TelegramConnection;
          try { connection = this.#options.connector.open(frame.streamId); }
          catch (error) {
            diag('stream_refused', { stream: frame.streamId, reason: errorKind(error) });
            this.#rememberClosed(frame.streamId);
            this.#sendControl(encodeFrame(FrameType.Close, frame.streamId));
            continue;
          }
          const stream: StreamState = {
            connection,
            upload: new GrainCollector(RELAY_DATA_CHUNK, UPLOAD_GRAIN),
            receiveCredit: INITIAL_STREAM_CREDIT,
            sendCredit: INITIAL_STREAM_CREDIT,
            creditWaiters: [],
            pendingDownlinkBytes: 0,
            writes: [],
            writeHead: 0,
            writerRunning: false,
            writeWake: undefined,
            writeDeadline: 0,
            pendingWriteCost: 0,
            pendingWriteItems: 0,
            pendingWindow: 0,
            openedAt: Date.now(),
            upBytes: 0,
            downBytes: 0,
            firstDownMs: -1
          };
          diag('stream_open', { stream: frame.streamId, active: this.#streams.size + 1 });
          this.#streams.set(frame.streamId, stream);
          this.#background(this.#pumpBackend(frame.streamId, stream));
        } else if (frame.type === FrameType.Data) {
          const stream = this.#streams.get(frame.streamId);
          if (!stream) continue;
          stream.receiveCredit -= frame.payload.byteLength;
          stream.upBytes += frame.payload.byteLength;
          // The carrier message is exclusively owned, so payloads are queued as views; take()
          // below copies each byte at most once (see UPLOAD_GRAIN).
          if (stream.upload.empty) uploadIds.push(frame.streamId);
          stream.upload.push(frame.payload);
        } else if (frame.type === FrameType.Window) {
          const stream = this.#streams.get(frame.streamId);
          if (stream) {
            const amount = windowAmount(frame.payload);
            stream.sendCredit = Math.min(0xffffffff, stream.sendCredit + amount);
            const acknowledged = Math.min(amount, stream.pendingDownlinkBytes);
            stream.pendingDownlinkBytes -= acknowledged;
            this.#pendingDownlinkBytes -= acknowledged;
            wakeAll(stream.creditWaiters);
            wakeAll(this.#downlinkWaiters);
          }
        } else if (frame.type === FrameType.Close) {
          const stream = this.#streams.get(frame.streamId);
          if (stream) stream.closeReason ??= 'client_close';
          this.#closeStream(frame.streamId, false);
        }
      }
      for (const id of uploadIds) {
        const stream = this.#streams.get(id);
        // A stream closed later in the same message already dropped its accounting.
        if (!stream) continue;
        const collector = stream.upload;
        for (let grain = collector.take(); grain; grain = collector.take()) {
          const cost = grain.byteLength + QUEUE_ITEM_COST;
          stream.pendingWriteCost += cost;
          stream.pendingWriteItems++;
          stream.writes.push(grain);
          unusedBytes -= cost;
          unusedItems--;
        }
        this.#wakeWriter(stream);
        this.#startWriter(id, stream);
      }
    } finally {
      for (const id of uploadIds) this.#streams.get(id)?.upload.clear();
      uploadIds.length = 0;
      this.#releasePending(unusedBytes, unusedItems);
    }
  }

  #startWriter(id: number, stream: StreamState): void {
    if (stream.writerRunning) return;
    stream.writerRunning = true;
    this.#background(this.#runWriter(id, stream));
  }

  #wakeWriter(stream: StreamState): void {
    const wake = stream.writeWake;
    if (!wake) return;
    stream.writeWake = undefined;
    wake();
  }

  async #runWriter(id: number, stream: StreamState): Promise<void> {
    let processed = 0;
    try {
      while (!this.#ended && this.#streams.get(id) === stream) {
        const value = stream.writes[stream.writeHead];
        if (!value) {
          await new Promise<void>((resolve) => { stream.writeWake = resolve; });
          continue;
        }
        // One shared watchdog timer enforces the deadline; no per-write timer or race.
        stream.writeDeadline = Date.now() + this.#writeTimeoutMs;
        if (!this.#writeTimer) this.#armWriteTimer(this.#writeTimeoutMs);
        await stream.connection.write(value);
        stream.writeDeadline = 0;
        if (this.#ended || this.#streams.get(id) !== stream) return;
        stream.writes[stream.writeHead++] = undefined;
        const cost = value.byteLength + QUEUE_ITEM_COST;
        stream.pendingWriteCost -= cost;
        stream.pendingWriteItems--;
        this.#releasePending(cost, 1);
        this.#backendDrained(id, stream, value.byteLength);
        if (stream.writeHead === stream.writes.length) {
          stream.writes = [];
          stream.writeHead = 0;
        } else if (stream.writeHead >= 1024 && stream.writeHead * 2 >= stream.writes.length) {
          stream.writes = stream.writes.slice(stream.writeHead);
          stream.writeHead = 0;
        }
        if (++processed === WRITER_WORK_ITEMS) {
          processed = 0;
          await new Promise<void>((resolve) => setTimeout(resolve, 0));
        }
      }
    } catch (error) {
      stream.closeReason ??= `backend_write: ${errorKind(error)}`;
      this.#closeStream(id, true, stream);
    } finally { stream.writerRunning = false; }
  }

  #armWriteTimer(delayMs: number): void {
    this.#writeTimer = setTimeout(() => {
      this.#writeTimer = undefined;
      if (this.#ended) return;
      const now = Date.now();
      let next = Infinity;
      let expired: Array<[number, StreamState]> | undefined;
      for (const entry of this.#streams) {
        const deadline = entry[1].writeDeadline;
        if (deadline === 0) continue;
        if (deadline <= now) (expired ??= []).push(entry);
        else if (deadline < next) next = deadline;
      }
      if (expired) for (const [id, stream] of expired) {
        stream.closeReason ??= `backend_write: ${errorKind(new Error('Telegram write deadline exceeded'))}`;
        this.#closeStream(id, true, stream);
      }
      if (next !== Infinity && !this.#writeTimer && !this.#ended) this.#armWriteTimer(Math.max(1, next - now));
    }, delayMs);
  }

  #backendDrained(id: number, stream: StreamState, amount: number): void {
    if (this.#streams.get(id) !== stream || amount <= 0) return;
    stream.pendingWindow += amount;
    if (stream.pendingWindow >= WINDOW_FLUSH_BYTES) this.#flushWindow(id, stream);
    else this.#scheduleWindowFlush();
  }

  #scheduleWindowFlush(): void {
    if (this.#windowTimer || this.#ended) return;
    this.#windowTimer = setTimeout(() => {
      this.#windowTimer = undefined;
      for (const [id, stream] of this.#streams) this.#flushWindow(id, stream);
    }, WINDOW_FLUSH_DELAY_MS);
  }

  #flushWindow(id: number, stream: StreamState): void {
    if (this.#ended || this.#streams.get(id) !== stream || stream.pendingWindow === 0) return;
    let remaining = stream.pendingWindow;
    stream.pendingWindow = 0;
    while (remaining > 0) {
      const amount = Math.min(remaining, 0xffffffff);
      stream.receiveCredit += amount;
      this.#sendControl(encodeFrame(FrameType.Window, id, windowPayload(amount)));
      remaining -= amount;
    }
    this.#cancelWindowTimerIfIdle();
  }

  async #pumpBackend(id: number, streamIdentity: StreamState): Promise<void> {
    const connection = streamIdentity.connection;
    const inPlace = (connection.readHeadroom ?? 0) >= FRAME_HEADER_BYTES;
    try {
      for await (const value of connection.read()) {
        if (this.#ended || this.#streams.get(id) !== streamIdentity) return;
        if (streamIdentity.firstDownMs < 0) streamIdentity.firstDownMs = Date.now() - streamIdentity.openedAt;
        streamIdentity.downBytes += value.byteLength;
        let offset = 0;
        while (offset < value.byteLength) {
          let stream = this.#streams.get(id);
          if (stream !== streamIdentity) return;
          while (stream.sendCredit === 0) {
            const current = stream;
            await new Promise<void>((resolve) => current.creditWaiters.push(resolve));
            stream = this.#streams.get(id)!;
            if (stream !== streamIdentity) return;
          }
          while (this.#pendingDownlinkBytes >= this.#limits.maxPendingBytes) {
            await new Promise<void>((resolve) => this.#downlinkWaiters.push(resolve));
            stream = this.#streams.get(id)!;
            if (stream !== streamIdentity) return;
          }
          const length = Math.min(
            RELAY_DATA_CHUNK,
            value.byteLength - offset,
            stream.sendCredit,
            this.#limits.maxPendingBytes - this.#pendingDownlinkBytes
          );
          stream.sendCredit -= length;
          stream.pendingDownlinkBytes += length;
          this.#pendingDownlinkBytes += length;
          // A whole backend read that fits one frame is framed in place; splits are copied.
          const frame = inPlace && offset === 0 && length === value.byteLength && value.byteOffset >= FRAME_HEADER_BYTES
            ? encodeFrameInPlace(FrameType.Data, id, value)
            : encodeFrame(FrameType.Data, id, value.subarray(offset, offset + length));
          this.#options.send(frame, false);
          offset += length;
        }
      }
      streamIdentity.closeReason ??= 'backend_eof';
    } catch (error) {
      streamIdentity.closeReason ??= `backend_read: ${errorKind(error)}`;
    }
    if (!this.#ended && this.#streams.get(id) === streamIdentity) this.#closeStream(id, true, streamIdentity);
  }

  #closeStream(id: number, notify: boolean, expected?: StreamState): void {
    const stream = this.#streams.get(id);
    if (!stream || (expected && stream !== expected)) return;
    this.#streams.delete(id);
    diag('stream_closed', {
      stream: id,
      reason: stream.closeReason ?? (notify ? 'relay_close' : 'aborted'),
      lifeMs: Date.now() - stream.openedAt,
      firstDownMs: stream.firstDownMs,
      up: stream.upBytes,
      down: stream.downBytes,
      stalled: stream.firstDownMs < 0 && stream.upBytes > 0
    });
    this.#pendingDownlinkBytes -= stream.pendingDownlinkBytes;
    this.#releasePending(stream.pendingWriteCost, stream.pendingWriteItems);
    stream.pendingWriteCost = 0;
    stream.pendingWriteItems = 0;
    stream.pendingWindow = 0;
    stream.writes = [];
    stream.writeHead = 0;
    stream.writeDeadline = 0;
    stream.upload.clear();
    this.#wakeWriter(stream);
    this.#rememberClosed(id);
    stream.connection.close();
    wakeAll(stream.creditWaiters);
    wakeAll(this.#downlinkWaiters);
    this.#cancelWindowTimerIfIdle();
    if (notify) this.#sendControl(encodeFrame(FrameType.Close, id));
  }

  #sendControl(frame: Uint8Array): void { this.#options.send(frame, true); }

  #background(task: Promise<void>): void {
    void task;
  }

  #releasePending(bytes: number, items: number): void {
    this.#pendingBytes -= bytes;
    this.#pendingItems -= items;
  }

  #cancelWindowTimerIfIdle(): void {
    if (!this.#windowTimer) return;
    for (const stream of this.#streams.values()) if (stream.pendingWindow !== 0) return;
    clearTimeout(this.#windowTimer);
    this.#windowTimer = undefined;
  }

  #rememberClosed(id: number): void {
    if (this.#closed.has(id)) return;
    if (this.#limits.maxClosedStreamIds === 0) return;
    if (this.#closedOrder.length >= this.#limits.maxClosedStreamIds) {
      this.#closed.delete(this.#closedOrder[this.#closedStart]!);
      this.#closedOrder[this.#closedStart] = id;
      this.#closedStart = (this.#closedStart + 1) % this.#closedOrder.length;
    } else {
      this.#closedOrder.push(id);
    }
    this.#closed.add(id);
  }

  /** Close one backend stream without notifying the carrier (its lane socket is already gone). */
  abortStream(id: number): void { this.#closeStream(id, false); }

  hasStream(id: number): boolean { return this.#streams.has(id); }

  close(): void {
    if (this.#ended) return;
    this.#ended = true;
    if (this.#windowTimer) clearTimeout(this.#windowTimer);
    this.#windowTimer = undefined;
    if (this.#writeTimer) clearTimeout(this.#writeTimer);
    this.#writeTimer = undefined;
    for (const stream of this.#streams.values()) {
      stream.connection.close();
      stream.writeDeadline = 0;
      wakeAll(stream.creditWaiters);
      this.#wakeWriter(stream);
    }
    this.#streams.clear();
    this.#options.connector.close?.();
    this.#pendingBytes = 0;
    this.#pendingItems = 0;
    this.#pendingDownlinkBytes = 0;
    wakeAll(this.#downlinkWaiters);
  }
}
