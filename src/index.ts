import { bridgeResponse } from './bridge';
import { cachedCapability, decodeSecret, validToken } from './capability';
import { FrameType, encodeFrame, parseHello } from './frame';
import { DEFAULT_LIMITS } from './limits';
import { publicResponse } from './public-site';
import { RelayCore, type TelegramConnectorLike } from './relay-core';
import { TelegramConnector } from './mtproxy';
import { CloudflareTelegramDialer } from './tcp';
import { DialLimiter } from './dial-limiter';
import { dialTelegramWss } from './wss';
import { configureDiagnostics, diag } from './diag';
import { sameOrigin, servedHost } from './hosts';
import { STATELESS_BOOTSTRAP_TTL_MS, STATELESS_SESSION_TTL_MS, mintToken, tokenKey, verifyToken } from './tokens';
import { consumeBootstrap, revokeStatelessSession, statelessLane } from './stateless-lane';
import { DEFAULT_WEBSOCKET_BATCHER_OPTIONS, WebSocketBatcher } from './ws-batcher';
import { IdleLiveness, SerializedInboundQueue, readBoundedBody } from './session-guards';
import { isRegion, regionFor, regionalToken, registryStub, tokenRegion } from './region';
import { LANE_MAX_PENDING_BYTES, LANE_MAX_PENDING_ITEMS, LaneOverflow, LaneRouter, parseLaneProtocol, validateLaneMessage } from './lanes';

import { carrierModeOf, statelessLanes, type CarrierMode } from './carrier';
export { carrierModeOf, statelessLanes, type CarrierMode };

interface BootstrapEntry {
  expiresAt: number;
  carrierMode?: CarrierMode;
  issuanceIp: string;
  used: boolean;
  bodyDigest?: string;
  sessionToken?: string;
}

interface SessionConfig {
  token: string;
  carrierMode?: CarrierMode;
  clientIp: string;
  expiresAt: number;
}

const INTERNAL_AUTH = 'X-Tproxy-Internal-Token';
const INTERNAL_REGION = 'X-Tproxy-Region';
const BOOTSTRAP_TTL_MS = 2 * 60 * 1000;
const SESSION_TTL_MS = 6 * 60 * 60 * 1000;
const CREATE_BODY_LIMIT = 64;
const CREATE_BODY_DEADLINE_MS = 10_000;
const MAX_BOOTSTRAPS = 512;
const BOOTSTRAP_RATE_WINDOW_MS = 60_000;
const BOOTSTRAP_RATE_BURST = 256;
const IDLE_PERIOD_MS = 75_000;
// A lane with no inbound message for this long is treated as a vanished client and closed.
// Telegram clients ping every connection well inside this window; a non-hibernating
// WebSocket bills Durable Object duration for as long as it stays attached.
const DEFAULT_LANE_IDLE_MS = 10 * 60_000;
const LANE_SWEEP_MAX_MS = 60_000;

function laneIdleMs(env: Env): number {
  const raw = env.LANE_IDLE_SECONDS;
  if (raw === undefined || raw.trim() === '') return DEFAULT_LANE_IDLE_MS;
  const seconds = Number(raw);
  return Number.isFinite(seconds) && seconds >= 0 ? Math.min(seconds, 24 * 60 * 60) * 1000 : DEFAULT_LANE_IDLE_MS;
}

type ConnectorFactory = (secret: Uint8Array) => TelegramConnectorLike;
const connectorFactories = new WeakMap<RelaySession, ConnectorFactory>();

/** Internal test seam: the factory is attached to an in-process DO instance, never to a request. */
export function installRelaySessionTestFactory(instance: RelaySession, factory: ConnectorFactory): void {
  connectorFactories.set(instance, factory);
}

function title(env: Env): string { return env.PUBLIC_SITE_TITLE || 'Public Site'; }
function hidden(env: Env): Response { return publicResponse(title(env), 404); }

function bearer(request: Request): string | null {
  const value = request.headers.get('Authorization');
  if (!value?.startsWith('Bearer ')) return null;
  const token = value.slice(7);
  return validToken(token) ? token : null;
}

function internalRequest(path: string, token: string, init: RequestInit = {}): Request {
  const headers = new Headers(init.headers);
  headers.set(INTERNAL_AUTH, token);
  return new Request(`https://internal${path}`, { ...init, headers });
}

async function sha256Base64(bytes: Uint8Array): Promise<string> {
  const digest = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes as Uint8Array<ArrayBuffer>));
  let binary = '';
  for (const byte of digest) binary += String.fromCharCode(byte);
  return btoa(binary);
}

/** Constant-time comparison of two strings by UTF-16 code unit (no encoder allocations). */
function constantTimeEqual(left: string, right: string): boolean {
  let difference = left.length ^ right.length;
  const length = Math.max(left.length, right.length);
  for (let index = 0; index < length; index++) {
    difference |= (index < left.length ? left.charCodeAt(index) : 0) ^ (index < right.length ? right.charCodeAt(index) : 0);
  }
  return difference === 0;
}

const WELCOME = encodeFrame(FrameType.Welcome, 0);
/** Stateless; one per isolate. */
const DIALER = new CloudflareTelegramDialer();

export class BootstrapRegistry {
  readonly #state: DurableObjectState;
  readonly #env: Env;
  readonly #createTails = new Map<string, Promise<void>>();
  #issueTail: Promise<void> = Promise.resolve();
  // Kept in memory: a burst keeps the object alive, so the window survives exactly as long
  // as it matters, and each issuance saves one billed row write.
  readonly #rate = { start: 0, count: 0 };

  constructor(state: DurableObjectState, env: Env) { this.#state = state; this.#env = env; }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const token = request.headers.get(INTERNAL_AUTH) || '';
    if (!validToken(token)) return new Response(null, { status: 404 });
    if (url.pathname === '/reset' && request.method === 'POST') {
      await this.#state.storage.deleteAll();
      return new Response(null, { status: 204 });
    }
    if (url.pathname === '/issue' && request.method === 'POST') {
      const mode: CarrierMode = request.headers.get('X-Carrier-Mode') === 'websocket-lanes' ? 'websocket-lanes' : 'websocket';
      return this.#serializeIssue(() => this.#issue(token, request.headers.get('X-Client-IP') || '', mode));
    }
    const key = `bootstrap:${token}`;
    const entry = await this.#state.storage.get<BootstrapEntry>(key);
    if (!entry || Date.now() > entry.expiresAt) {
      if (entry) await this.#state.storage.delete(key);
      return new Response(null, { status: 404 });
    }
    if (url.pathname === '/lookup' && request.method === 'POST') return new Response(null, { status: 204 });
    if (url.pathname === '/create' && request.method === 'POST') return this.#serializeCreate(token, () => this.#create(token, key, request));
    return new Response(null, { status: 404 });
  }

  #serializeCreate(token: string, task: () => Promise<Response>): Promise<Response> {
    const previous = this.#createTails.get(token) ?? Promise.resolve();
    const result = previous.then(task, task);
    const tail = result.then(() => undefined, () => undefined);
    this.#createTails.set(token, tail);
    void tail.finally(() => { if (this.#createTails.get(token) === tail) this.#createTails.delete(token); });
    return result;
  }

  #serializeIssue(task: () => Promise<Response>): Promise<Response> {
    const result = this.#issueTail.then(task, task);
    this.#issueTail = result.then(() => undefined, () => undefined);
    return result;
  }

  async #issue(token: string, issuanceIp: string, carrierMode: CarrierMode): Promise<Response> {
    const now = Date.now();
    const rate = this.#rate;
    if (now - rate.start >= BOOTSTRAP_RATE_WINDOW_MS) { rate.start = now; rate.count = 0; }
    const active = await this.#activeBootstraps(now);
    if (active.length >= MAX_BOOTSTRAPS || rate.count >= BOOTSTRAP_RATE_BURST) return new Response(null, { status: 429, headers: { 'Retry-After': '1' } });
    const entry: BootstrapEntry = { expiresAt: now + BOOTSTRAP_TTL_MS, issuanceIp, used: false, carrierMode };
    rate.count++;
    await this.#state.storage.put(`bootstrap:${token}`, entry);
    // Every entry has the same TTL, so a pending alarm already covers the earliest expiry;
    // setAlarm is a billed row write and is only needed when no alarm is pending.
    if (active.length === 0 || (await this.#state.storage.getAlarm()) === null) {
      await this.#scheduleAlarm(active.map(([, value]) => value.expiresAt).concat(entry.expiresAt));
    }
    return new Response(null, { status: 204 });
  }

  async #activeBootstraps(now: number): Promise<Array<[string, BootstrapEntry]>> {
    const listed = await this.#state.storage.list<BootstrapEntry>({ prefix: 'bootstrap:' });
    const active: Array<[string, BootstrapEntry]> = [];
    const expired: string[] = [];
    for (const [key, value] of listed) {
      if (value.expiresAt <= now) expired.push(key);
      else active.push([key, value]);
    }
    if (expired.length) await this.#state.storage.delete(expired);
    return active;
  }

  async #scheduleAlarm(expiries: number[]): Promise<void> {
    if (expiries.length) await this.#state.storage.setAlarm(Math.min(...expiries));
  }

  async alarm(): Promise<void> {
    const active = await this.#activeBootstraps(Date.now());
    if (active.length) await this.#scheduleAlarm(active.map(([, value]) => value.expiresAt));
  }

  async #create(token: string, key: string, request: Request): Promise<Response> {
      const entry = await this.#state.storage.get<BootstrapEntry>(key);
      if (!entry || Date.now() > entry.expiresAt) {
        if (entry) await this.#state.storage.delete(key);
        return new Response(null, { status: 404 });
      }
      const body = await readBoundedBody(request.body, CREATE_BODY_LIMIT, CREATE_BODY_DEADLINE_MS);
      let digest: string;
      try { parseHello(body); digest = await sha256Base64(body); }
      catch { return new Response(null, { status: 400 }); }
      if (entry.used) {
        if (entry.bodyDigest !== digest || !entry.sessionToken) return new Response(null, { status: 404 });
        return this.#created(entry.sessionToken, entry.carrierMode ?? 'websocket');
      }
      const regionHeader = request.headers.get(INTERNAL_REGION);
      const region = isRegion(regionHeader) ? regionHeader : undefined;
      const sessionToken = regionalToken(region);
      const session = sessionStub(this.#env, sessionToken);
      const initialized = await session.fetch(internalRequest('/init', sessionToken, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ token: sessionToken, carrierMode: entry.carrierMode ?? 'websocket', clientIp: request.headers.get('X-Client-IP') || '', expiresAt: Date.now() + SESSION_TTL_MS })
      }));
      if (!initialized.ok) return new Response(null, { status: 503, headers: { 'Retry-After': '1' } });
      entry.used = true;
      entry.bodyDigest = digest;
      entry.sessionToken = sessionToken;
      await this.#state.storage.put(key, entry);
      return this.#created(sessionToken, entry.carrierMode ?? 'websocket');
  }

  #created(sessionToken: string, carrierMode: CarrierMode): Response {
    return new Response(WELCOME.slice(), {
      status: 200,
      headers: {
        'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store',
        'X-Session-Token': sessionToken, 'X-Down-Cursor': '0', 'X-Carrier-Mode': carrierMode
      }
    });
  }
}

export class RelaySession {
  readonly #state: DurableObjectState;
  readonly #env: Env;
  #config: SessionConfig | undefined;
  #socket: WebSocket | undefined;
  #core: RelayCore | undefined;
  #batcher: WebSocketBatcher | undefined;
  #queue: SerializedInboundQueue<Uint8Array> | undefined;
  #liveness: IdleLiveness | undefined;
  #closing: Promise<void> | undefined;
  #router: LaneRouter | undefined;
  readonly #laneQueues = new Map<number, SerializedInboundQueue<Uint8Array>>();
  /** Last inbound activity per lane (epoch ms), for the vanished-client sweep. */
  readonly #laneSeen = new Map<number, { at: number }>();
  readonly #laneIdleMs: number;
  #laneSweep: ReturnType<typeof setTimeout> | undefined;
  #sid = '';
  #openedAt = 0;
  #lanesOpened = 0;
  #lanesRejected = 0;

  constructor(state: DurableObjectState, env: Env) {
    this.#state = state;
    this.#env = env;
    configureDiagnostics(env.DIAGNOSTICS);
    this.#sid = state.id.toString().slice(0, 8);
    this.#laneIdleMs = laneIdleMs(env);
    state.blockConcurrencyWhile(async () => {
      this.#config = await state.storage.get<SessionConfig>('config');
      if (this.#config && this.#config.expiresAt <= Date.now()) { this.#config = undefined; await state.storage.deleteAll(); }
    });
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const token = request.headers.get(INTERNAL_AUTH) || '';
    if (url.pathname === '/init' && request.method === 'POST') {
      if (!validToken(token)) return new Response(null, { status: 404 });
      const incoming = await request.json<SessionConfig>();
      if (incoming.token !== token || !Number.isFinite(incoming.expiresAt) || incoming.expiresAt <= Date.now()) return new Response(null, { status: 400 });
      if (this.#config && this.#config.token !== token) return new Response(null, { status: 409 });
      this.#config = incoming;
      await this.#state.storage.put('config', this.#config);
      await this.#state.storage.setAlarm(this.#config.expiresAt);
      diag('session_created', { sid: this.#sid, mode: this.#config.carrierMode });
      return new Response(null, { status: 204 });
    }
    if (!this.#config || token !== this.#config.token || this.#config.expiresAt <= Date.now()) return new Response(null, { status: 404 });
    if (url.pathname === '/close' && request.method === 'DELETE') {
      await this.#close();
      return new Response(null, { status: 204 });
    }
    if (url.pathname === '/ws' && request.method === 'GET') {
      const laneHeader = request.headers.get('X-Lane-Id');
      const lanesMode = this.#config.carrierMode === 'websocket-lanes';
      if (lanesMode !== (laneHeader !== null)) {
        diag('ws_rejected', { sid: this.#sid, reason: 'carrier_mismatch', lane: laneHeader !== null });
        return new Response(null, { status: 404 });
      }
      if (!this.#openedAt) this.#openedAt = Date.now();
      if (lanesMode) return this.#acceptLane(Number(laneHeader));
      if (this.#socket || this.#core) {
        diag('ws_rejected', { sid: this.#sid, reason: 'duplicate_carrier' });
        return new Response(null, { status: 409 });
      }
      diag('carrier_open', { sid: this.#sid, mode: 'websocket' });
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair) as [WebSocket, WebSocket];
      server.accept({ allowHalfOpen: true });
      server.binaryType = 'arraybuffer';
      this.#socket = server;
      this.#batcher = new WebSocketBatcher((value) => server.send(value), {
        ...DEFAULT_WEBSOCKET_BATCHER_OPTIONS,
        maxPendingBytes: DEFAULT_LIMITS.maxPendingBytes, maxPendingItems: DEFAULT_LIMITS.maxPendingItems,
        reuseOutput: true
      });
      this.#core = this.#createCore((batch, control) => {
        try { this.#batcher?.send(batch, control); }
        catch { void this.#close(); }
      });
      this.#queue = new SerializedInboundQueue({
        maxBytes: DEFAULT_LIMITS.maxPendingBytes,
        maxItems: DEFAULT_LIMITS.maxPendingItems,
        size: (value) => value.byteLength + 256,
        handle: async (value) => {
          try { await this.#core?.receive(value); }
          catch (error) { void this.#close(1002, 'protocol error'); throw error; }
        }
      });
      this.#liveness = new IdleLiveness(IDLE_PERIOD_MS, () => {
        try { this.#batcher?.send(encodeFrame(FrameType.Ping, 0, crypto.getRandomValues(new Uint8Array(8))), true); }
        catch { void this.#close(); }
      }, () => { void this.#close(1001, 'idle timeout'); });
      this.#liveness.start();
      server.addEventListener('message', (event) => {
        this.#liveness?.touch();
        if (typeof event.data === 'string') { void this.#close(1003, 'binary messages required'); return; }
        // An ArrayBuffer delivered by the event is already exclusively owned; only views need a copy.
        const owned = event.data instanceof ArrayBuffer;
        const bytes = owned
          ? new Uint8Array(event.data as ArrayBuffer)
          : ArrayBuffer.isView(event.data) ? new Uint8Array(event.data.buffer, event.data.byteOffset, event.data.byteLength) : null;
        if (!bytes || bytes.byteLength === 0 || bytes.byteLength > DEFAULT_LIMITS.maxCarrierBatchBytes) { void this.#close(1009, 'message limit'); return; }
        if (!this.#queue?.push(owned ? bytes : bytes.slice())) void this.#close(1009, 'message queue limit');
      });
      server.addEventListener('close', () => { void this.#close(); });
      server.addEventListener('error', () => { void this.#close(); });
      return new Response(null, { status: 101, webSocket: client, headers: { 'Sec-WebSocket-Extensions': '' } });
    }
    return new Response(null, { status: 404 });
  }

  #createCore(send: (batch: Uint8Array, control?: boolean) => void): RelayCore {
    const secret = decodeSecret(this.#env.WEB_SECRET);
    try {
      const factory = connectorFactories.get(this);
      return new RelayCore({
        limits: DEFAULT_LIMITS, connector: factory ? factory(secret) : new TelegramConnector(secret, DIALER, {
          dialTimeoutMs: 5_000,
          limiter: new DialLimiter(8, 256),
          fallbackOnly: this.#env.WSS_FALLBACK === 'force',
          fallback: this.#env.WSS_FALLBACK === '0' ? undefined : (dc, tag, signal) => dialTelegramWss(dc, tag, { timeoutMs: 5_000, signal })
        }),
        send,
        closeCarrier: () => { void this.#close(); }
      });
    } finally { secret.fill(0); }
  }

  /** websocket-lanes: one WebSocket per shared stream id, all sharing this session's RelayCore. */
  #acceptLane(streamId: number): Response {
    if (!Number.isSafeInteger(streamId) || streamId <= 0 || streamId > 0xffffff) return new Response(null, { status: 404 });
    const router = this.#router ??= new LaneRouter(DEFAULT_LIMITS.maxStreams, { reuseOutput: true });
    if (!router.canAttach(streamId)) {
      this.#lanesRejected++;
      diag('lane_rejected', { sid: this.#sid, stream: streamId, active: router.size, reused: router.has(streamId) ? 'active' : 'closed_or_full' });
      return new Response(null, { status: 409 });
    }
    this.#lanesOpened++;
    diag('lane_open', { sid: this.#sid, stream: streamId, active: router.size + 1, total: this.#lanesOpened, sinceSessionMs: Date.now() - this.#openedAt });
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair) as [WebSocket, WebSocket];
    server.accept({ allowHalfOpen: true });
    server.binaryType = 'arraybuffer';
    router.attach(streamId, server);
    // The core is created with the first lane and released when the last one detaches.
    this.#core ??= this.#createCore((batch, control) => {
      try { router.route(batch, control); }
      catch (error) {
        // Per-lane downlink overflow isolates only that lane.
        if (error instanceof LaneOverflow) this.#dropLane(error.streamId, 1011, 'lane overflow');
        else void this.#close();
      }
    });
    const seen = { at: Date.now() };
    this.#laneSeen.set(streamId, seen);
    this.#scheduleLaneSweep();
    const queue = new SerializedInboundQueue<Uint8Array>({
      maxBytes: LANE_MAX_PENDING_BYTES,
      maxItems: LANE_MAX_PENDING_ITEMS,
      size: (value) => value.byteLength + 256,
      handle: async (value) => {
        try {
          const error = validateLaneMessage(value, streamId, !router.isOpened(streamId));
          if (error) {
            diag('lane_protocol_error', { sid: this.#sid, stream: streamId, error });
            throw new Error(error);
          }
          await this.#core?.receive(value);
          router.markOpened(streamId);
          // A client CLOSE (or refused OPEN) completes the lane.
          if (!this.#core?.hasStream(streamId)) this.#dropLane(streamId, 1000, 'stream closed');
        } catch (error) {
          this.#dropLane(streamId, 1002, 'lane protocol error');
          throw error;
        }
      }
    });
    this.#laneQueues.set(streamId, queue);
    server.addEventListener('message', (event) => {
      seen.at = Date.now();
      if (typeof event.data === 'string') { this.#dropLane(streamId, 1003, 'binary messages required'); return; }
      const owned = event.data instanceof ArrayBuffer;
      const bytes = owned
        ? new Uint8Array(event.data as ArrayBuffer)
        : ArrayBuffer.isView(event.data) ? new Uint8Array(event.data.buffer, event.data.byteOffset, event.data.byteLength) : null;
      if (!bytes || bytes.byteLength === 0 || bytes.byteLength > DEFAULT_LIMITS.maxCarrierBatchBytes) { this.#dropLane(streamId, 1009, 'message limit'); return; }
      if (!queue.push(owned ? bytes : bytes.slice())) this.#dropLane(streamId, 1009, 'lane queue limit');
    });
    server.addEventListener('close', () => { this.#dropLane(streamId); });
    server.addEventListener('error', () => { this.#dropLane(streamId); });
    return new Response(null, { status: 101, webSocket: client, headers: { 'Sec-WebSocket-Extensions': '' } });
  }

  #dropLane(streamId: number, code = 1000, reason = ''): void {
    const queue = this.#laneQueues.get(streamId);
    if (queue || this.#router?.has(streamId)) diag('lane_closed', { sid: this.#sid, stream: streamId, code, reason: reason || 'peer_close', active: Math.max(0, (this.#router?.size ?? 1) - 1) });
    if (queue) { this.#laneQueues.delete(streamId); queue.clear(); }
    this.#laneSeen.delete(streamId);
    this.#router?.detach(streamId, code, reason);
    try { this.#core?.abortStream(streamId); } catch { /* already closed */ }
    if (this.#router && this.#router.size === 0 && !this.#closing) this.#releaseIdleRelay();
  }

  /**
   * No lane is attached: drop the relay core and every timer so the object holds no
   * WebSocket, socket or timer and stops accruing duration. The session itself stays
   * valid (config is in storage, used lane ids stay in the router) until DELETE or its
   * expiry alarm; the next lane simply builds a new core.
   */
  #releaseIdleRelay(): void {
    if (this.#laneSweep) clearTimeout(this.#laneSweep);
    this.#laneSweep = undefined;
    const core = this.#core;
    this.#core = undefined;
    try { core?.close(); } catch { /* release must continue */ }
  }

  #scheduleLaneSweep(): void {
    if (this.#laneSweep || this.#laneIdleMs <= 0) return;
    const idleMs = this.#laneIdleMs;
    this.#laneSweep = setTimeout(() => {
      this.#laneSweep = undefined;
      const now = Date.now();
      for (const [streamId, seen] of [...this.#laneSeen]) {
        if (now - seen.at >= idleMs) this.#dropLane(streamId, 1001, 'lane idle');
      }
      if (this.#laneSeen.size && !this.#closing) this.#scheduleLaneSweep();
    }, Math.max(1_000, Math.min(LANE_SWEEP_MAX_MS, idleMs / 2)));
  }

  async #close(code = 1000, reason = ''): Promise<void> {
    if (this.#closing) return this.#closing;
    diag('session_shutdown', { sid: this.#sid, code, reason: reason || 'normal', lifeMs: this.#openedAt ? Date.now() - this.#openedAt : 0, lanesOpened: this.#lanesOpened, lanesRejected: this.#lanesRejected });
    this.#closing = (async () => {
      const socket = this.#socket;
      this.#socket = undefined;
      this.#liveness?.stop();
      this.#liveness = undefined;
      if (this.#laneSweep) clearTimeout(this.#laneSweep);
      this.#laneSweep = undefined;
      this.#laneSeen.clear();
      for (const queue of this.#laneQueues.values()) queue.clear();
      this.#laneQueues.clear();
      const router = this.#router;
      this.#router = undefined;
      try { router?.closeAll(code, reason); } catch { /* shutdown must continue */ }
      this.#queue?.clear();
      this.#queue = undefined;
      try { this.#core?.close(); } catch { /* shutdown must continue */ }
      try { this.#batcher?.close(); } catch { /* shutdown must continue */ }
      this.#core = undefined;
      this.#batcher = undefined;
      try { socket?.close(code, reason); } catch { /* already closed */ }
      this.#config = undefined;
      try { await this.#state.storage.deleteAll(); } finally { try { await this.#state.storage.deleteAlarm(); } catch { /* no alarm */ } }
    })();
    return this.#closing;
  }

  async alarm(): Promise<void> { await this.#close(1001, 'session expired'); }
}

function sessionStub(env: Env, token: string): DurableObjectStub {
  const region = tokenRegion(token);
  const id = env.SESSIONS.idFromName(token);
  return region ? env.SESSIONS.get(id, { locationHint: region }) : env.SESSIONS.get(id);
}

async function issueBridge(request: Request, env: Env, host: string): Promise<Response> {
  diag('bridge_issued', { colo: (request.cf as { colo?: string } | undefined)?.colo, mode: carrierModeOf(env), backend: statelessLanes(env) ? 'stateless' : 'durable' });
  if (statelessLanes(env)) {
    const bootstrap = await mintToken(await tokenKey(env), 'bootstrap', host, STATELESS_BOOTSTRAP_TTL_MS);
    return bridgeResponse(host, bootstrap, 'websocket-lanes');
  }
  const region = regionFor(request.cf as Parameters<typeof regionFor>[0]);
  const token = regionalToken(region);
  const registry = registryStub(env.BOOTSTRAPS, region);
  const mode = carrierModeOf(env);
  const issued = await registry.fetch(internalRequest('/issue', token, { method: 'POST', headers: { 'X-Client-IP': request.headers.get('CF-Connecting-IP') || '', 'X-Carrier-Mode': mode } }));
  if (!issued.ok) return hidden(env);
  return bridgeResponse(host, token, mode);
}

async function createStatelessSession(request: Request, env: Env, host: string, token: string): Promise<Response | null> {
  const key = await tokenKey(env);
  const expiresAt = await verifyToken(key, 'bootstrap', host, token);
  if (expiresAt === null) return null;
  const contentLength = request.headers.get('Content-Length');
  if (contentLength && (!/^(0|[1-9][0-9]*)$/.test(contentLength) || Number(contentLength) > CREATE_BODY_LIMIT)) return hidden(env);
  try { parseHello(await readBoundedBody(request.body, CREATE_BODY_LIMIT, CREATE_BODY_DEADLINE_MS)); }
  catch { return hidden(env); }
  if (!consumeBootstrap(token, expiresAt)) { diag('session_create', { backend: 'stateless', status: 409 }); return hidden(env); }
  const sessionToken = await mintToken(key, 'session', host, STATELESS_SESSION_TTL_MS);
  diag('session_create', { backend: 'stateless', status: 200 });
  return new Response(WELCOME.slice(), {
    status: 200,
    headers: {
      'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store',
      'X-Session-Token': sessionToken, 'X-Down-Cursor': '0', 'X-Carrier-Mode': 'websocket-lanes'
    }
  });
}

async function createSession(request: Request, env: Env, host: string): Promise<Response> {
  if (request.headers.has('Cookie') || request.headers.get('Content-Type') !== 'application/octet-stream') return hidden(env);
  const token = bearer(request);
  if (!token) return hidden(env);
  // Stateless tokens are verified first (cheap HMAC); anything else falls through to the
  // Durable Object registry, so backend switches do not break bridges already issued.
  const stateless = await createStatelessSession(request, env, host, token);
  if (stateless) return stateless;
  const region = tokenRegion(token);
  const registry = registryStub(env.BOOTSTRAPS, region);
  // The body is bounded (Content-Length check, 64 bytes, deadline), so it is read first and
  // the registry validates the token in the same /create call: one Durable Object request
  // per session instead of a separate /lookup round trip.
  const contentLength = request.headers.get('Content-Length');
  if (contentLength && (!/^(0|[1-9][0-9]*)$/.test(contentLength) || Number(contentLength) > CREATE_BODY_LIMIT)) return hidden(env);
  let body: Uint8Array;
  try { body = await readBoundedBody(request.body, CREATE_BODY_LIMIT, CREATE_BODY_DEADLINE_MS); }
  catch { return hidden(env); }
  const created = await registry.fetch(internalRequest('/create', token, {
    method: 'POST', body: body as Uint8Array<ArrayBuffer>,
    headers: {
      'Content-Type': 'application/octet-stream', 'X-Client-IP': request.headers.get('CF-Connecting-IP') || '',
      ...(region ? { [INTERNAL_REGION]: region } : {})
    }
  }));
  diag('session_create', { status: created.status, region: region ?? 'auto' });
  if (created.status === 404 || created.status === 400) return hidden(env);
  return created;
}

async function deleteSession(request: Request, env: Env, host: string): Promise<Response> {
  if (request.headers.has('Cookie')) return hidden(env);
  const token = bearer(request);
  if (!token) return hidden(env);
  const statelessExpiry = await verifyToken(await tokenKey(env), 'session', host, token);
  if (statelessExpiry !== null) { revokeStatelessSession(token, statelessExpiry); return new Response(null, { status: 204 }); }
  const session = sessionStub(env, token);
  const response = await session.fetch(internalRequest('/close', token, { method: 'DELETE' }));
  return response.status === 204 ? response : hidden(env);
}

async function websocket(request: Request, env: Env, host: string): Promise<Response> {
  if (request.headers.get('Upgrade')?.toLowerCase() !== 'websocket') return hidden(env);
  const protocol = request.headers.get('Sec-WebSocket-Protocol') || '';
  const lane = parseLaneProtocol(protocol);
  const match = lane ? null : /^tproxy-v1\.([A-Za-z0-9_-]{43})$/.exec(protocol);
  const token = lane?.token ?? match?.[1];
  if (!token) return hidden(env);
  if (lane) {
    const expiresAt = await verifyToken(await tokenKey(env), 'session', host, lane.token);
    if (expiresAt !== null) {
      const response = statelessLane(env, lane.token, expiresAt, lane.streamId, protocol);
      if (response.status !== 101) { diag('ws_upgrade_failed', { backend: 'stateless', status: response.status, lane: lane.streamId }); return hidden(env); }
      return response;
    }
  }
  const session = sessionStub(env, token);
  const headers: Record<string, string> = { Upgrade: 'websocket' };
  if (lane) headers['X-Lane-Id'] = String(lane.streamId);
  const response = await session.fetch(internalRequest('/ws', token, { headers }));
  if (response.status !== 101) {
    diag('ws_upgrade_failed', { status: response.status, lane: lane?.streamId });
    return hidden(env);
  }
  const upgraded = new Headers(response.headers);
  upgraded.set('Sec-WebSocket-Protocol', protocol);
  upgraded.set('Sec-WebSocket-Extensions', '');
  return new Response(null, { status: 101, webSocket: response.webSocket, headers: upgraded });
}

/** Opt-in readiness probe (HEALTH_PATH, e.g. a random path): 200 only when the secret parses. */
function health(env: Env): Response {
  try { decodeSecret(env.WEB_SECRET).fill(0); }
  catch { return new Response('{"ok":false}', { status: 500, headers: { 'content-type': 'application/json', 'cache-control': 'no-store' } }); }
  return new Response(JSON.stringify({ ok: true, carrier: carrierModeOf(env), backend: statelessLanes(env) ? 'stateless' : 'durable' }), { headers: { 'content-type': 'application/json', 'cache-control': 'no-store' } });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    configureDiagnostics(env.DIAGNOSTICS);
    const url = new URL(request.url);
    const host = servedHost(request, env);
    if (!host) return hidden(env);
    if (request.method === 'GET' && url.pathname === '/') {
      const match = /^\?bridge=([A-Za-z0-9_-]{43})$/.exec(url.search);
      const bridge = match?.[1];
      if (bridge) {
        let expected: string;
        try { expected = await cachedCapability(host, env.WEB_SECRET); }
        catch { return hidden(env); }
        if (constantTimeEqual(bridge, expected)) return issueBridge(request, env, host);
      }
    }
    if (env.HEALTH_PATH && url.pathname === env.HEALTH_PATH && request.method === 'GET') return health(env);
    const api = url.pathname === '/api/v1/session' || url.pathname === '/api/v1/ws';
    if (api && !sameOrigin(request, host)) { diag('origin_rejected', { path: url.pathname }); return hidden(env); }
    if (url.pathname === '/api/v1/session' && request.method === 'POST') return createSession(request, env, host);
    if (url.pathname === '/api/v1/session' && request.method === 'DELETE') return deleteSession(request, env, host);
    if (url.pathname === '/api/v1/ws' && request.method === 'GET') return websocket(request, env, host);
    if (url.pathname === '/' && request.method === 'GET') return publicResponse(title(env));
    if (url.pathname === '/' && request.method === 'HEAD') { const page = publicResponse(title(env)); return new Response(null, { status: 200, headers: page.headers }); }
    return hidden(env);
  }
};
