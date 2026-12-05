/* SPDX-License-Identifier: GPL-3.0-only */
// Stateless HMAC bootstrap/session tokens for the Durable-Object-free lanes
// backend (idea from ToiCF/CF-Workers-TGProxy). Unlike that project the
// session lifetime is long (no 5-minute expiry), the MAC binds the public
// hostname, and the key is derived from WEB_SECRET unless TOKEN_SECRET is set.
import { base64Url, decodeSecret, validToken } from './capability';

export type TokenKind = 'bootstrap' | 'session';

export const STATELESS_BOOTSTRAP_TTL_MS = 2 * 60 * 1000;
export const STATELESS_SESSION_TTL_MS = 24 * 60 * 60 * 1000;

const BODY_BYTES = 16; // 4-byte big-endian expiry (seconds) + 12-byte nonce
const MAC_BYTES = 16;
const encoder = new TextEncoder();
const keyCache = new Map<string, Promise<CryptoKey>>();
/**
 * Session tokens already verified in this isolate, with their expiry. Every lane of a session
 * presents the same token, so only the first lane pays for the HMAC. A token string is only
 * stored after its MAC verified, and the expiry is still checked on every hit.
 */
const verifiedSessions = new Map<string, number>();
/** The MAC key each memoized token was verified under; a different key never hits the memo. */
const verifiedKeys = new Map<string, CryptoKey>();
const MAX_VERIFIED_SESSIONS = 4096;
/** Encoded `tproxy-token-v1\n<kind>\n<host>\n` prefixes; hosts are the few configured names. */
const prefixCache = new Map<string, Uint8Array>();
const MAX_PREFIXES = 64;

const BASE64URL = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_';
const BASE64URL_VALUE = new Int8Array(128).fill(-1);
for (let index = 0; index < BASE64URL.length; index++) BASE64URL_VALUE[BASE64URL.charCodeAt(index)] = index;

/**
 * Decodes a 43-character base64url token into 32 bytes, or null when it is not the
 * canonical encoding (the two unused trailing bits must be zero). No string building.
 */
function decodeToken(value: string): Uint8Array<ArrayBuffer> | null {
  if (value.length !== 43) return null;
  const output = new Uint8Array(BODY_BYTES + MAC_BYTES);
  let bits = 0;
  let accumulator = 0;
  let offset = 0;
  for (let index = 0; index < 43; index++) {
    const code = value.charCodeAt(index);
    const digit = code < 128 ? BASE64URL_VALUE[code]! : -1;
    if (digit < 0) return null;
    accumulator = ((accumulator << 6) | digit) & 0xffffff;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      output[offset++] = (accumulator >>> bits) & 0xff;
    }
  }
  // 43 characters carry 258 bits: 256 data bits and 2 bits that must be zero.
  return offset === output.byteLength && (accumulator & ((1 << bits) - 1)) === 0 ? output : null;
}

/** Token MAC key: TOKEN_SECRET if configured, otherwise HMAC(WEB_SECRET, label). */
export function tokenKey(env: { WEB_SECRET: string; TOKEN_SECRET?: string | undefined }): Promise<CryptoKey> {
  // Cache key only; base64url secrets are case-sensitive, so case is not folded.
  const material = env.TOKEN_SECRET?.trim() ? `t:${env.TOKEN_SECRET.trim()}` : `w:${env.WEB_SECRET.trim()}`;
  let cached = keyCache.get(material);
  if (!cached) {
    cached = (async () => {
      let raw: Uint8Array<ArrayBuffer>;
      if (env.TOKEN_SECRET?.trim()) raw = encoder.encode(env.TOKEN_SECRET.trim());
      else {
        const secret = decodeSecret(env.WEB_SECRET);
        try {
          // importKey and sign copy their inputs; the decoded secret is zeroized right after.
          const base = await crypto.subtle.importKey('raw', secret, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
          raw = new Uint8Array(await crypto.subtle.sign('HMAC', base, encoder.encode('tproxy-stateless-token-key-v1')));
        } finally { secret.fill(0); }
      }
      try { return await crypto.subtle.importKey('raw', raw, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']); }
      finally { raw.fill(0); }
    })();
    cached.catch(() => keyCache.delete(material));
    if (keyCache.size > 16) keyCache.clear();
    keyCache.set(material, cached);
  }
  return cached;
}

function macPrefix(kind: TokenKind, host: string): Uint8Array {
  const key = `${kind}\n${host}`;
  let prefix = prefixCache.get(key);
  if (!prefix) {
    prefix = encoder.encode(`tproxy-token-v1\n${kind}\n${host}\n`);
    if (prefixCache.size >= MAX_PREFIXES) prefixCache.clear();
    prefixCache.set(key, prefix);
  }
  return prefix;
}

/** Full 32-byte HMAC over prefix || body; the token carries the first MAC_BYTES. */
async function mac(key: CryptoKey, kind: TokenKind, host: string, body: Uint8Array): Promise<Uint8Array> {
  const prefix = macPrefix(kind, host);
  const message = new Uint8Array(prefix.byteLength + body.byteLength);
  message.set(prefix);
  message.set(body, prefix.byteLength);
  return new Uint8Array(await crypto.subtle.sign('HMAC', key, message));
}

export async function mintToken(key: CryptoKey, kind: TokenKind, host: string, ttlMs: number, now = Date.now()): Promise<string> {
  const token = new Uint8Array(BODY_BYTES + MAC_BYTES);
  const body = token.subarray(0, BODY_BYTES);
  new DataView(token.buffer).setUint32(0, Math.ceil((now + ttlMs) / 1000));
  crypto.getRandomValues(body.subarray(4));
  token.set((await mac(key, kind, host, body)).subarray(0, MAC_BYTES), BODY_BYTES);
  return base64Url(token);
}

/** Returns the token expiry (ms since epoch) when valid, otherwise null. Constant-time MAC compare. */
export async function verifyToken(key: CryptoKey, kind: TokenKind, host: string, value: string, now = Date.now()): Promise<number | null> {
  const memoKey = kind === 'session' ? `${host}\n${value}` : undefined;
  if (memoKey !== undefined) {
    const known = verifiedSessions.get(memoKey);
    if (known !== undefined && verifiedKeys.get(memoKey) === key) {
      if (known > now) return known;
      verifiedSessions.delete(memoKey);
      verifiedKeys.delete(memoKey);
      return null;
    }
  }
  if (!validToken(value)) return null;
  const token = decodeToken(value);
  if (!token) return null;
  const expiresAt = (token[0]! * 0x1000000 + ((token[1]! << 16) | (token[2]! << 8) | token[3]!)) * 1000;
  if (expiresAt <= now) return null;
  const want = await mac(key, kind, host, token.subarray(0, BODY_BYTES));
  let difference = 0;
  for (let index = 0; index < MAC_BYTES; index++) difference |= want[index]! ^ token[BODY_BYTES + index]!;
  if (difference !== 0) return null;
  if (memoKey !== undefined) {
    if (verifiedSessions.size >= MAX_VERIFIED_SESSIONS) {
      for (const [entry, expiry] of verifiedSessions) if (expiry <= now) { verifiedSessions.delete(entry); verifiedKeys.delete(entry); }
      if (verifiedSessions.size >= MAX_VERIFIED_SESSIONS) { verifiedSessions.clear(); verifiedKeys.clear(); }
    }
    verifiedSessions.set(memoKey, expiresAt);
    verifiedKeys.set(memoKey, key);
  }
  return expiresAt;
}
