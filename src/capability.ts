const CONTEXT = 'tdesktop-web-proxy-bridge-v1\n';

function hexDigit(code: number): number {
  if (code >= 48 && code <= 57) return code - 48;
  const lower = code | 0x20;
  if (lower >= 97 && lower <= 102) return lower - 87;
  return -1;
}

function fromHex(value: string): Uint8Array<ArrayBuffer> {
  if (value.length % 2 !== 0) throw new Error('invalid hexadecimal secret');
  const result = new Uint8Array(value.length / 2);
  for (let index = 0; index < result.length; index++) {
    const high = hexDigit(value.charCodeAt(index * 2));
    const low = hexDigit(value.charCodeAt(index * 2 + 1));
    if (high < 0 || low < 0) { result.fill(0); throw new Error('invalid hexadecimal secret'); }
    result[index] = (high << 4) | low;
  }
  return result;
}

export function decodeSecret(value: string): Uint8Array<ArrayBuffer> {
  const trimmed = value.trim();
  let decoded: Uint8Array<ArrayBuffer>;
  if (trimmed.length === 32 || trimmed.length === 34) decoded = fromHex(trimmed);
  else {
    const canonical = trimmed.replace(/-/g, '+').replace(/_/g, '/');
    const padded = canonical + '='.repeat((4 - canonical.length % 4) % 4);
    try {
      const binary = atob(padded);
      decoded = new Uint8Array(binary.length);
      for (let index = 0; index < binary.length; index++) decoded[index] = binary.charCodeAt(index);
    } catch { throw new Error('secret must be hex or base64url'); }
  }
  if (decoded.byteLength !== 16 && decoded.byteLength !== 17) throw new Error('secret must decode to 16 bytes, optionally prefixed with dd');
  if (decoded.byteLength === 17 && decoded[0] !== 0xdd) throw new Error('17-byte secret must use the dd prefix');
  return decoded;
}

export function base64Url(bytes: Uint8Array): string {
  let binary = '';
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

const capabilityCache = new Map<string, Promise<string>>();
const MAX_CAPABILITIES = 64;

/** The bridge capability: base64url(HMAC-SHA256(secret, context || hostname)). */
export async function deriveCapability(hostname: string, secret: Uint8Array): Promise<string> {
  // importKey copies the key bytes; the caller owns and zeroizes `secret`.
  const key = await crypto.subtle.importKey('raw', secret as Uint8Array<ArrayBuffer>, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const signature = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(CONTEXT + hostname));
  return base64Url(new Uint8Array(signature));
}

/**
 * deriveCapability for the configured secret string, memoized per isolate by secret and
 * hostname, so a bridge request does not decode the secret, import a key and sign every
 * time. Bounded: the table is cleared when it reaches MAX_CAPABILITIES hostnames.
 */
export function cachedCapability(hostname: string, secretText: string): Promise<string> {
  const cacheKey = `${secretText.trim()}\n${hostname}`;
  let cached = capabilityCache.get(cacheKey);
  if (!cached) {
    const secret = decodeSecret(secretText);
    cached = deriveCapability(hostname, secret).finally(() => secret.fill(0));
    cached.catch(() => capabilityCache.delete(cacheKey));
    if (capabilityCache.size >= MAX_CAPABILITIES) capabilityCache.clear();
    capabilityCache.set(cacheKey, cached);
  }
  return cached;
}

export function randomToken(): string {
  return base64Url(crypto.getRandomValues(new Uint8Array(32)));
}

export function validToken(value: string): boolean {
  return /^[A-Za-z0-9_-]{43}$/.test(value);
}

export function validateHostname(hostname: string): void {
  if (hostname.length > 253 || hostname !== hostname.toLowerCase() || hostname.endsWith('.') || !hostname.includes('.') || /[:/@?#[\]]/.test(hostname)) {
    throw new Error('PUBLIC_HOSTNAME must be a canonical lowercase ASCII hostname');
  }
  for (const label of hostname.split('.')) {
    if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label)) throw new Error('invalid PUBLIC_HOSTNAME label');
  }
}
