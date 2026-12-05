import { describe, expect, it } from 'vitest';
import { cachedCapability, decodeSecret, deriveCapability } from '../src/capability';

describe('bridge capability', () => {
  it.each([
    ['000102030405060708090a0b0c0d0e0f', 'MHLEY5PmW1GWqJkSrlmJpvJUiLhBH_QKy6yKg8a0JPk'],
    ['dd000102030405060708090a0b0c0d0e0f', 'IpJrt3e7sKtzPyoXy6w-Zj6GGEvsvclN66JzQEfPYLA']
  ])('matches the normative vector for %s', async (secret, expected) => {
    await expect(deriveCapability('proxy.example.com', decodeSecret(secret))).resolves.toBe(expected);
  });

  it('memoizes the capability per secret and hostname without changing it', async () => {
    await expect(cachedCapability('proxy.example.com', '000102030405060708090a0b0c0d0e0f')).resolves.toBe('MHLEY5PmW1GWqJkSrlmJpvJUiLhBH_QKy6yKg8a0JPk');
    await expect(cachedCapability('proxy.example.com', 'dd000102030405060708090a0b0c0d0e0f')).resolves.toBe('IpJrt3e7sKtzPyoXy6w-Zj6GGEvsvclN66JzQEfPYLA');
    await expect(cachedCapability('other.example.com', '000102030405060708090a0b0c0d0e0f')).resolves.not.toBe('MHLEY5PmW1GWqJkSrlmJpvJUiLhBH_QKy6yKg8a0JPk');
  });

  it('rejects a 17-byte secret without the dd prefix', () => {
    expect(() => decodeSecret('aa000102030405060708090a0b0c0d0e0f')).toThrow();
  });
});
