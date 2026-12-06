import * as SecureStore from 'expo-secure-store';

import { loadLayoutPreference, loadPalettePreference } from '../src/storage/themePreference';

// Its own file so this module mock covers only these tests: theme-test's
// pre-existing tests run exactly as they did before Marquee.
jest.mock('expo-secure-store', () => ({
  AFTER_FIRST_UNLOCK: 0,
  isAvailableAsync: jest.fn(async () => true),
  getItemAsync: jest.fn(async () => null),
  setItemAsync: jest.fn(async () => undefined),
}));
const store = SecureStore as jest.Mocked<typeof SecureStore>;

test('a stored Marquee choice loads, and an unknown id falls back to the default', async () => {
  store.getItemAsync.mockResolvedValueOnce('marquee');
  await expect(loadLayoutPreference()).resolves.toBe('marquee');
  store.getItemAsync.mockResolvedValueOnce('marquee');
  await expect(loadPalettePreference()).resolves.toBe('marquee');
  // An id from a newer build is not a preference this build knows: the
  // provider then keeps its default (classic layout, classic palette).
  store.getItemAsync.mockResolvedValueOnce('cinemascope');
  await expect(loadLayoutPreference()).resolves.toBeNull();
  store.getItemAsync.mockResolvedValueOnce('cinemascope');
  await expect(loadPalettePreference()).resolves.toBeNull();
});
