import * as SecureStore from 'expo-secure-store';

import { loadLayoutPreference, loadPalettePreference } from '../src/storage/themePreference';
import { LAYOUT_OPTIONS, PALETTE_OPTIONS, isDarkOnlyPalette, resolveTheme } from '../src/theme';

jest.mock('expo-secure-store', () => ({
  AFTER_FIRST_UNLOCK: 0,
  isAvailableAsync: jest.fn(async () => true),
  getItemAsync: jest.fn(async () => null),
  setItemAsync: jest.fn(async () => undefined),
}));
const store = SecureStore as jest.Mocked<typeof SecureStore>;

test('system theme follows the device and falls back to dark', () => {
  expect(resolveTheme('system', 'light').dark).toBe(false);
  expect(resolveTheme('system', 'dark').dark).toBe(true);
  expect(resolveTheme('system', null).dark).toBe(true);
  expect(resolveTheme('system', undefined).dark).toBe(true);
});

test('an explicit theme overrides the device preference', () => {
  expect(resolveTheme('light', 'dark').dark).toBe(false);
  expect(resolveTheme('dark', 'light').dark).toBe(true);
});

test('the current native colors remain Classic', () => {
  expect(resolveTheme('dark', 'light', 'classic')).toMatchObject({
    background: '#0B1219',
    panel: '#121C25',
    accent: '#55AFFF',
  });
  expect(resolveTheme('light', 'dark', 'classic')).toMatchObject({
    background: '#F2F5F8',
    panel: '#FFFFFF',
    accent: '#0B77D5',
  });
});

test('the native app ships the shared display catalogue', () => {
  expect(LAYOUT_OPTIONS.map((option) => option.id)).toEqual(['classic', 'plex', 'theater', 'marquee']);
  expect(PALETTE_OPTIONS.map((option) => option.id)).toEqual([
    'classic',
    'terminal',
    'noirr',
    'amber',
    'giallo',
    'silver',
    'void',
    'vhs',
    'paper',
    'tide',
    'panoptic',
    'redline',
    'panovic',
    'copper',
    'marquee',
  ]);
});

test('midnight-only palettes ignore light appearance', () => {
  expect(resolveTheme('light', 'light', 'void').dark).toBe(true);
  expect(resolveTheme('system', 'light', 'vhs').dark).toBe(true);
  expect(resolveTheme('light', 'light', 'panoptic').dark).toBe(true);
  expect(resolveTheme('system', 'light', 'redline').dark).toBe(true);
  expect(resolveTheme('light', 'light', 'panovic')).toMatchObject({
    dark: true,
    background: '#000000',
    panel: '#181818',
    panelAlt: '#242424',
    border: 'rgba(255, 255, 255, 0.06)',
    text: '#e8e6e1',
    textMuted: '#9a9aa0',
    accent: '#e8871e',
    onAccent: '#150b00',
    success: '#5fb582',
    warning: '#d9a05b',
    danger: '#ff7a66',
  });
  expect(resolveTheme('light', 'light', 'copper')).toMatchObject({
    dark: true,
    background: '#000000',
    panel: '#181818',
    panelAlt: '#242424',
    border: 'rgba(255, 255, 255, 0.06)',
    text: '#e8e6e1',
    textMuted: '#9a9aa0',
    accent: '#cf7643',
    onAccent: '#160b06',
    success: '#5fb582',
    warning: '#d9a05b',
    danger: '#ff7a66',
  });
});

test('Marquee is offered as a layout and a palette, labelled Marquee', () => {
  expect(LAYOUT_OPTIONS.find((option) => option.id === 'marquee')?.name).toBe('Marquee');
  expect(PALETTE_OPTIONS.find((option) => option.id === 'marquee')?.name).toBe('Marquee');
  expect(isDarkOnlyPalette('marquee')).toBe(false);
});

test('the Marquee palette carries the contract colours in dark and light', () => {
  expect(resolveTheme('dark', 'light', 'marquee')).toMatchObject({
    dark: true,
    background: '#0E0F13',
    panel: '#16181D',
    panelAlt: '#1F2128',
    border: '#2D3039',
    text: '#EEEFF2',
    textMuted: '#B0B3BC',
    accent: '#8B8FF5',
    onAccent: '#0E0F13',
    accentText: '#A5A8FF',
    success: '#4CC38A',
    warning: '#F0B429',
    danger: '#F2766B',
  });
  expect(resolveTheme('light', 'dark', 'marquee')).toMatchObject({
    dark: false,
    background: '#F7F8FA',
    panel: '#FFFFFF',
    panelAlt: '#ECEEF2',
    border: '#DCDFE5',
    text: '#1B1D23',
    textMuted: '#555A66',
    accent: '#4F46E5',
    onAccent: '#FFFFFF',
    accentText: '#4338CA',
    success: '#18794E',
    warning: '#8A5A00',
    danger: '#C5312A',
  });
  expect(resolveTheme('system', 'light', 'marquee').dark).toBe(false);
});

test('no existing palette gains a separate accent-text colour', () => {
  for (const { id } of PALETTE_OPTIONS) {
    if (id === 'marquee') continue;
    expect(resolveTheme('dark', 'dark', id).accentText).toBeUndefined();
    expect(resolveTheme('light', 'light', id).accentText).toBeUndefined();
  }
});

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
