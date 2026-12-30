import React from 'react';
import { Alert, Modal, ScrollView, StyleSheet, Text, TextInput } from 'react-native';
import { DashboardScreen, JobCard, makeStyles } from '../src/screens/DashboardScreen';
import { ActionButton } from '../src/components/ActionButton';
import { DisplaySheet, ThemeSwitcher } from '../src/components/ThemeSwitcher';
import { useNzbd } from '../src/hooks/useNzbd';
import { LayoutPreference, resolveTheme } from '../src/theme';
import { NzbdClient } from '../src/api/client';
import { DOWNLOAD_PRIORITIES } from '../src/priority';
import { JobSummary } from '../src/api/types';
import { queueSectionKey } from '../src/queueSections';
const { act, create } = require('react-test-renderer');

// The Marquee layout is presentation only: these tests pin what it changes
// (tab bar container, status badges, primary buttons) and that the default
// layout renders none of it.

const mockSetLayout = jest.fn();
const mockSetPreference = jest.fn();
let mockLayout: LayoutPreference = 'classic';
jest.mock('../src/hooks/useNzbd');
jest.mock('expo-secure-store', () => ({ isAvailableAsync: jest.fn(async () => false), getItemAsync: jest.fn(), setItemAsync: jest.fn() }));
jest.mock('../src/theme', () => {
  const actual = jest.requireActual('../src/theme');
  return { ...actual,
    useTheme: () => actual.resolveTheme('dark', 'dark', 'marquee'),
    useLayout: () => mockLayout,
    useDisplayPreferences: () => ({ layout: mockLayout, preference: 'dark', palette: 'marquee', setLayout: mockSetLayout, setPreference: mockSetPreference, setPalette: jest.fn() }) };
});
jest.mock('react-native-safe-area-context', () => ({ SafeAreaView: require('react-native').View }));

const theme = resolveTheme('dark', 'dark', 'marquee');
const styles = makeStyles(theme);
let tree: any;
afterEach(async () => { if (tree) await act(async () => tree.unmount()); tree = undefined; jest.restoreAllMocks(); mockLayout = 'classic'; });

function job(id: number, status: JobSummary['status'], extra: Partial<JobSummary> = {}): JobSummary {
  return { id, name: `Job ${id}`, status, size_bytes: 1000, downloaded_bytes: 400, total_articles: 10, done_articles: 4, rate_bps: 0, ...extra } as JobSummary;
}
function card(j: JobSummary) {
  return <JobCard job={j} index={0} total={1} expanded={false} busy={false}
    onToggle={jest.fn()} onAction={jest.fn()} onDelete={jest.fn()} onPriorityChange={jest.fn()} onSeedOptions={jest.fn()}
    movable={false} sectionKey={queueSectionKey(j)} sectionLabel="Test" styles={styles} tone={{ accent: theme.accent, background: 'rgba(1, 2, 3, 0.1)' }} />;
}
const flat = (style: any) => StyleSheet.flatten(typeof style === 'function' ? style({ pressed: false }) : style);
// React Native's Pressable is a forwardRef. Locate rendered controls by
// their action and semantics, as the queue interaction tests do.
const buttonsIn = (node: any) => node.findAll((n: any) =>
  n.props.accessibilityRole === 'button' && typeof n.props.onPress === 'function');
const badges = () => tree.root.findAll((n: any) => typeof n.type === 'string' && n.props.style === styles.statusBadge);

test.each([
  ['queued', 'Queued', theme.textMuted],
  ['downloading', 'Running', '#A5A8FF'],
  ['paused', 'Paused', theme.text],
  ['completed', 'Completed', theme.success],
  ['held', 'Stalled', theme.warning],
  ['failed', 'Failed', theme.danger],
] as const)('a %s job leads with the %s badge under Marquee', async (status, label, color) => {
  mockLayout = 'marquee';
  await act(async () => { tree = create(card(job(1, status))); });
  const [badge] = badges();
  const parts = badge.findAllByType(Text);
  expect(parts).toHaveLength(2);
  expect(parts[1].props.children).toBe(label);
  for (const part of parts) expect(flat(part.props.style).color).toBe(color);
  // One combined label: the badge is part of the card's button, not a stop
  // of its own, and its glyph is not read on either platform.
  const host = (n: any) => typeof n.type === 'string';
  const [button] = tree.root.findAll((n: any) => host(n) && n.props.accessibilityRole === 'button' && n.findAll((m: any) => m === badge).length);
  expect(button.findAll((n: any) => host(n) && n !== button && n.props.accessible === true)).toHaveLength(0);
  expect(parts[0].props).toMatchObject({ accessibilityElementsHidden: true, importantForAccessibility: 'no' });
});

test('Marquee cards sit on the surface colour; the default layout keeps the section tint and shows no badge', async () => {
  mockLayout = 'marquee';
  await act(async () => { tree = create(card(job(1, 'downloading'))); });
  expect(flat(tree.root.findAll((n: any) => n.props.style && flat(n.props.style)?.borderLeftWidth === 3)[0].props.style).backgroundColor).toBe(theme.panel);
  await act(async () => tree.unmount());
  mockLayout = 'classic';
  await act(async () => { tree = create(card(job(1, 'downloading'))); });
  expect(badges()).toHaveLength(0);
  expect(flat(tree.root.findAll((n: any) => n.props.style && flat(n.props.style)?.borderLeftWidth === 3)[0].props.style).backgroundColor).toBe('rgba(1, 2, 3, 0.1)');
});

async function renderDashboard(overrides: object = {}) {
  (useNzbd as jest.Mock).mockImplementation(() => ({ snapshot: { jobs: [job(1, 'downloading')], status: null }, connectionState: 'live', busyKey: null, ...overrides }));
  const props = { config: { baseUrl: 'http://test', username: '', password: '', token: '' }, onEditConnection: jest.fn() };
  await act(async () => { tree = create(<DashboardScreen {...props} />); });
}

test('the open Display picker follows layout changes with the Marquee palette active', async () => {
  await act(async () => { tree = create(<ThemeSwitcher />); });
  const trigger = () => tree.root.findByProps({ accessibilityLabel: 'Display settings' });
  await act(async () => trigger().props.onPress());

  for (const layout of ['classic', 'marquee', 'plex', 'theater'] as const) {
    mockLayout = layout;
    await act(async () => tree.update(<ThemeSwitcher />));
    const buttons = buttonsIn(tree.root);
    const choices = buttons.filter((button: any) => button.props.accessibilityState?.selected !== undefined);
    const done = buttons.find((button: any) => button.findAllByType(Text).some((t: any) => t.props.children === 'Done'));
    expect(choices.length).toBeGreaterThan(0);
    const scroll = tree.root.findByType(ScrollView);
    const explanation = scroll.findAllByType(Text).filter((t: any) => t.props.children === 'Layout, color scheme, and appearance are independent.');
    const scrollingButtons = buttonsIn(scroll);
    expect(scrollingButtons).toHaveLength(choices.length);
    expect(scrollingButtons).not.toContain(done);
    expect(explanation).toHaveLength(layout === 'marquee' ? 1 : 0);
    if (layout === 'marquee') {
      const first = scrollingButtons[0];
      const last = scrollingButtons[scrollingButtons.length - 1];
      expect(first.findByType(Text).props.children).toBe('Classic');
      expect(last.findByType(Text).props.children).toBe('Dark');
      await act(async () => last.props.onPress());
      expect(mockSetPreference).toHaveBeenCalledWith('dark');
      await act(async () => first.props.onPress());
      expect(mockSetLayout).toHaveBeenCalledWith('classic');
      for (const button of [trigger(), done, ...choices]) {
        expect(flat(button.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
      }
    } else {
      expect(flat(trigger().props.style).minHeight).toBe(38);
      expect(flat(done.props.style).minHeight).toBe(38);
      for (const choice of choices) expect(flat(choice.props.style).minHeight).toBe(36);
    }
  }
});

function highPriorityButton(container: any) {
  const buttons = buttonsIn(container).filter((button: any) => button.props.accessibilityState?.selected !== undefined);
  expect(buttons.map((button: any) => button.findByType(Text).props.children)).toEqual(DOWNLOAD_PRIORITIES.map(choice => choice.label));
  for (const button of buttons) {
    expect(flat(button.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  }
  return buttons.find((button: any) => button.findByType(Text).props.children === 'High');
}

test('Display stays open when the queue header moves into and out of Marquee', async () => {
  await renderDashboard();
  const dashboard = tree.root.findByType(DashboardScreen);
  const props = dashboard.props;
  await act(async () => tree.root.findByProps({ accessibilityLabel: 'Display settings' }).props.onPress());
  const sheet = tree.root.findByType(DisplaySheet);
  for (const layout of ['marquee', 'classic'] as const) {
    mockLayout = layout;
    await act(async () => tree.update(<DashboardScreen {...props} />));
    expect(tree.root.findByType(DisplaySheet)).toBe(sheet);
    expect(tree.root.findAllByType(Modal).some((modal: any) => modal.props.visible &&
      modal.findAllByProps({ accessibilityLabel: 'Close display settings' }).length)).toBe(true);
  }
});

test('Marquee scrolls both lanes, volume rows and expanded job controls together', async () => {
  mockLayout = 'marquee';
  const setJobPriority = jest.fn();
  const storage = ['/working', '/completed', '/incoming'].map(path => ({
    path, label: path, available_bytes: 25, total_bytes: 100, current: true,
  }));
  const status = {
    storage, servers: [], blocked_servers: [], quota_reached: true, download_paused: false,
    download_rate_bps: 0, remaining_bytes: 600, jobs_downloading: 1, jobs_queued: 0,
  };
  jest.spyOn(NzbdClient.prototype, 'getFailureKeep').mockResolvedValue({ available: false, keep: false });
  const longName = 'A'.repeat(200);
  await renderDashboard({ snapshot: { jobs: [
    job(1, 'downloading', { priority: 0, name: longName }),
    job(2, 'paused'),
  ], status }, setJobPriority, error: 'Action failed' });

  const paused = buttonsIn(tree.root).find((button: any) =>
    button.props.accessibilityRole === 'button' && button.props.accessibilityLabel?.startsWith('Paused,'));
  expect(flat(paused.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  const queue = tree.root.findByType(ScrollView);
  const error = tree.root.findByProps({ accessibilityLabel: 'View full messages' }).findByType(Text);
  expect(error.props.numberOfLines).toBe(1);
  const retry = buttonsIn(tree.root).find((button: any) =>
    button.findAllByType(Text).some((text: any) => text.props.children === 'Retry'));
  expect(flat(retry.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  expect(queue.findAll((n: any) => n.props.accessibilityRole === 'tablist')).toHaveLength(0);
  for (const label of ['Display settings', 'Pause downloads', 'Pause post-processing', 'Add', 'Server']) {
    expect(queue.findByProps({ accessibilityLabel: label }).props.disabled).toBeFalsy();
  }
  const texts = queue.findAllByType(Text).map((t: any) => t.props.children);
  expect(texts).not.toContain('Action failed');
  expect(error.props.children).toContain('Action failed');
  expect(texts).toContain('Downloads are held because the configured quota was reached.');
  for (const volume of storage) expect(texts).toContain(volume.path);

  const active = queue.findAllByType(JobCard).find((item: any) => item.props.job.id === 1);
  const cardButton = buttonsIn(active)[0];
  await act(async () => cardButton.props.onPress());
  const high = highPriorityButton(queue);
  await act(async () => high.props.onPress());
  expect(setJobPriority).toHaveBeenCalledWith(1, 50);
  expect(queue.findAllByProps({ accessibilityLabel: 'Dismiss message' })).toHaveLength(0);
  const dismiss = tree.root.findByProps({ accessibilityLabel: 'Dismiss message' });
  expect(flat(dismiss.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  const details = tree.root.findByProps({ accessibilityLabel: 'View full messages' });
  expect(flat(details.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  expect(flat(details.parent.props.style)).toMatchObject({ height: 56 });
  const show = jest.spyOn(Alert, 'alert').mockImplementation(() => {});
  await act(async () => details.props.onPress());
  expect(show).toHaveBeenCalledWith('Messages', expect.stringContaining('Action failed'));
  expect(show).toHaveBeenCalledWith('Messages', expect.stringContaining(longName + ' is now high priority.'));
  await act(async () => dismiss.props.onPress());
  expect(tree.root.findAllByProps({ accessibilityLabel: 'Dismiss message' })).toHaveLength(0);
  expect(queue.findByProps({ accessibilityLabel: 'Pause' })).toBeDefined();
});

test('Marquee scrolls Add priorities and submit together and submits the selected priority', async () => {
  mockLayout = 'marquee';
  const addTorrentSource = jest.fn(async () => ({ id: 2 }));
  await renderDashboard({ addTorrentSource });
  await act(async () => tree.root.findByProps({ accessibilityLabel: 'Add' }).props.onPress());
  const modal = tree.root.findAllByType(Modal).find((node: any) => node.props.visible);
  const sheet = modal.findByType(ScrollView);
  expect(sheet.props.keyboardShouldPersistTaps).toBe('handled');
  const source = 'magnet:?xt=urn:btih:1234';
  await act(async () => sheet.findAllByType(TextInput)[0].props.onChangeText(source));
  const high = highPriorityButton(sheet);
  await act(async () => high.props.onPress());
  expect(high.props.accessibilityState.selected).toBe(true);
  const submit = sheet.findByProps({ accessibilityLabel: 'Add to queue' });
  expect(submit.props.disabled).toBe(false);
  await act(async () => submit.props.onPress());
  expect(addTorrentSource).toHaveBeenCalledWith(source, expect.objectContaining({ priority: 50 }));
  expect(modal.props.visible).toBe(false);
});

test('on a phone the Marquee tab bar is a floating pill below the content, with 48 pt tabs', async () => {
  mockLayout = 'marquee';
  await renderDashboard();
  const tablist = tree.root.find((n: any) => n.props.accessibilityRole === 'tablist');
  const bar = flat(tablist.props.style);
  expect(bar).toMatchObject({ borderRadius: 999, backgroundColor: theme.panel, borderColor: theme.border, marginHorizontal: 16 });
  // The bar is the last thing in the screen before the add sheet, below the queue.
  const order = tree.root.findAll((n: any) => n.props.accessibilityRole === 'tablist' || typeof n.props.refreshControl !== 'undefined', { deep: true });
  expect(order[order.length - 1].props.accessibilityRole).toBe('tablist');
  const tabs = tablist.findAll((n: any) => n.props.accessibilityRole === 'tab' && typeof n.props.onPress === 'function');
  expect(tabs).toHaveLength(3);
  for (const tab of tabs) expect(flat(tab.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
  const selected = tabs.find((tab: any) => tab.props.accessibilityState.selected);
  expect(flat(selected.props.style).backgroundColor).toBe(theme.panelAlt);
  expect(flat(selected.findByType(Text).props.style).color).toBe('#A5A8FF');
});

test('the default layout keeps its top tab strip', async () => {
  await renderDashboard();
  const tablist = tree.root.find((n: any) => n.props.accessibilityRole === 'tablist');
  expect(flat(tablist.props.style).borderRadius).toBeUndefined();
  const order = tree.root.findAll((n: any) => n.props.accessibilityRole === 'tablist' || typeof n.props.refreshControl !== 'undefined', { deep: true });
  expect(order[0].props.accessibilityRole).toBe('tablist');
});

test('Marquee raises action targets and stretches only the full-size primary button', async () => {
  mockLayout = 'marquee';
  await act(async () => { tree = create(<>
    <ActionButton label="Primary" onPress={jest.fn()} variant="primary" />
    <ActionButton compact label="Compact" onPress={jest.fn()} variant="primary" />
    <ActionButton label="Secondary" onPress={jest.fn()} />
  </>); });
  const style = (label: string) => flat(tree.root.find((n: any) => n.props?.accessibilityLabel === label && typeof n.props?.onPress === 'function').props.style);
  expect(style('Primary')).toMatchObject({ alignSelf: 'stretch', minHeight: 48, borderRadius: 8, backgroundColor: theme.accent });
  for (const label of ['Compact', 'Secondary']) {
    expect(style(label)).toMatchObject({ minWidth: 48, minHeight: 48 });
    expect(style(label).alignSelf).toBeUndefined();
  }
  await act(async () => tree.unmount());
  mockLayout = 'classic';
  await act(async () => { tree = create(<ActionButton label="Primary" onPress={jest.fn()} variant="primary" />); });
  expect(style('Primary').alignSelf).toBeUndefined();
  expect(style('Primary').borderRadius).toBe(12);
});
