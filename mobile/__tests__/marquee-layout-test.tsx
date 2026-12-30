import React from 'react';
import { Pressable, StyleSheet, Text } from 'react-native';
import { DashboardScreen, JobCard, makeStyles } from '../src/screens/DashboardScreen';
import { ActionButton } from '../src/components/ActionButton';
import { ThemeSwitcher } from '../src/components/ThemeSwitcher';
import { useNzbd } from '../src/hooks/useNzbd';
import { LayoutPreference, resolveTheme } from '../src/theme';
import { JobSummary } from '../src/api/types';
import { queueSectionKey } from '../src/queueSections';
const { act, create } = require('react-test-renderer');

// The Marquee layout is presentation only: these tests pin what it changes
// (tab bar container, status badges, primary buttons) and that the default
// layout renders none of it.

let mockLayout: LayoutPreference = 'classic';
jest.mock('../src/hooks/useNzbd');
jest.mock('expo-secure-store', () => ({ isAvailableAsync: jest.fn(async () => false), getItemAsync: jest.fn(), setItemAsync: jest.fn() }));
jest.mock('../src/theme', () => {
  const actual = jest.requireActual('../src/theme');
  return { ...actual,
    useTheme: () => actual.resolveTheme('dark', 'dark', 'marquee'),
    useLayout: () => mockLayout,
    useDisplayPreferences: () => ({ layout: mockLayout, preference: 'dark', palette: 'marquee', setLayout: jest.fn(), setPreference: jest.fn(), setPalette: jest.fn() }) };
});
jest.mock('react-native-safe-area-context', () => ({ SafeAreaView: require('react-native').View }));

const theme = resolveTheme('dark', 'dark', 'marquee');
const styles = makeStyles(theme);
let tree: any;
afterEach(async () => { if (tree) await act(async () => tree.unmount()); tree = undefined; mockLayout = 'classic'; });

function job(id: number, status: JobSummary['status'], extra: Partial<JobSummary> = {}): JobSummary {
  return { id, name: `Job ${id}`, status, size_bytes: 1000, downloaded_bytes: 400, total_articles: 10, done_articles: 4, rate_bps: 0, ...extra } as JobSummary;
}
function card(j: JobSummary) {
  return <JobCard job={j} index={0} total={1} expanded={false} busy={false}
    onToggle={jest.fn()} onAction={jest.fn()} onDelete={jest.fn()} onPriorityChange={jest.fn()} onSeedOptions={jest.fn()}
    movable={false} sectionKey={queueSectionKey(j)} sectionLabel="Test" styles={styles} tone={{ accent: theme.accent, background: 'rgba(1, 2, 3, 0.1)' }} />;
}
const flat = (style: any) => StyleSheet.flatten(typeof style === 'function' ? style({ pressed: false }) : style);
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

async function renderDashboard() {
  (useNzbd as jest.Mock).mockImplementation(() => ({ snapshot: { jobs: [job(1, 'downloading')], status: null }, connectionState: 'live', busyKey: null }));
  const props = { config: { baseUrl: 'http://test', username: '', password: '', token: '' }, onEditConnection: jest.fn() };
  await act(async () => { tree = create(<DashboardScreen {...props} />); });
}

test('the open Display picker follows layout changes with the Marquee palette active', async () => {
  await act(async () => { tree = create(<ThemeSwitcher compact />); });
  const trigger = () => tree.root.findByProps({ accessibilityLabel: 'Display settings' });
  await act(async () => trigger().props.onPress());

  for (const layout of ['classic', 'marquee', 'plex', 'theater'] as const) {
    mockLayout = layout;
    await act(async () => tree.update(<ThemeSwitcher compact />));
    const buttons = tree.root.findAllByType(Pressable);
    const choices = buttons.filter((button: any) => button.props.accessibilityState?.selected !== undefined);
    const done = buttons.find((button: any) => button.findAllByType(Text).some((t: any) => t.props.children === 'Done'));
    expect(choices.length).toBeGreaterThan(0);
    if (layout === 'marquee') {
      for (const button of [trigger(), done, ...choices]) {
        expect(flat(button.props.style)).toMatchObject({ minWidth: 48, minHeight: 48 });
      }
    } else {
      expect(flat(trigger().props.style).minHeight).toBe(34);
      expect(flat(done.props.style).minHeight).toBe(38);
      for (const choice of choices) expect(flat(choice.props.style).minHeight).toBe(36);
    }
  }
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
