import * as DocumentPicker from 'expo-document-picker';
import { File } from 'expo-file-system';
import { Fragment, useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import {
  Alert,
  Modal,
  Pressable,
  RefreshControl,
  ScrollView,
  StyleSheet,
  Switch,
  Text,
  TextInput,
  useWindowDimensions,
  View,
} from 'react-native';
import { SafeAreaView } from 'react-native-safe-area-context';

import {
  criticalStorage,
  diskGuardMessage,
  formatBytes,
  formatDuration,
  isJobPaused,
  jobEta,
  jobProgress,
  jobStatusKey,
  jobStatusLabel,
  storageEvidenceLabel,
  storageUsage,
} from '../api/format';
import {
  AddNzbOptions,
  AddTorrentOptions,
  ConnectionConfig,
  ConnectionState,
  JobSummary,
  StoragePath,
  StatusDto,
} from '../api/types';
import { NzbdClient } from '../api/client';
import { FailureKeepControl } from '../components/FailureKeepControl';
import { DeliveryLifecyclePanel } from '../components/DeliveryLifecyclePanel';
import { deliveryReference } from '../deliveryTiming';
import { ActionButton } from '../components/ActionButton';
import { DisplaySheet, DisplayTrigger } from '../components/ThemeSwitcher';
import { useNzbd } from '../hooks/useNzbd';
import { QueueSectionKey, sectionQueueJobs, sectionTotals, isPostProcessingSection } from '../queueSections';
import { DOWNLOAD_PRIORITIES, downloadPriorityLabel } from '../priority';
import { marqueeTarget, Theme, useDisplayPreferences, useLayout, useTheme } from '../theme';
import { STATUS_VOCABULARY, jobStatusKind, statusKindColor } from '../statusVocabulary';
import { useCollapsedSections } from '../storage/queuePreferences';
import { SeedPolicyEditor } from '../components/SeedPolicyEditor';
import { controlPendingLabel, controlPendingText } from '../controlPending';
import { acquisitionStatus, torrentDisplayPhase, torrentStatus, torrentPrimaryAction, seedPolicyText, seedStopText, isTorrentAcquisition, isSeedTorrent } from '../torrentPresentation';
import { canRetryFetchNow, urlFetchDetail, useNow } from '../urlFetchPresentation';
import { HistoryView } from './HistoryView';
import { LogsView } from './LogsView';
import { holdAction } from '../holdAction';
import { holdDeadlineText, holdHeadline } from '../holdPresentation';
import { QUEUE_LANES, QueueLane, laneNotice, lanePaused, laneToggleAction, laneToggleLabel, pausedIndicator } from '../queueLanes';
import { StorageIoState, StorageIoStore, createStorageIoStore, storageIoBars, storageIoText, storageKey } from '../storageIo';

/** For a hook (or test double) that supplies no I/O store. */
const noStorageIo = createStorageIoStore();

type AppSection = 'queue' | 'history' | 'logs';

interface Props {
  config: ConnectionConfig;
  onEditConnection: () => void;
}

export function DashboardScreen({ config, onEditConnection }: Props) {
  const theme = useTheme();
  const { layout } = useDisplayPreferences();
  const styles = useMemo(() => makeStyles(theme), [theme]);
  const { width } = useWindowDimensions();
  const wide = width >= 820;
  const [addOpen, setAddOpen] = useState(false);
  const [displayOpen, setDisplayOpen] = useState(false);
  const [expanded, setExpanded] = useState<number | null>(null);
  const [seedEditor, setSeedEditor] = useState<number | null>(null);
  const [seedExplanation, setSeedExplanation] = useState<string | null>(null);
  const { collapsed, toggle: toggleCollapsed } = useCollapsedSections();
  const lifecycleClient = useMemo(() => new NzbdClient(config), [config]);
  const activeConfig = useRef<Props['config'] | null>(config);
  activeConfig.current = config;
  useEffect(() => { activeConfig.current = config; return () => { activeConfig.current = null; }; }, [config]);
  const [notice, setNotice] = useState<string | null>(null);
  const [activeSection, setActiveSection] = useState<AppSection>('queue');
  const {
    snapshot,
    connectionState,
    error,
    busyKey,
    lastUpdated,
    storageIo,
    refresh,
    queueAction,
    jobAction,
    setJobPriority,
    setSeedPolicy,
    addNzb,
    addTorrentFile,
    addTorrentSource,
  } = useNzbd(config);

  const status = snapshot?.status;
  const jobs = snapshot?.jobs ?? [];
  const seedJob = jobs.find((job) => job.id === seedEditor
    && ['seeding', 'paused_seed'].includes(torrentDisplayPhase(job) ?? ''));
  useEffect(() => { if (snapshot && seedEditor != null && !seedJob) setSeedEditor(null); }, [snapshot, seedEditor, seedJob]);
  const jobSections = useMemo(() => sectionQueueJobs(jobs), [jobs]);
  const mutateJob = async (
    job: JobSummary,
    action:
      | 'pause'
      | 'resume'
      | 'delete'
      | 'delete-files'
      | 'move-top'
      | 'move-up'
      | 'move-down'
      | 'move-bottom'
      | 'retry-fetch',
  ) => {
    try {
      const result = await jobAction(job.id, action);
      if (activeConfig.current !== config) return;
      if (result.message) setNotice(result.message);
      if (action === 'retry-fetch') setNotice(`Retrying the NZB fetch for ${job.name}.`);
      if (result.seedOptions != null) {
        setExpanded(result.seedOptions); setSeedExplanation(result.message ?? null); setSeedEditor(result.seedOptions);
      }
      if (action === 'delete' || action === 'delete-files') {
        setExpanded(null);
        setNotice(result.parked ? `${job.name} removed. It can be restored from history.` : `${job.name} removed.`);
      }
    } catch {
      // The hook owns the visible error banner.
    }
  };

  const confirmDelete = (job: JobSummary) => {
    const choices = isSeedTorrent(job)
      ? [
          { text: 'Cancel', style: 'cancel' as const },
          { text: 'Keep files', onPress: () => void mutateJob(job, 'delete') },
          { text: 'Delete files', style: 'destructive' as const, onPress: () => void mutateJob(job, 'delete-files') },
        ]
      : [
          { text: 'Cancel', style: 'cancel' as const },
          { text: 'Remove', style: 'destructive' as const, onPress: () => void mutateJob(job, 'delete') },
        ];
    Alert.alert(
      'Remove this job?',
      isSeedTorrent(job)
        ? `Remove “${job.name}”? Choose whether its payload is retained.`
        : isTorrentAcquisition(job) ? `Remove “${job.name}” from the acquisition queue? Its separate seed source is unchanged.`
        : `Remove “${job.name}” from the queue? Downloaded files are left in place.`,
      choices,
    );
  };

  const mutatePriority = async (job: JobSummary, priority: number) => {
    if (priority === job.priority) return;
    try {
      await setJobPriority(job.id, priority);
      setNotice(`${job.name} is now ${downloadPriorityLabel(priority).toLowerCase()} priority.`);
    } catch {
      // The hook owns the visible error banner.
    }
  };

  const toggleLane = async (lane: QueueLane) => {
    if (!status) return;
    const action = laneToggleAction(lane, lanePaused(status, lane));
    try {
      await queueAction(action);
      setNotice(laneNotice(action));
    } catch {
      // The hook owns the visible error banner.
    }
  };

  const submitNzb = async (file: File, options: AddNzbOptions) => {
    const result = await addNzb(file, options);
    setAddOpen(false);
    setNotice(`Added ${options.name} as job #${result.id}.`);
  };

  const submitTorrentFile = async (file: File, options: AddTorrentOptions) => {
    const result = await addTorrentFile(file, options);
    setAddOpen(false);
    setNotice(`Added torrent as job #${result.id}.`);
  };

  const submitTorrentSource = async (uri: string, options: AddTorrentOptions) => {
    const result = await addTorrentSource(uri, options);
    setAddOpen(false);
    setNotice(`Added torrent as job #${result.id}.`);
  };

  const plexBottom = layout === 'plex' && !wide;
  // Marquee: a floating pill tab bar at the bottom of a phone, a centred pill
  // at the top on a wide screen (contract §4).
  const marquee = layout === 'marquee';
  const marqueeBottom = marquee && !wide;
  const bottomTabs = plexBottom || marqueeBottom;
  const sectionTabs = (
    <View
      accessibilityRole="tablist"
      style={[
        styles.tabs,
        layout === 'theater' && styles.tabsTheater,
        layout === 'plex' && wide && styles.tabsPlexWide,
        plexBottom && styles.tabsPlexBottom,
        marquee && styles.tabsMarquee,
        marquee && wide && styles.tabsMarqueeTop,
      ]}
    >
      {(['queue', 'history', 'logs'] as AppSection[]).map((section) => (
        <Pressable
          accessibilityRole="tab"
          accessibilityState={{ selected: activeSection === section }}
          key={section}
          onPress={() => setActiveSection(section)}
          style={({ pressed }) => [
            styles.tab,
            layout === 'theater' && styles.tabTheater,
            layout === 'plex' && styles.tabPlex,
            marquee && styles.tabMarquee,
            activeSection === section && (marquee ? styles.tabSelectedMarquee : styles.tabSelected),
            pressed && styles.pressed,
          ]}
        >
          <Text
            style={[
              styles.tabText,
              marquee && styles.tabTextMarquee,
              activeSection === section && (marquee ? styles.tabTextSelectedMarquee : styles.tabTextSelected),
            ]}
          >
            {section[0].toUpperCase() + section.slice(1)}
          </Text>
        </Pressable>
      ))}
    </View>
  );

  // Wrapped actions and volume rows can fill even a portrait phone. Keep
  // only navigation fixed and let the queue own all vertical scrolling.
  const scrollHeader = marquee && activeSection === 'queue';
  const header = (
    <>
      <View style={[styles.header, layout === 'theater' && styles.headerTheater]}>
        <View style={styles.brandRow}>
          <View style={styles.brandMark}>
            <Text style={styles.brandMarkText}>n</Text>
          </View>
          <View style={styles.brandText}>
            <Text style={styles.brand}>runner</Text>
            <View style={styles.connectionRow}>
              <View
                style={[
                  styles.connectionDot,
                  connectionColor(connectionState, theme),
                ]}
              />
              <Text numberOfLines={1} style={styles.serverName}>
                {connectionLabel(connectionState)} · {config.baseUrl}
              </Text>
            </View>
          </View>
        </View>
        <View style={styles.headerActions}>
          <DisplayTrigger compact onPress={() => setDisplayOpen(true)} />
          {activeSection === 'queue' ? (
            QUEUE_LANES.map(({ lane, name }) => {
              const paused = !!status && lanePaused(status, lane);
              return (
                <ActionButton
                  accessibilityLabel={laneToggleLabel(lane, paused)}
                  compact
                  disabled={!status || busyKey !== null}
                  key={lane}
                  label={`${paused ? '\u25B6' : '\u23F8'} ${name}`}
                  loading={busyKey === `queue:${laneToggleAction(lane, paused)}`}
                  onPress={() => void toggleLane(lane)}
                  variant={paused ? 'latched' : 'secondary'}
                />
              );
            })
          ) : null}
          <ActionButton compact label="Add" onPress={() => setAddOpen(true)} variant="primary" />
          <ActionButton compact label="Server" onPress={onEditConnection} variant="ghost" />
        </View>
      </View>
    </>
  );
  // A refresh can clear an action error before someone at the bottom of the
  // queue could scroll back. Show feedback outside the moving job list.
  // Use one fixed action row even if both messages arrive at once. The
  // platform dialog can show the entire job name and error at any text size.
  const feedback = marquee ? (error || notice) && (
    <View style={[error ? styles.errorBanner : styles.notice, styles.feedbackBar]}>
      <Pressable
        accessibilityRole="button"
        accessibilityLabel="View full messages"
        accessibilityHint={[error, notice].filter(Boolean).join('\n')}
        onPress={() => Alert.alert('Messages', [error, notice].filter(Boolean).join('\n\n'))}
        style={styles.messageButton}
      >
        <Text accessibilityLiveRegion="polite" numberOfLines={1} style={error ? styles.retryText : styles.noticeText}>
          {error || notice}
        </Text>
        <Text numberOfLines={1} style={error ? styles.retryText : styles.noticeText}>Details</Text>
      </Pressable>
      {error ? (
        <Pressable accessibilityRole="button" style={styles.retryTarget} onPress={() => void refresh()}>
          <Text numberOfLines={1} style={styles.retryText}>Retry</Text>
        </Pressable>
      ) : null}
      {notice ? (
        <Pressable accessibilityRole="button" accessibilityLabel="Dismiss message"
          onPress={() => setNotice(null)} style={styles.retryTarget}>
          <Text style={styles.noticeText}>×</Text>
        </Pressable>
      ) : null}
    </View>
  ) : (
    <>
      {error ? (
        <View style={styles.errorBanner}>
          <Text accessibilityLiveRegion="polite" style={styles.errorText}>
            {error}
          </Text>
          <Pressable accessibilityRole="button" onPress={() => void refresh()}>
            <Text style={styles.retryText}>Retry</Text>
          </Pressable>
        </View>
      ) : null}
      {notice ? (
        <Pressable
          accessibilityRole="button"
          accessibilityLabel="Dismiss message"
          onPress={() => setNotice(null)}
          style={styles.notice}
        >
          <Text accessibilityLiveRegion="polite" style={styles.noticeText}>
            {notice}
          </Text>
        </Pressable>
      ) : null}
    </>
  );
  const guard = activeSection === 'queue' && status ? <GuardBanner status={status} styles={styles} /> : null;
  const overview = activeSection === 'queue' && status ? (
    <View style={styles.overviewDock}>
      <Overview status={status} storageIo={storageIo ?? noStorageIo} styles={styles} wide={wide} />
    </View>
  ) : null;
  const contentStyle = wide ? [styles.content, styles.contentWide] : styles.content;
  const QueueContent = marquee ? View : Fragment;
  const contentProps = marquee ? { style: contentStyle } : {};

  return (
    <SafeAreaView style={styles.safe} edges={['top', 'left', 'right']}>
      {seedJob ? <SeedPolicyEditor key={seedJob.id} job={seedJob} busy={busyKey !== null}
        explanation={seedExplanation} onClose={() => { setSeedEditor(null); setSeedExplanation(null); }} onSave={async (body) => {
          await setSeedPolicy(seedJob.id, body);
          if (activeConfig.current !== config) return;
          setNotice('Seeding policy saved. Stopped torrents stay stopped until you start them.');
          setSeedEditor(null);
        }} /> : null}
      {!scrollHeader && header}
      {feedback}
      {!scrollHeader && guard}
      {!bottomTabs ? sectionTabs : null}
      {!scrollHeader && overview}

      {activeSection === 'queue' ? (
        <ScrollView
          contentContainerStyle={marquee ? undefined : contentStyle}
          refreshControl={
            <RefreshControl
              onRefresh={() => void refresh()}
              refreshing={connectionState === 'connecting'}
              tintColor={theme.accent}
            />
          }
          style={styles.queueScroll}
        >
          {marquee && header}
          {marquee && guard}
          {marquee && overview}
          <QueueContent {...contentProps}>
            <View style={[styles.dashboard, wide && styles.dashboardWide]}>
              <View style={styles.queueColumn}>
                <View style={styles.sectionHeading}>
                  <View>
                    <Text style={styles.eyebrow}>QUEUE</Text>
                    <Text style={styles.sectionTitle}>
                      {jobs.length === 1 ? '1 job' : `${jobs.length} jobs`}
                    </Text>
                  </View>
                  <Text style={styles.updated}>
                    {lastUpdated ? `updated ${formatAge(lastUpdated)}` : 'connecting…'}
                  </Text>
                </View>

                {jobs.length === 0 ? (
                  <View style={styles.empty}>
                    <Text style={styles.emptyTitle}>{snapshot ? 'Queue is empty' : 'Loading queue'}</Text>
                    <Text style={styles.emptyText}>
                      {snapshot
                        ? 'Pick an NZB or torrent, or paste a magnet link, to start a download.'
                        : 'Waiting for the first snapshot from Runner.'}
                    </Text>
                    {snapshot ? (
                      <ActionButton label="Add a download" onPress={() => setAddOpen(true)} variant="primary" />
                    ) : null}
                  </View>
                ) : (
                  <View style={styles.jobList}>
                    {jobSections.map(({ definition, jobs: sectionJobs }) => {
                      const tone = queueSectionTone(definition.key, theme);
                      const hidden = collapsed.includes(definition.key);
                      const totals = sectionTotals(sectionJobs);
                      const summary = definition.key === 'seeding'
                        ? `↑ ${formatBytes(totals.uploadRate, '/s')} · ${formatBytes(totals.uploaded)} uploaded`
                        : definition.collapsible ? `${formatBytes(totals.size)}${definition.key === 'completed' ? ' · files kept' : ''}` : '';
                      return (
                        <View key={definition.key} style={styles.queueGroup}>
                          <Pressable accessibilityRole={definition.collapsible ? 'button' : 'header'}
                            accessibilityLabel={`${definition.label}, ${sectionJobs.length} jobs${summary ? ', ' + summary : ''}`}
                            accessibilityState={definition.collapsible ? { expanded: !hidden } : undefined}
                            onPress={definition.collapsible ? () => toggleCollapsed(definition.key) : undefined}
                            style={[styles.queueGroupHeading, definition.collapsible && { minHeight: 44 }]}>
                            {definition.collapsible ? <Text style={styles.queueGroupTitle}>{hidden ? '▸' : '▾'}</Text> : null}
                            <View style={[styles.queueGroupAccent, { backgroundColor: tone.accent }]} />
                            <Text style={styles.queueGroupTitle}>{definition.label}</Text>
                            <Text style={styles.queueGroupCount}>{sectionJobs.length}</Text>
                            {summary ? <Text style={styles.metaText}>{summary}</Text> : null}
                          </Pressable>
                          {!hidden ? <View style={styles.queueGroupJobs}>
                            {sectionJobs.map(({ job, index }) => (
                              <JobCard
                                client={lifecycleClient}
                                busy={busyKey !== null}
                                expanded={expanded === job.id}
                                index={index}
                                job={job}
                                key={job.id}
                                movable={definition.ordered && torrentDisplayPhase(job) !== 'failed'}
                                onAction={(action) => void mutateJob(job, action)}
                                onDelete={() => confirmDelete(job)}
                                onSeedOptions={() => { setSeedExplanation(null); setSeedEditor(job.id); }}
                                onPriorityChange={(priority) => void mutatePriority(job, priority)}
                                onToggle={() => setExpanded(expanded === job.id ? null : job.id)}
                                sectionKey={definition.key}
                                sectionLabel={definition.label}
                                styles={styles}
                                tone={tone}
                                total={jobs.length}
                              />
                            ))}
                          </View> : null}
                        </View>
                      );
                    })}
                  </View>
                )}
              </View>

              {wide && status ? (
                <View style={styles.sidebar}>
                  <ServerList status={status} styles={styles} />
                </View>
              ) : null}
            </View>
            {!wide && status ? <ServerList status={status} styles={styles} /> : null}
          </QueueContent>
        </ScrollView>
      ) : activeSection === 'history' ? (
        <HistoryView config={config} />
      ) : (
        <LogsView config={config} />
      )}

      {bottomTabs ? (
        <SafeAreaView edges={['bottom', 'left', 'right']} style={marqueeBottom ? styles.marqueeBottomSafe : styles.plexBottomSafe}>
          {sectionTabs}
        </SafeAreaView>
      ) : null}

      <DisplaySheet open={displayOpen} onClose={() => setDisplayOpen(false)} />
      <AddNzbModal
        busy={busyKey === 'add'}
        onClose={() => setAddOpen(false)}
        onSubmit={submitNzb}
        onSubmitTorrentFile={submitTorrentFile}
        onSubmitTorrentSource={submitTorrentSource}
        open={addOpen}
      />
    </SafeAreaView>
  );
}

function Overview({
  status,
  storageIo: storageIoStore,
  styles,
  wide,
}: {
  status: StatusDto;
  storageIo: StorageIoStore;
  styles: ReturnType<typeof makeStyles>;
  wide: boolean;
}) {
  const pausedText = pausedIndicator(status);
  const eta = status.download_paused
    ? 'paused'
    : status.download_rate_bps > 0
      ? formatDuration(status.remaining_bytes / status.download_rate_bps)
      : '—';
  // Subscribed here so the once-a-second graph update re-renders only this block.
  const storageIo = useSyncExternalStore(storageIoStore.subscribe, storageIoStore.get);
  const volumes = status.storage ?? [];
  const critical = criticalStorage(volumes);
  const criticalUsage = critical ? storageUsage(critical) : null;
  return (
    <View style={styles.overviewBlocks}>
      <View style={styles.queueSummaryBlock}>
        <Text style={styles.overviewBlockTitle}>Queue</Text>
        {pausedText ? <Text style={styles.queuePausedText}>{pausedText}</Text> : null}
        <View style={[styles.queueSummaryGrid, wide && styles.queueSummaryGridWide]}>
          <SummaryMetric
            label="Speed"
            styles={styles}
            value={formatBytes(status.download_rate_bps, '/s')}
            wide={wide}
          />
          <SummaryMetric
            label="Remaining"
            styles={styles}
            value={formatBytes(status.remaining_bytes)}
            wide={wide}
          />
          <SummaryMetric label="Time left" styles={styles} value={eta} wide={wide} />
          <SummaryMetric
            label="Active / queued"
            styles={styles}
            value={`${status.jobs_downloading} / ${status.jobs_queued}`}
            wide={wide}
          />
        </View>
      </View>

      <View style={styles.storageBlock}>
        <View style={styles.storageBlockHeading}>
          <Text style={styles.overviewBlockTitle}>Storage volumes</Text>
          <View style={styles.storageLegend}>
            <View style={[styles.storageLegendSwatch, styles.storageLegendWrite]} />
            <Text style={styles.storageLegendText}>write</Text>
            <View style={[styles.storageLegendSwatch, styles.storageLegendRead]} />
            <Text style={styles.storageLegendText}>read</Text>
          </View>
          <Text numberOfLines={1} style={styles.storageCritical}>
            {criticalUsage && critical ? `critical: ${critical.name || critical.label}` : 'measuring volumes…'}
          </Text>
        </View>
        {volumes.length > 0 ? (
          <View style={styles.storageList}>
            {volumes.map((volume, index) => (
              <StorageVolume
                critical={criticalUsage !== null && volume === critical}
                io={storageIo.latest[storageKey(volume, index)]}
                ioSeries={storageIo.history[storageKey(volume, index)]}
                key={`${volume.path}:${index}`}
                storage={volume}
                styles={styles}
                wide={wide}
              />
            ))}
          </View>
        ) : (
          <Text style={styles.storageEmpty}>Waiting for filesystem capacity readings.</Text>
        )}
      </View>
    </View>
  );
}

function SummaryMetric({
  label,
  value,
  styles,
  wide,
}: {
  label: string;
  value: string;
  styles: ReturnType<typeof makeStyles>;
  wide: boolean;
}) {
  return (
    <View style={[styles.summaryMetric, wide && styles.summaryMetricWide]}>
      <Text style={styles.summaryMetricLabel}>{label}</Text>
      <Text adjustsFontSizeToFit numberOfLines={1} style={styles.summaryMetricValue}>
        {value}
      </Text>
    </View>
  );
}

function StorageVolume({
  storage,
  critical,
  io,
  ioSeries,
  styles,
  wide,
}: {
  storage: StoragePath;
  critical: boolean;
  io: StorageIoState['latest'][string];
  ioSeries: StorageIoState['history'][string] | undefined;
  styles: ReturnType<typeof makeStyles>;
  wide: boolean;
}) {
  const usage = storageUsage(storage);
  const tone = usage
    ? usage.usedPercent >= 95
      ? 'danger'
      : usage.usedPercent >= 85
        ? 'warning'
        : undefined
    : undefined;
  const percent = usage ? Math.round(usage.usedPercent) : null;
  const fillWidth = `${usage?.usedPercent ?? 0}%` as `${number}%`;
  const capacity = usage
    ? `${formatBytes(usage.usedBytes)} used / ${formatBytes(usage.totalBytes)} total`
    : 'capacity unavailable';
  // A phone row shares its width with the graph; the percent above already
  // says used, so the short form is enough there.
  const capacityShort = usage
    ? `${formatBytes(usage.usedBytes)} / ${formatBytes(usage.totalBytes)}`
    : 'capacity unavailable';

  return (
    <View
      accessibilityLabel={`${storageEvidenceLabel(storage)}, ${storage.path}, ${percent === null ? 'capacity unavailable' : `${percent} percent used, ${capacity}`}`}
      style={[
        styles.storageRow,
        wide ? styles.storageRowWide : styles.storageRowPhone,
        critical && styles.storageRowCritical,
      ]}
    >
      <View style={styles.storageCap}>
      <View style={styles.storageTop}>
        <Text numberOfLines={1} style={styles.storageLabel}>
          {storageEvidenceLabel(storage)}
        </Text>
        <Text
          style={[
            styles.storagePercent,
            tone === 'warning' && styles.storageTextWarning,
            tone === 'danger' && styles.storageTextDanger,
          ]}
        >
          {percent === null ? 'measuring…' : `${percent}%`}
        </Text>
      </View>
      <Text numberOfLines={1} style={styles.storagePath}>
        {storage.path || '—'}
      </Text>
      <View
        accessibilityRole="progressbar"
        accessibilityValue={percent === null ? undefined : { min: 0, max: 100, now: percent }}
        style={styles.storageTrack}
      >
        <View
          style={[
            styles.storageFill,
            { width: fillWidth },
            tone === 'warning' && styles.storageFillWarning,
            tone === 'danger' && styles.storageFillDanger,
          ]}
        />
      </View>
      <Text numberOfLines={1} style={styles.storageCapacity}>
        {wide ? capacity : capacityShort}
      </Text>
      </View>
      <StorageIoGraph io={io} series={ioSeries} styles={styles} wide={wide} />
    </View>
  );
}

/** The last three minutes of writes (filled bars) and reads (marks), with the current rates beside it. */
function StorageIoGraph({
  io,
  series,
  styles,
  wide,
}: {
  io: StorageIoState['latest'][string];
  series: StorageIoState['history'][string] | undefined;
  styles: ReturnType<typeof makeStyles>;
  wide: boolean;
}) {
  const text = storageIoText(io);
  const { bars, peak } = storageIoBars(series);
  return (
    <View
      accessibilityLabel={`I/O, last 3 minutes. ${text.quiet ? text.write : `${text.write}, ${text.read}`}. ${text.describe}`}
      style={[styles.storageIo, wide ? styles.storageIoBelow : styles.storageIoBeside]}
    >
      <View style={styles.storageIoPlot}>
        {peak !== null ? (
          <>
            {bars.map((bar, index) => (
              <View key={index} style={styles.storageIoColumn}>
                {bar.write !== null ? (
                  <View style={[styles.storageIoWrite, { height: `${Math.max(bar.write * 100, bar.write > 0 ? 4 : 0)}%` }]} />
                ) : null}
                {bar.read !== null && bar.read > 0 ? (
                  <View style={[styles.storageIoRead, { bottom: `${Math.min(bar.read * 100, 96)}%` }]} />
                ) : null}
              </View>
            ))}
            <Text numberOfLines={1} style={styles.storageIoScale}>{peak > 0 ? formatBytes(peak, '/s') : 'idle'}</Text>
          </>
        ) : null}
      </View>
      <View style={[styles.storageIoRates, !wide && styles.storageIoRatesBeside, text.quiet && styles.storageIoRatesQuiet]}>
        {wide ? (
          <>
            <Text numberOfLines={1} style={styles.storageIoRate}>{text.write}</Text>
            {text.quiet ? null : <Text numberOfLines={1} style={styles.storageIoRate}>{text.read}</Text>}
          </>
        ) : (
          <Text numberOfLines={1} style={styles.storageIoRate}>{text.compact}</Text>
        )}
      </View>
    </View>
  );
}

export function JobCard({
  client,
  job,
  index,
  total,
  expanded,
  busy,
  onToggle,
  onAction,
  onDelete,
  onPriorityChange,
  onSeedOptions,
  movable,
  sectionKey,
  sectionLabel,
  styles,
  tone,
}: {
  client?: NzbdClient;
  job: JobSummary;
  index: number;
  total: number;
  expanded: boolean;
  busy: boolean;
  onToggle: () => void;
  onAction: (
    action: 'pause' | 'resume' | 'move-top' | 'move-up' | 'move-down' | 'move-bottom' | 'retry-fetch',
  ) => void;
  onDelete: () => void;
  onPriorityChange: (priority: number) => void;
  onSeedOptions: () => void;
  movable: boolean;
  sectionKey: QueueSectionKey;
  sectionLabel: string;
  styles: ReturnType<typeof makeStyles>;
  tone: QueueSectionTone;
}) {
  const progress = jobProgress(job);
  const statusKey = jobStatusKey(job.status);
  const hold = job.control?.lifecycle === 'held' ? job.control : undefined;
  const canPause = !hold && ['queued', 'downloading', 'fetching'].includes(statusKey);
  const canResume = isJobPaused(job.status) && !hold;
  const heldAction = holdAction(hold);
  const phase = torrentDisplayPhase(job);
  const torrentAction = torrentPrimaryAction(job);
  const seed = phase === 'seeding' || phase === 'paused_seed';
  const acquisition = isTorrentAcquisition(job);
  const postProcessing = !isSeedTorrent(job) && isPostProcessingSection(sectionKey);
  const pendingLabel = controlPendingLabel(job);
  const acquisitionLabel = acquisitionStatus(job);
  const showStatus = !!pendingLabel || !!acquisitionLabel || !!phase || ['waiting', 'attention', 'paused'].includes(sectionKey);
  // An NZB URL job has no bytes until its NZB arrives: no bar, and the card
  // says why it is waiting instead (urlFetchDetail).
  const fetchingNzb = statusKey === 'fetching' && !phase && !acquisition;
  const fetchingAcquisition = statusKey === 'fetching' && acquisition;
  const now = useNow(30_000, fetchingNzb || !!hold);
  const showProgress = !fetchingNzb && !fetchingAcquisition && !postProcessing && !seed && !['fetching_source', 'fetching_metadata', 'failed', 'missing_files'].includes(phase ?? '');
  const statusText = pendingLabel ?? (hold ? 'held' : job.verification && job.status !== 'paused' ? 'Verifying recovery' : acquisitionLabel ?? (phase ? torrentStatus(job) : jobStatusLabel(job.status, job.ready)));
  // Marquee: every row leads with the vocabulary badge (icon + label +
  // colour); the job's own wording follows when it says something more.
  const theme = useTheme();
  const marquee = useLayout() === 'marquee';
  const kind = jobStatusKind(job);
  const badge = STATUS_VOCABULARY[kind];
  const showStatusText = showStatus && !(marquee && statusText.toLowerCase() === badge.label.toLowerCase());
  return (
    <View
      style={[
        styles.jobCard,
        styles.jobCardStage,
        { backgroundColor: marquee ? theme.panel : tone.background, borderLeftColor: tone.accent },
        marquee && styles.jobCardMarquee,
        expanded && styles.jobCardExpanded,
      ]}
    >
      <Pressable
        accessibilityRole="button"
        accessibilityState={{ expanded }}
        onPress={onToggle}
        style={({ pressed }) => [styles.jobMain, pressed && styles.pressed]}
      >
        <View style={styles.jobTopline}>
          <Text numberOfLines={2} style={styles.jobName}>
            {job.name}
          </Text>
          {showProgress ? (
            <Text style={styles.jobPercent}>{Math.floor(progress * 100)}%</Text>
          ) : null}
        </View>
        {job.kind === 'torrent' ? <Text style={styles.eyebrow}>{acquisition ? 'TORRENT ACQUISITION' : 'BITTORRENT'}</Text> : null}
        {acquisition ? <Text style={styles.metaText}>Separate seed source{job.seed_donor_job_id != null ? ` #${job.seed_donor_job_id}` : ''} · seed policy unchanged</Text> : null}
        {showProgress ? (
          <View style={styles.progressTrack}>
            <View style={[styles.progressFill, { width: `${Math.max(progress * 100, 1)}%` }]} />
          </View>
        ) : null}
        <View style={styles.jobMeta}>
          {marquee ? (
            // Part of the card's one button: not a focus stop of its own, and
            // the glyph is not read (the label says the same thing).
            <View style={styles.statusBadge}>
              <Text accessibilityElementsHidden importantForAccessibility="no" style={[styles.statusBadgeIcon, { color: statusKindColor(kind, theme) }]}>{badge.icon}</Text>
              <Text style={[styles.statusBadgeLabel, { color: statusKindColor(kind, theme) }]}>{badge.label}</Text>
            </View>
          ) : null}
          {showStatusText ? (
            <Text style={marquee ? styles.metaText : [styles.status, (statusKey === 'failed' || phase === 'missing_files' || phase === 'failed') && styles.statusFailed]}>
              {statusText}
            </Text>
          ) : null}
          {pendingLabel ? <Text style={job.controlPending?.state === 'review_required' ? styles.statusFailed : styles.metaText}>{controlPendingText(job)}</Text> : null}
          {hold ? <Text style={styles.statusFailed}>{holdHeadline(hold)}{hold.manual_pause ? ' · retries paused' : ''}</Text> : null}
          {hold && holdDeadlineText(hold, now) ? <Text style={styles.metaText}>{holdDeadlineText(hold, now)}</Text> : null}
          {job.verification ? (
            <Text style={styles.metaText}>
              Recovery verification: {job.verification.state}
              {job.verification.total_bytes > 0 ? ` · ${formatBytes(job.verification.checked_bytes)} / ${formatBytes(job.verification.total_bytes)}` : ''}
              {job.verification.reason ? ` · ${job.verification.reason}` : ''}
            </Text>
          ) : null}
          {fetchingNzb || fetchingAcquisition ? null : (
            <Text style={styles.metaText}>
              {seed ? 'Files ready' : `${formatBytes(job.downloaded_bytes)} / ${formatBytes(job.size_bytes)}`}
            </Text>
          )}
          {phase ? (
            <>
              {phase === 'downloading' ? <Text style={styles.metaText}>{formatBytes(job.rate_bps, '/s')} · ETA {jobEta(job)}</Text> : null}
              <Text style={styles.metaText}>↑ {formatBytes(job.upload_rate_bps ?? 0, '/s')} · ratio {(job.ratio ?? 0).toFixed(2)} · {job.useful_peers ?? 0} peers</Text>
              {seed ? <Text style={styles.metaText}>{formatBytes(job.uploaded_bytes ?? 0)} uploaded · {formatDuration(job.seeding_seconds ?? 0)} seeded</Text> : null}
              {phase === 'paused_seed' ? <Text style={styles.metaText}>{seedStopText(job)}</Text> : null}
              {seed ? <Text style={styles.metaText}>{seedPolicyText(job.seed_policy)}</Text> : null}
              {['storage_hold', 'failed', 'missing_files'].includes(phase) && job.torrent_error ? <Text style={styles.statusFailed}>{job.torrent_error}</Text> : null}
              {phase === 'storage_hold' ? <Text style={styles.metaText}>Downloads recover automatically when disk space is available.</Text> : null}
            </>
          ) : postProcessing ? (
            <Text style={[styles.metaText, { color: tone.accent }]}>
              {postProcessingDetail(job, sectionKey, sectionLabel)}
            </Text>
          ) : fetchingAcquisition ? <Text style={styles.metaText}>Waiting for acquisition payload</Text> : fetchingNzb ? (
            hold ? null : (
              <Text style={[styles.metaText, job.url_fetch?.attempts ? styles.statusFailed : null]}>
                {urlFetchDetail(job, now)}
              </Text>
            )
          ) : (
            <>
              <Text style={styles.metaText}>{formatBytes(job.rate_bps, '/s')}</Text>
              <Text style={styles.metaText}>ETA {jobEta(job)}</Text>
            </>
          )}
        </View>
      </Pressable>

      {expanded ? (
        <View style={styles.jobActions}>
          {client && deliveryReference(job.params) ? <DeliveryLifecyclePanel client={client} receiptId={deliveryReference(job.params)!} /> : null}
          {client && !isSeedTorrent(job) ? <FailureKeepControl client={client} jobId={job.id} /> : null}
          <View style={styles.jobFacts}>
            {job.kind !== 'torrent' ? <Fact label="Health" styles={styles} value={`${(job.health / 10).toFixed(1)}%`} /> : null}
            <Fact label="Files" styles={styles} value={`${job.files_done}/${job.files_total}`} />
            <Fact label="Priority" styles={styles} value={downloadPriorityLabel(job.priority)} />
            <Fact label="Category" styles={styles} value={job.category || '—'} />
            {isSeedTorrent(job) ? (
              <>
                {job.ready_at_unix != null && seed ? <Fact label="Files ready since" styles={styles} value={new Date(job.ready_at_unix * 1000).toLocaleString()} /> : null}
                <Fact label="Uploaded" styles={styles} value={formatBytes(job.uploaded_bytes ?? 0)} />
                <Fact label="Ratio" styles={styles} value={(job.ratio ?? 0).toFixed(2)} />
                <Fact label="Peers" styles={styles} value={String(job.useful_peers ?? 0)} />
                <Fact label="Seeding" styles={styles} value={formatDuration(job.seeding_seconds ?? 0)} />
              </>
            ) : null}
          </View>
          {movable ? <View style={styles.jobPriorityEditor}>
            <Text style={styles.inputLabel}>Download priority</Text>
            <View style={styles.priorityRow}>
              {DOWNLOAD_PRIORITIES.map(({ value, label }) => (
                <PriorityChip
                  busy={busy}
                  key={value}
                  label={label}
                  onPress={() => onPriorityChange(value)}
                  selected={job.priority === value}
                  styles={styles}
                />
              ))}
            </View>
            {job.priority >= 900 ? (
              <Text style={styles.priorityHint}>Force can download through queue pauses and quota holds.</Text>
            ) : null}
          </View> : null}
          <View style={styles.actionRow}>
            {torrentAction ? <ActionButton compact disabled={busy} label={torrentAction.label}
              onPress={() => torrentAction.action === 'seed-options' ? onSeedOptions() : onAction(torrentAction.action)} /> : null}
            {seed && torrentAction?.action !== 'seed-options' ? <ActionButton compact disabled={busy} label="Seeding options" onPress={onSeedOptions} /> : null}
            {!phase && canPause ? (
              <ActionButton compact disabled={busy} label="Pause" onPress={() => onAction('pause')} />
            ) : null}
            {!phase && canResume ? (
              <ActionButton compact disabled={busy} label="Resume" onPress={() => onAction('resume')} />
            ) : null}
            {fetchingNzb && !hold && canRetryFetchNow(job, now) ? (
              <ActionButton compact disabled={busy} label="Retry now" onPress={() => onAction('retry-fetch')} />
            ) : null}
            {!phase && heldAction ? (
              <ActionButton compact disabled={busy} label={heldAction.label} onPress={() => onAction(heldAction.action)} />
            ) : null}
            {movable ? (
              <>
                <ActionButton
                  compact
                  disabled={busy || index === 0}
                  label="Top"
                  onPress={() => onAction('move-top')}
                />
                <ActionButton
                  compact
                  disabled={busy || index === 0}
                  label="Up"
                  onPress={() => onAction('move-up')}
                />
                <ActionButton
                  compact
                  disabled={busy || index === total - 1}
                  label="Down"
                  onPress={() => onAction('move-down')}
                />
                <ActionButton
                  compact
                  disabled={busy || index === total - 1}
                  label="Bottom"
                  onPress={() => onAction('move-bottom')}
                />
              </>
            ) : null}
            <ActionButton compact disabled={busy} label="Remove" onPress={onDelete} variant="danger" />
          </View>
        </View>
      ) : null}
    </View>
  );
}

interface QueueSectionTone {
  accent: string;
  background: string;
}

const QUEUE_STAGE_ACCENTS: Partial<Record<QueueSectionKey, string>> = {
  fetching: '#42A5D5',
  torrent_metadata: '#42A5D5',
  checking: '#38A9AD',
  seeding: '#6B9F74',
  completed: '#6B9F74',
  renaming: '#A57BD8',
  verifying: '#38A9AD',
  repairing: '#DC7844',
  extracting: '#C86FA7',
  cleaning: '#6B9F74',
  moving: '#5B86D9',
  scripting: '#8D72D8',
};

function queueSectionTone(section: QueueSectionKey, theme: Theme): QueueSectionTone {
  if (section === 'waiting' || section === 'paused') return { accent: theme.textMuted, background: theme.panel };
  const accent =
    section === 'downloading'
      ? theme.success
      : (section === 'post_queued' || section === 'attention')
        ? theme.warning
        : QUEUE_STAGE_ACCENTS[section] ?? theme.accent;
  return {
    accent,
    background: colorWithAlpha(accent, theme.dark ? 0.1 : 0.055),
  };
}

function colorWithAlpha(color: string, alpha: number): string {
  const match = /^#([0-9a-f]{2})([0-9a-f]{2})([0-9a-f]{2})$/i.exec(color);
  if (!match) return color;
  const [, red, green, blue] = match;
  return `rgba(${Number.parseInt(red, 16)}, ${Number.parseInt(green, 16)}, ${Number.parseInt(blue, 16)}, ${alpha})`;
}

function postProcessingDetail(
  job: JobSummary,
  section: QueueSectionKey,
  sectionLabel: string,
): string {
  if (section === 'post_queued') return 'waiting for a post-processing slot';
  const currentStage = [...(job.stages ?? [])].reverse().find((stage) => stage.ms == null);
  if (!currentStage) return sectionLabel.toLowerCase();
  const elapsedSeconds = Math.max(0, Date.now() / 1000 - currentStage.started_at_unix);
  return `${formatDuration(elapsedSeconds)} in ${sectionLabel.toLowerCase()}`;
}

function Fact({
  label,
  value,
  styles,
}: {
  label: string;
  value: string;
  styles: ReturnType<typeof makeStyles>;
}) {
  return (
    <View style={styles.fact}>
      <Text style={styles.factLabel}>{label}</Text>
      <Text numberOfLines={1} style={styles.factValue}>
        {value}
      </Text>
    </View>
  );
}

function ServerList({
  status,
  styles,
}: {
  status: StatusDto;
  styles: ReturnType<typeof makeStyles>;
}) {
  if (status.servers.length === 0) return null;
  return (
    <View style={styles.serverPanel}>
      <Text style={styles.eyebrow}>PROVIDERS</Text>
      {status.servers.map((server) => (
        <View key={server.server} style={styles.serverRow}>
          <View style={styles.serverIdentity}>
            <View
              style={[
                styles.serverDot,
                status.blocked_servers.includes(server.server) && styles.serverDotBlocked,
              ]}
            />
            <Text numberOfLines={1} style={styles.providerName}>
              {server.name}
            </Text>
          </View>
          <Text style={styles.providerRate}>{formatBytes(server.rate_bps, '/s')}</Text>
        </View>
      ))}
    </View>
  );
}

function GuardBanner({
  status,
  styles,
}: {
  status: StatusDto;
  styles: ReturnType<typeof makeStyles>;
}) {
  let message: string | null = null;
  if (status.disk_low) {
    message = diskGuardMessage(status);
  }
  else if (status.quota_reached) message = 'Downloads are held because the configured quota was reached.';
  else if (status.blocked_servers.length > 0)
    message = `${status.blocked_servers.length} provider ${status.blocked_servers.length === 1 ? 'is' : 'are'} temporarily blocked.`;
  if (!message) return null;
  return (
    <View style={styles.guardBanner}>
      <Text style={styles.guardText}>{message}</Text>
    </View>
  );
}

function AddNzbModal({
  open,
  busy,
  onClose,
  onSubmit,
  onSubmitTorrentFile,
  onSubmitTorrentSource,
}: {
  open: boolean;
  busy: boolean;
  onClose: () => void;
  onSubmit: (file: File, options: AddNzbOptions) => Promise<void>;
  onSubmitTorrentFile: (file: File, options: AddTorrentOptions) => Promise<void>;
  onSubmitTorrentSource: (uri: string, options: AddTorrentOptions) => Promise<void>;
}) {
  const theme = useTheme();
  const styles = useMemo(() => makeStyles(theme), [theme]);
  const [asset, setAsset] = useState<DocumentPicker.DocumentPickerAsset | null>(null);
  const [name, setName] = useState('');
  const [category, setCategory] = useState('');
  const [priority, setPriority] = useState(0);
  const [paused, setPaused] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [torrentSource, setTorrentSource] = useState('');

  const pick = async () => {
    setError(null);
    const result = await DocumentPicker.getDocumentAsync({
      type: '*/*',
      copyToCacheDirectory: true,
      multiple: false,
    });
    if (result.canceled) return;
    const selected = result.assets[0];
    if (!/\.(nzb|torrent)$/i.test(selected.name)) {
      setError('Choose a file ending in .nzb or .torrent.');
      return;
    }
    setAsset(selected);
    setTorrentSource('');
    setName(selected.name.replace(/\.(nzb|torrent)$/i, ''));
  };

  const submit = async () => {
    if (!asset && !torrentSource.trim()) {
      setError('Choose an NZB or torrent file, or paste a magnet/HTTP torrent URL.');
      return;
    }
    setError(null);
    try {
      if (torrentSource.trim()) {
        await onSubmitTorrentSource(torrentSource.trim(), {
          category: category.trim() || undefined,
          priority,
          paused,
        });
      } else if (asset?.name.toLowerCase().endsWith('.torrent')) {
        await onSubmitTorrentFile(new File(asset.uri), {
          category: category.trim() || undefined,
          priority,
          paused,
        });
      } else if (asset) {
        await onSubmit(new File(asset.uri), {
          name: name.trim() || asset.name.replace(/\.nzb$/i, ''),
          category: category.trim() || undefined,
          priority,
          paused,
        });
      }
      setAsset(null);
      setName('');
      setCategory('');
      setPriority(0);
      setPaused(false);
      setTorrentSource('');
    } catch (cause) {
      setError(cause instanceof Error ? cause.message : 'Runner could not add this file.');
    }
  };

  // Keep Close visible while taller priority rows and the submit button scroll.
  const marquee = useLayout() === 'marquee';
  const Form = marquee ? ScrollView : Fragment;
  const formProps = marquee ? {
    style: styles.modalScroll,
    contentContainerStyle: styles.modalContent,
    keyboardShouldPersistTaps: 'handled' as const,
  } : {};

  return (
    <Modal animationType="slide" onRequestClose={onClose} transparent visible={open}>
      <View style={styles.modalBackdrop}>
        <SafeAreaView style={styles.modalCard} edges={['bottom']}>
          <View style={styles.modalHandle} />
          <View style={styles.modalHeading}>
            <View style={marquee && styles.modalHeadingText}>
              <Text style={styles.eyebrow}>NEW DOWNLOAD</Text>
              <Text style={styles.modalTitle}>Add a download</Text>
            </View>
            <ActionButton compact disabled={busy} label="Close" onPress={onClose} variant="ghost" />
          </View>

          <Form {...formProps}>
            <Pressable
              accessibilityRole="button"
              disabled={busy}
              onPress={() => void pick()}
              style={styles.filePicker}
            >
              <Text style={styles.filePickerTitle}>{asset ? asset.name : 'Choose NZB or torrent file'}</Text>
              <Text style={styles.filePickerMeta}>
                {asset
                  ? asset.size
                    ? formatBytes(asset.size)
                    : 'Ready to upload'
                  : 'iCloud Drive, On My iPhone/iPad, or an Android document provider'}
              </Text>
            </Pressable>

            <Text style={styles.inputLabel}>Magnet or torrent URL</Text>
            <TextInput
              autoCapitalize="none"
              autoCorrect={false}
              editable={!busy}
              multiline
              onChangeText={(value) => {
                setTorrentSource(value);
                if (value.trim()) setAsset(null);
              }}
              placeholder="magnet:?xt=urn:btih:… or https://…/file.torrent"
              placeholderTextColor={theme.textMuted}
              style={styles.input}
              value={torrentSource}
            />

            <Text style={styles.inputLabel}>Display name</Text>
            <TextInput
              editable={!busy}
              onChangeText={setName}
              placeholder="Taken from the NZB filename"
              placeholderTextColor={theme.textMuted}
              style={styles.input}
              value={name}
            />
            <Text style={styles.inputLabel}>Category</Text>
            <TextInput
              autoCapitalize="none"
              editable={!busy}
              onChangeText={setCategory}
              placeholder="movies, tv, music…"
              placeholderTextColor={theme.textMuted}
              style={styles.input}
              value={category}
            />

            <Text style={styles.inputLabel}>Priority</Text>
            <View style={styles.priorityRow}>
              {DOWNLOAD_PRIORITIES.map(({ value, label }) => (
                <PriorityChip
                  busy={busy}
                  key={value}
                  label={label}
                  onPress={() => setPriority(value)}
                  selected={priority === value}
                  styles={styles}
                />
              ))}
            </View>
            {priority >= 900 ? (
              <Text style={styles.priorityHint}>Force can download through queue pauses and quota holds.</Text>
            ) : null}

            <View style={styles.switchRow}>
              <View style={styles.switchText}>
                <Text style={styles.switchTitle}>Add paused</Text>
                <Text style={styles.switchHint}>The job waits until you resume it.</Text>
              </View>
              <Switch
                disabled={busy}
                onValueChange={setPaused}
                trackColor={{ false: theme.border, true: theme.accent }}
                value={paused}
              />
            </View>

            {error ? (
              <View style={styles.modalError}>
                <Text accessibilityLiveRegion="polite" style={styles.errorText}>
                  {error}
                </Text>
              </View>
            ) : null}
            <ActionButton
              disabled={!asset && !torrentSource.trim()}
              label="Add to queue"
              loading={busy}
              onPress={() => void submit()}
              variant="primary"
            />
          </Form>
        </SafeAreaView>
      </View>
    </Modal>
  );
}

function PriorityChip({
  busy,
  label,
  onPress,
  selected,
  styles,
}: {
  busy: boolean;
  label: string;
  onPress: () => void;
  selected: boolean;
  styles: ReturnType<typeof makeStyles>;
}) {
  const marquee = useLayout() === 'marquee';
  return (
    <Pressable
      accessibilityRole="button"
      accessibilityState={{ selected }}
      disabled={busy}
      onPress={onPress}
      style={[styles.priorityChip, marquee && marqueeTarget, selected && styles.priorityChipSelected]}
    >
      <Text style={[styles.priorityChipText, selected && styles.priorityChipTextSelected]}>
        {label}
      </Text>
    </Pressable>
  );
}

function connectionLabel(state: ConnectionState): string {
  return {
    connecting: 'connecting',
    live: 'live',
    polling: 'polling',
    reconnecting: 'reconnecting',
    offline: 'unreachable',
  }[state];
}

function connectionColor(state: ConnectionState, theme: Theme) {
  return {
    backgroundColor:
      state === 'live'
        ? theme.success
        : state === 'offline'
          ? theme.danger
          : theme.warning,
  };
}

function formatAge(updatedAt: number): string {
  const seconds = Math.max(0, Math.floor((Date.now() - updatedAt) / 1000));
  return seconds < 2 ? 'now' : `${seconds}s ago`;
}

export const makeStyles = (theme: Theme) =>
  StyleSheet.create({
    safe: { flex: 1, backgroundColor: theme.background },
    header: {
      minHeight: 70,
      paddingHorizontal: 18,
      paddingVertical: 11,
      borderBottomWidth: StyleSheet.hairlineWidth,
      borderBottomColor: theme.border,
      backgroundColor: theme.panel,
      flexDirection: 'row',
      alignItems: 'center',
      justifyContent: 'space-between',
      gap: 12,
      flexWrap: 'wrap',
    },
    headerTheater: { backgroundColor: theme.background, borderBottomWidth: 0, paddingTop: 14 },
    brandRow: { flexDirection: 'row', alignItems: 'center', gap: 11, minWidth: 170, flex: 1 },
    brandMark: {
      width: 40,
      height: 40,
      borderRadius: 12,
      backgroundColor: theme.accent,
      alignItems: 'center',
      justifyContent: 'center',
    },
    brandMarkText: { color: theme.onAccent, fontSize: 27, fontWeight: '900' },
    brandText: { flex: 1 },
    brand: { color: theme.text, fontSize: 20, fontWeight: '900', letterSpacing: -0.5 },
    connectionRow: { flexDirection: 'row', alignItems: 'center', gap: 5 },
    connectionDot: { width: 7, height: 7, borderRadius: 4 },
    serverName: { color: theme.textMuted, fontSize: 10, flexShrink: 1 },
    // Shrinks to the header's width so its buttons wrap instead of running
    // off a phone screen (the two lane toggles made the row too wide).
    headerActions: {
      flexDirection: 'row',
      alignItems: 'center',
      flexWrap: 'wrap',
      justifyContent: 'flex-end',
      gap: 5,
      flexShrink: 1,
      minWidth: 0,
      maxWidth: '100%',
    },
    queuePausedText: { color: theme.warning, fontSize: 12, fontWeight: '700' },
    feedbackBar: { flexDirection: 'row', height: 56, alignItems: 'center', paddingVertical: 0, paddingHorizontal: 12, gap: 6 },
    messageButton: { ...marqueeTarget, flex: 1, justifyContent: 'center' },
    retryTarget: { ...marqueeTarget, justifyContent: 'center', alignItems: 'center', maxWidth: '35%' },
    errorBanner: {
      paddingHorizontal: 18,
      paddingVertical: 10,
      backgroundColor: theme.dangerSoft,
      flexDirection: 'row',
      alignItems: 'center',
      justifyContent: 'space-between',
      gap: 12,
    },
    errorText: { color: theme.danger, fontSize: 13, lineHeight: 18, flex: 1 },
    retryText: { color: theme.danger, fontWeight: '800', fontSize: 13 },
    notice: { paddingHorizontal: 18, paddingVertical: 10, backgroundColor: theme.accentSoft },
    noticeText: { color: theme.accent, fontSize: 13, lineHeight: 18 },
    guardBanner: { paddingHorizontal: 18, paddingVertical: 9, backgroundColor: theme.dangerSoft },
    guardText: { color: theme.danger, fontSize: 12, lineHeight: 17, fontWeight: '600' },
    tabs: {
      paddingHorizontal: 14,
      paddingVertical: 8,
      borderBottomWidth: StyleSheet.hairlineWidth,
      borderBottomColor: theme.border,
      backgroundColor: theme.panel,
      flexDirection: 'row',
      justifyContent: 'center',
      gap: 6,
    },
    tabsTheater: {
      marginHorizontal: 18,
      marginTop: 10,
      marginBottom: 4,
      borderWidth: 1,
      borderRadius: 24,
      borderColor: theme.border,
      backgroundColor: theme.background,
      paddingVertical: 5,
    },
    tabsPlexWide: { justifyContent: 'flex-start', paddingHorizontal: 22, paddingVertical: 10 },
    tabsPlexBottom: {
      borderBottomWidth: 0,
      borderTopWidth: StyleSheet.hairlineWidth,
      borderTopColor: theme.border,
      paddingVertical: 7,
    },
    plexBottomSafe: { backgroundColor: theme.panel },
    tab: {
      minWidth: 88,
      minHeight: 36,
      paddingHorizontal: 14,
      borderRadius: 10,
      alignItems: 'center',
      justifyContent: 'center',
    },
    tabTheater: { flex: 1, minWidth: 0, borderRadius: 18 },
    tabPlex: { flex: 1, minWidth: 0, borderRadius: 13 },
    tabSelected: { backgroundColor: theme.accentSoft },
    // Marquee tab bar: a pill on the surface colour; the selected tab sits on
    // the raised colour in accent-text. Targets are at least 48 pt tall.
    tabsMarquee: {
      marginHorizontal: 16,
      marginBottom: 8,
      paddingHorizontal: 4,
      paddingVertical: 4,
      gap: 4,
      borderWidth: 1,
      borderBottomWidth: 1,
      borderColor: theme.border,
      borderBottomColor: theme.border,
      borderRadius: 999,
      backgroundColor: theme.panel,
      shadowColor: '#000000',
      shadowOpacity: theme.dark ? 0.5 : 0.12,
      shadowRadius: 14,
      shadowOffset: { width: 0, height: 6 },
      elevation: 8,
    },
    tabsMarqueeTop: { alignSelf: 'center', minWidth: 360, marginTop: 10, marginBottom: 6 },
    tabMarquee: { flex: 1, ...marqueeTarget, borderRadius: 999 },
    tabSelectedMarquee: { backgroundColor: theme.panelAlt },
    tabTextMarquee: { fontSize: 13, fontWeight: '500' },
    tabTextSelectedMarquee: { color: theme.accentText ?? theme.accent, fontWeight: '600' },
    marqueeBottomSafe: { backgroundColor: theme.background, paddingTop: 6 },
    tabText: { color: theme.textMuted, fontSize: 12, fontWeight: '800' },
    tabTextSelected: { color: theme.accent },
    overviewDock: {
      paddingHorizontal: 8,
      paddingVertical: 7,
      borderBottomWidth: StyleSheet.hairlineWidth,
      borderBottomColor: theme.border,
      backgroundColor: theme.background,
    },
    queueScroll: { flex: 1 },
    content: { padding: 14, paddingBottom: 40, gap: 14 },
    contentWide: { padding: 24, maxWidth: 1300, width: '100%', alignSelf: 'center' },
    dashboard: { gap: 14 },
    dashboardWide: { flexDirection: 'row', alignItems: 'flex-start', gap: 20 },
    queueColumn: { flex: 1, minWidth: 0 },
    sidebar: { width: 278, gap: 14 },
    overviewBlocks: {
      width: '100%',
      maxWidth: 1300,
      alignSelf: 'center',
      flexDirection: 'row',
      alignItems: 'stretch',
      gap: 6,
    },
    queueSummaryBlock: {
      minWidth: 0,
      flexBasis: 0,
      flexGrow: 0.72,
      flexShrink: 1,
      padding: 6,
      borderRadius: 10,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panel,
    },
    overviewBlockTitle: {
      color: theme.text,
      fontSize: 9,
      fontWeight: '900',
      letterSpacing: 0.7,
      textTransform: 'uppercase',
    },
    queueSummaryGrid: {
      flex: 1,
      marginTop: 4,
      flexDirection: 'row',
      flexWrap: 'wrap',
      alignContent: 'stretch',
      gap: 4,
    },
    queueSummaryGridWide: { flex: 0, alignContent: 'flex-start' },
    summaryMetric: {
      minWidth: 46,
      flexBasis: '45%',
      flexGrow: 1,
      paddingHorizontal: 5,
      paddingVertical: 4,
      borderRadius: 6,
      backgroundColor: theme.panelAlt,
      justifyContent: 'center',
    },
    summaryMetricWide: { flexBasis: 46 },
    summaryMetricLabel: {
      color: theme.textMuted,
      fontSize: 7,
      fontWeight: '800',
      letterSpacing: 0.35,
      textTransform: 'uppercase',
    },
    summaryMetricValue: {
      color: theme.text,
      marginTop: 1,
      fontSize: 13,
      fontWeight: '800',
      letterSpacing: -0.2,
      fontVariant: ['tabular-nums'],
    },
    storageBlock: {
      minWidth: 0,
      flexBasis: 0,
      flexGrow: 1.28,
      flexShrink: 1,
      paddingHorizontal: 7,
      paddingVertical: 6,
      borderRadius: 10,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panel,
    },
    storageBlockHeading: {
      flexDirection: 'row',
      alignItems: 'center',
      justifyContent: 'space-between',
      gap: 6,
      marginBottom: 4,
    },
    storageCritical: { color: theme.textMuted, fontSize: 7, flexShrink: 1 },
    storageList: { flexDirection: 'row', flexWrap: 'wrap', gap: 5 },
    storageRow: {
      minWidth: 0,
      maxWidth: '100%',
      flexShrink: 1,
      paddingHorizontal: 6,
      paddingVertical: 4,
      borderRadius: 7,
      borderWidth: 1,
      borderColor: 'transparent',
      backgroundColor: theme.panelAlt,
    },
    // On a phone the graph sits beside capacity, as on the web, so the
    // pinned overview does not grow; wide cards have room for it below.
    storageRowPhone: { width: '100%', flexDirection: 'row', alignItems: 'stretch', gap: 8 },
    storageCap: { flex: 1, minWidth: 0 },
    storageRowWide: { minWidth: 150, flexBasis: 170, flexGrow: 1 },
    storageRowCritical: { borderColor: theme.accent },
    storageTop: { flexDirection: 'row', alignItems: 'center', gap: 5 },
    storageLabel: {
      color: theme.text,
      fontSize: 8,
      fontWeight: '800',
      textTransform: 'uppercase',
      flex: 1,
      minWidth: 0,
    },
    storagePercent: {
      color: theme.accent,
      fontSize: 9,
      fontWeight: '900',
      fontVariant: ['tabular-nums'],
    },
    storageTextWarning: { color: theme.warning },
    storageTextDanger: { color: theme.danger },
    storagePath: { color: theme.textMuted, fontSize: 7, marginTop: 1, minWidth: 0 },
    storageTrack: {
      height: 4,
      marginTop: 3,
      overflow: 'hidden',
      borderRadius: 99,
      backgroundColor: theme.border,
    },
    storageFill: { height: '100%', borderRadius: 99, backgroundColor: theme.accent },
    storageFillWarning: { backgroundColor: theme.warning },
    storageFillDanger: { backgroundColor: theme.danger },
    storageCapacity: {
      color: theme.textMuted,
      fontSize: 8,
      lineHeight: 10,
      marginTop: 2,
      fontVariant: ['tabular-nums'],
    },
    storageEmpty: { color: theme.textMuted, fontSize: 9, lineHeight: 12 },
    storageLegend: { flexDirection: 'row', alignItems: 'center', marginLeft: 'auto' },
    storageLegendSwatch: { width: 5, height: 5, borderRadius: 1.5, marginLeft: 5, marginRight: 2 },
    storageLegendWrite: { backgroundColor: theme.accent },
    storageLegendRead: { backgroundColor: theme.textMuted },
    storageLegendText: { color: theme.textMuted, fontSize: 7 },
    storageIo: { flexDirection: 'row', alignItems: 'stretch', gap: 6 },
    storageIoBelow: { marginTop: 4, height: 24 },
    // Beside capacity on a phone: the plot takes the full width and the
    // rates sit on one line under it, so the graph is not squeezed.
    storageIoBeside: {
      flex: 1.15,
      minWidth: 0,
      flexDirection: 'column',
      gap: 2,
      paddingLeft: 8,
      borderLeftWidth: StyleSheet.hairlineWidth,
      borderLeftColor: theme.border,
    },
    storageIoPlot: {
      flex: 1,
      minWidth: 0,
      flexDirection: 'row',
      alignItems: 'flex-end',
      borderBottomWidth: StyleSheet.hairlineWidth,
      borderBottomColor: theme.border,
    },
    storageIoColumn: { flex: 1, height: '100%', justifyContent: 'flex-end' },
    storageIoWrite: { backgroundColor: theme.accent, opacity: 0.55 },
    storageIoRead: { position: 'absolute', left: 0, right: 0, height: 1.5, backgroundColor: theme.textMuted },
    storageIoScale: {
      position: 'absolute',
      top: 0,
      left: 0,
      paddingRight: 2,
      color: theme.textMuted,
      backgroundColor: theme.panelAlt,
      fontSize: 7,
    },
    storageIoRates: { width: 66, justifyContent: 'space-between' },
    storageIoRatesQuiet: { justifyContent: 'center' },
    storageIoRatesBeside: { width: 'auto', flexDirection: 'row', justifyContent: 'space-between', gap: 6 },
    storageIoRate: { color: theme.textMuted, fontSize: 8, textAlign: 'right', fontVariant: ['tabular-nums'] },
    sectionHeading: {
      flexDirection: 'row',
      alignItems: 'flex-end',
      justifyContent: 'space-between',
      marginBottom: 10,
      paddingHorizontal: 2,
    },
    eyebrow: { color: theme.textMuted, fontSize: 10, fontWeight: '800', letterSpacing: 1.3 },
    sectionTitle: { color: theme.text, fontSize: 23, fontWeight: '800', letterSpacing: -0.4 },
    updated: { color: theme.textMuted, fontSize: 10 },
    empty: {
      minHeight: 230,
      padding: 28,
      borderRadius: 18,
      borderWidth: 1,
      borderStyle: 'dashed',
      borderColor: theme.border,
      alignItems: 'center',
      justifyContent: 'center',
      gap: 12,
      backgroundColor: theme.panel,
    },
    emptyTitle: { color: theme.text, fontSize: 20, fontWeight: '800' },
    emptyText: { color: theme.textMuted, fontSize: 14, lineHeight: 20, maxWidth: 400, textAlign: 'center' },
    jobList: { gap: 14 },
    queueGroup: { gap: 6 },
    queueGroupHeading: {
      flexWrap: 'wrap',
      minHeight: 20,
      paddingHorizontal: 4,
      flexDirection: 'row',
      alignItems: 'center',
      gap: 6,
    },
    queueGroupAccent: { width: 3, height: 13, borderRadius: 2 },
    queueGroupTitle: {
      flexShrink: 1,
      color: theme.textMuted,
      fontSize: 10,
      fontWeight: '900',
      letterSpacing: 1,
      textTransform: 'uppercase',
    },
    queueGroupCount: {
      color: theme.textMuted,
      fontSize: 10,
      fontWeight: '700',
      fontVariant: ['tabular-nums'],
    },
    queueGroupJobs: { gap: 9 },
    jobCard: {
      borderRadius: 16,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panel,
      overflow: 'hidden',
    },
    jobCardStage: { borderLeftWidth: 3 },
    jobCardMarquee: { borderRadius: 12 },
    jobCardExpanded: { borderColor: theme.accent },
    jobMain: { padding: 14, gap: 10 },
    pressed: { opacity: 0.72 },
    jobTopline: { flexDirection: 'row', alignItems: 'flex-start', gap: 12 },
    jobName: { color: theme.text, fontSize: 16, fontWeight: '700', flex: 1, lineHeight: 21 },
    jobPercent: { color: theme.text, fontSize: 15, fontWeight: '800', fontVariant: ['tabular-nums'] },
    progressTrack: { height: 5, borderRadius: 3, backgroundColor: theme.panelAlt, overflow: 'hidden' },
    progressFill: { height: 5, borderRadius: 3, backgroundColor: theme.accent },
    jobMeta: { flexDirection: 'row', flexWrap: 'wrap', alignItems: 'center', gap: 9 },
    status: { color: theme.accent, fontSize: 11, fontWeight: '800', textTransform: 'uppercase' },
    statusFailed: { color: theme.danger },
    statusBadge: { flexDirection: 'row', alignItems: 'center', gap: 5 },
    statusBadgeIcon: { fontSize: 12, fontWeight: '700' },
    statusBadgeLabel: { fontSize: 12, fontWeight: '600' },
    metaText: { color: theme.textMuted, fontSize: 11, fontVariant: ['tabular-nums'] },
    jobActions: { padding: 13, paddingTop: 0, gap: 12 },
    jobFacts: {
      flexDirection: 'row',
      flexWrap: 'wrap',
      borderRadius: 10,
      backgroundColor: theme.panelAlt,
      padding: 9,
      gap: 12,
    },
    fact: { minWidth: 82, flex: 1 },
    factLabel: { color: theme.textMuted, fontSize: 9, fontWeight: '800', textTransform: 'uppercase' },
    factValue: { color: theme.text, fontSize: 13, fontWeight: '600', marginTop: 2 },
    actionRow: { flexDirection: 'row', flexWrap: 'wrap', gap: 6 },
    serverPanel: {
      borderRadius: 15,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panel,
      padding: 14,
      gap: 9,
    },
    serverRow: { flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', gap: 10 },
    serverIdentity: { flexDirection: 'row', alignItems: 'center', gap: 8, minWidth: 0, flex: 1 },
    serverDot: { width: 7, height: 7, borderRadius: 4, backgroundColor: theme.success },
    serverDotBlocked: { backgroundColor: theme.danger },
    providerName: { color: theme.text, fontSize: 13, fontWeight: '600', flex: 1 },
    providerRate: { color: theme.textMuted, fontSize: 11, fontVariant: ['tabular-nums'] },
    modalBackdrop: { flex: 1, justifyContent: 'flex-end', backgroundColor: theme.overlay },
    modalCard: {
      width: '100%',
      maxWidth: 680,
      maxHeight: '94%',
      alignSelf: 'center',
      padding: 20,
      borderTopLeftRadius: 24,
      borderTopRightRadius: 24,
      backgroundColor: theme.panel,
      gap: 12,
    },
    modalScroll: { flexShrink: 1 },
    modalContent: { gap: 12 },
    modalHeadingText: { flex: 1 },
    modalHandle: { width: 38, height: 4, borderRadius: 2, backgroundColor: theme.border, alignSelf: 'center' },
    modalHeading: { flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between' },
    modalTitle: { color: theme.text, fontSize: 25, fontWeight: '800', letterSpacing: -0.4 },
    filePicker: {
      minHeight: 88,
      padding: 16,
      borderRadius: 14,
      borderWidth: 1,
      borderStyle: 'dashed',
      borderColor: theme.accent,
      backgroundColor: theme.accentSoft,
      justifyContent: 'center',
      gap: 4,
    },
    filePickerTitle: { color: theme.accent, fontSize: 15, fontWeight: '800' },
    filePickerMeta: { color: theme.textMuted, fontSize: 11, lineHeight: 16 },
    inputLabel: { color: theme.text, fontSize: 12, fontWeight: '700', marginBottom: -7 },
    input: {
      minHeight: 46,
      paddingHorizontal: 13,
      borderRadius: 11,
      borderWidth: 1,
      borderColor: theme.border,
      backgroundColor: theme.panelAlt,
      color: theme.text,
      fontSize: 15,
    },
    jobPriorityEditor: { gap: 8 },
    priorityRow: { flexDirection: 'row', flexWrap: 'wrap', gap: 6 },
    priorityChip: {
      flexGrow: 1,
      flexBasis: '30%',
      minHeight: 39,
      paddingHorizontal: 6,
      borderRadius: 9,
      borderWidth: 1,
      borderColor: theme.border,
      alignItems: 'center',
      justifyContent: 'center',
    },
    priorityChipSelected: { backgroundColor: theme.accent, borderColor: theme.accent },
    priorityChipText: { color: theme.text, fontSize: 11, fontWeight: '700' },
    priorityChipTextSelected: { color: theme.onAccent },
    priorityHint: { color: theme.textMuted, fontSize: 11, lineHeight: 16 },
    switchRow: { flexDirection: 'row', alignItems: 'center', justifyContent: 'space-between', gap: 14 },
    switchText: { flex: 1 },
    switchTitle: { color: theme.text, fontSize: 14, fontWeight: '700' },
    switchHint: { color: theme.textMuted, fontSize: 11, marginTop: 2 },
    modalError: { borderRadius: 10, padding: 10, backgroundColor: theme.dangerSoft },
  });
