import { JobStatus, JobSummary } from '../src/api/types';
import { STATUS_VOCABULARY, historyStatusKind, historyStatusLabel, jobStatusKind, statusKindColor } from '../src/statusVocabulary';
import { resolveTheme } from '../src/theme';

function job(status: JobStatus, extra: Partial<JobSummary> = {}): JobSummary {
  return { id: 1, status, ...extra } as JobSummary;
}

const held = { version: 1, revision: '1', lifecycle: 'held', cause: 'storage_unavailable', stage: 'finalize',
  retry_policy: 'scheduled_retry', message: 'coverage unverified', instance: 'test' };

test('Usenet job states map onto the suite vocabulary', () => {
  expect(jobStatusKind(job('queued'))).toBe('queued');
  expect(jobStatusKind(job('post_queued'))).toBe('queued');
  expect(jobStatusKind(job('downloading'))).toBe('running');
  expect(jobStatusKind(job('fetching'))).toBe('running');
  expect(jobStatusKind(job({ post: { stage: 'unpack' } } as JobStatus))).toBe('running');
  expect(jobStatusKind(job('paused'))).toBe('paused');
  expect(jobStatusKind(job('completed'))).toBe('completed');
  expect(jobStatusKind(job('failed'))).toBe('failed');
});

test('held work is stalled, whether reported as held or as a paused job with a held control', () => {
  expect(jobStatusKind(job('held'))).toBe('stalled');
  expect(jobStatusKind(job('paused', { control: held }))).toBe('stalled');
});

test('torrent phases map onto the vocabulary', () => {
  const torrent = (status: JobStatus, extra: Partial<JobSummary>) => job(status, { kind: 'torrent', ...extra } as Partial<JobSummary>);
  expect(jobStatusKind(torrent('downloading', { torrent_phase: 'downloading' }))).toBe('running');
  expect(jobStatusKind(torrent('downloading', { torrent_phase: 'checking' }))).toBe('running');
  expect(jobStatusKind(torrent('completed', { ready: true, torrent_phase: 'seeding' }))).toBe('completed');
  expect(jobStatusKind(torrent('paused', { ready: true, torrent_control_intent: 'paused' }))).toBe('paused');
  expect(jobStatusKind(torrent('downloading', { torrent_phase: 'paused_download', torrent_control_intent: 'running', torrent_error: 'storage full' }))).toBe('stalled');
  expect(jobStatusKind(torrent('downloading', { torrent_phase: 'missing_files' }))).toBe('failed');
  expect(jobStatusKind(torrent('downloading', { torrent_phase: 'paused_download', torrent_control_intent: 'running' }))).toBe('queued');
});

test('every kind has an icon, a label and its colour role', () => {
  const theme = resolveTheme('dark', 'dark', 'marquee');
  for (const entry of Object.values(STATUS_VOCABULARY)) {
    expect(entry.icon.length).toBeGreaterThan(0);
    expect(entry.label.length).toBeGreaterThan(0);
  }
  expect(statusKindColor('queued', theme)).toBe(theme.textMuted);
  expect(statusKindColor('running', theme)).toBe('#A5A8FF');
  expect(statusKindColor('paused', theme)).toBe(theme.text);
  expect(statusKindColor('completed', theme)).toBe(theme.success);
  expect(statusKindColor('stalled', theme)).toBe(theme.warning);
  expect(statusKindColor('failed', theme)).toBe(theme.danger);
  // A palette without an accent-text colour uses its accent.
  expect(statusKindColor('running', resolveTheme('dark', 'dark', 'classic'))).toBe('#55AFFF');
});

test('a History verdict is labelled from the vocabulary, with the verdict as written', () => {
  const label = (status: string) => historyStatusLabel(historyStatusKind(status), status);
  expect(label('SUCCESS/ALL')).toBe('Completed · SUCCESS/ALL');
  expect(label('WARNING/HEALTH')).toBe('Completed · WARNING/HEALTH');
  expect(label('FAILURE/PAR')).toBe('Failed · FAILURE/PAR');
  expect(label('DELETED/MANUAL')).toBe('DELETED/MANUAL');
  expect(label('FAILURE_UNPACK')).toBe('Failed · FAILURE UNPACK');
});
