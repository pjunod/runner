import { isJobPaused, jobStatusKey } from './api/format';
import { JobSummary } from './api/types';
import type { Theme } from './theme';
import { torrentDisplayPhase } from './torrentPresentation';

/**
 * The suite's one status vocabulary (docs/UI_DESIGN_REFERENCE.md §5), used by
 * the Marquee layout: each kind has a fixed icon, label and colour role, and
 * is always shown as all three. Presentation only: it reads the job as the
 * other layouts do and decides nothing.
 */
export type StatusKind = 'queued' | 'running' | 'paused' | 'completed' | 'stalled' | 'failed';

// U+FE0E asks for the text glyph, so iOS does not swap in a colour emoji
// that ignores the status colour.
export const STATUS_VOCABULARY: Record<StatusKind, { label: string; icon: string }> = {
  queued: { label: 'Queued', icon: '◷' },
  running: { label: 'Running', icon: '▶︎' },
  paused: { label: 'Paused', icon: '⏸︎' },
  completed: { label: 'Completed', icon: '✓' },
  stalled: { label: 'Stalled', icon: '⚠︎' },
  failed: { label: 'Failed', icon: '✕' },
};

export function jobStatusKind(job: JobSummary): StatusKind {
  const key = jobStatusKey(job.status);
  const phase = torrentDisplayPhase(job);
  if (key === 'failed' || phase === 'failed' || phase === 'missing_files') return 'failed';
  // Held work and a torrent waiting for disk space are blocked, not chosen
  // pauses: they recover on their own or need attention.
  if (key === 'held' || job.control?.lifecycle === 'held' || phase === 'storage_hold') return 'stalled';
  if (isJobPaused(job.status) || phase === 'paused_download' || phase === 'paused_seed') return 'paused';
  if (phase) {
    if (phase === 'seeding') return 'completed';
    if (phase === 'queued' || phase === 'unknown') return 'queued';
    return 'running';
  }
  if (key === 'completed') return 'completed';
  if (key === 'downloading' || key === 'fetching' || key === 'post' || key.startsWith('post:')) return 'running';
  return 'queued';
}

/** Queued neutral · Running accent · Paused neutral-strong · Completed success · Stalled warning · Failed danger. */
export function statusKindColor(kind: StatusKind, theme: Theme): string {
  switch (kind) {
    case 'queued': return theme.textMuted;
    case 'running': return theme.accentText ?? theme.accent;
    case 'paused': return theme.text;
    case 'completed': return theme.success;
    case 'stalled': return theme.warning;
    case 'failed': return theme.danger;
  }
}

/** The Marquee label: the vocabulary's word, then the verdict as the daemon wrote it. */
export function historyStatusLabel(kind: StatusKind | null, status: string): string {
  const verdict = status.replaceAll('_', ' ');
  return kind ? `${STATUS_VOCABULARY[kind].label} · ${verdict}` : verdict;
}

/** A History verdict in the vocabulary: the same three-way split HistoryView's statusStyle makes. */
export function historyStatusKind(status: string): StatusKind | null {
  const value = status.toLowerCase();
  if (value.includes('fail')) return 'failed';
  if (value.includes('delete')) return null;
  return 'completed';
}
