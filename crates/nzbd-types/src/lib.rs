//! Domain model for nzbd. No I/O lives here.
//!
//! Naming maps to the NZBGet reference implementation where behavior is
//! carried over (see docs/ARCHITECTURE.md §3): `Job` ≈ NzbInfo,
//! `FileEntry` ≈ FileInfo, `Segment` ≈ ArticleInfo.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub mod lifecycle;
pub mod metrics;
mod segment_list;
pub use lifecycle::*;
pub use segment_list::{SegmentList, SegmentListId};

// ---------------------------------------------------------------------------
// Identifiers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FileId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServerId(pub u32);

// ---------------------------------------------------------------------------
// Priorities (NZBGet-compatible scale; 900 == Force, ignores pause/quota)
// ---------------------------------------------------------------------------

pub const PRIORITY_FORCE: i32 = 900;

// ---------------------------------------------------------------------------
// Jobs, files, segments
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    #[default]
    Nzb,
    Url,
    Torrent,
}

/// Durable origin of a BitTorrent job. Secrets such as source URLs and
/// tracker passkeys do not belong here; they are stored through the secret
/// boundary and only a non-secret source class reaches the queue snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentSource {
    Metainfo,
    Magnet,
    Url,
}

/// Durable BitTorrent lifecycle state. Volatile peer/tracker counters stay in
/// the backend and its detail projection rather than turning queue snapshots
/// into a high-frequency engine database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentPhase {
    FetchingSource,
    FetchingMetadata,
    Queued,
    Checking,
    Downloading,
    Seeding,
    PausedDownload,
    PausedSeed,
    MissingFiles,
    Failed,
}

/// The last pause/resume request durably accepted by the queue owner.
///
/// This is deliberately separate from [`TorrentPhase`]: phases describe what
/// the backend has observed, while this is the queue's authoritative request
/// that survives a restart before the backend has caught up.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentControlIntent {
    #[default]
    Running,
    Paused,
}

/// The queue's authoritative request to remove a torrent after the backend
/// has stopped its engine handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentRemovalIntent {
    pub delete_data: bool,
}

/// Confirmed disposition of a torrent payload after its engine handle was
/// removed. Persisting this before terminal history is written makes the
/// final transition retryable without repeating filesystem deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentPayloadDisposition {
    Retained,
    Deleted,
}

impl TorrentPhase {
    /// Whether this phase may compete for a shared active-download slot.
    pub fn wants_download_slot(self) -> bool {
        matches!(
            self,
            Self::FetchingSource
                | Self::FetchingMetadata
                | Self::Queued
                | Self::Checking
                | Self::Downloading
        )
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SeedPolicy {
    /// Stop once the selected payload is verified. Zero numeric limits still
    /// mean unlimited, so this intent must be represented independently.
    #[serde(default)]
    pub stop_on_complete: bool,
    pub ratio_limit: Option<f64>,
    pub time_limit_secs: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TorrentStopReason {
    Manual,
    DownloadComplete,
    RatioLimit,
    TimeLimit,
    StorageFull,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentFileRecord {
    pub path: PathBuf,
    pub length: u64,
    pub selected: bool,
    /// Hash-verified bytes retained as an advisory per-file checkpoint.
    #[serde(default)]
    pub downloaded_bytes: u64,
}

/// Tells a file or folder from another one that has since taken its path, for
/// example on another disk. An inode alone does not: a restored copy on a new
/// disk can have the same one. Nor is the device number of use, because it can
/// change when the computer restarts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathIdentity {
    /// Absent where the system has none.
    pub inode: Option<u64>,
    /// Absent where the file system does not keep it.
    pub created_unix_ns: Option<u64>,
}

/// Queue-owned BitTorrent control state. Engine resume data (piece maps,
/// peers, tracker timers) remains an accelerator below this record and may
/// never admit a job on its own.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TorrentRecord {
    /// Lowercase 40-character v1 info hash.
    pub info_hash_v1: String,
    pub source: TorrentSource,
    /// Relative to the configured torrent state root.
    pub metadata_file: PathBuf,
    /// Canonical configured root selected for this job at admission.
    #[serde(default)]
    pub payload_root: PathBuf,
    pub phase: TorrentPhase,
    /// Defaulted so records written before owner-side control routing retain
    /// their historical (running) meaning.
    #[serde(default)]
    pub control_intent: TorrentControlIntent,
    /// Defaulted so rows written before durable removal routing remain valid.
    #[serde(default)]
    pub removal_intent: Option<TorrentRemovalIntent>,
    /// Set only after the backend has confirmed removal. A queue record with
    /// this value is waiting solely for its durable terminal history write.
    #[serde(default)]
    pub removal_outcome: Option<TorrentPayloadDisposition>,
    /// Stable terminal-history key captured with `removal_outcome`.
    #[serde(default)]
    pub removal_confirmed_at_unix: Option<i64>,
    /// The torrent's own folder, or its single file, set once the engine has
    /// created every payload file itself. Until then, and in rows from earlier
    /// versions, files found there may be someone else's. So are those found
    /// after another disk is mounted there.
    #[serde(default)]
    pub created_payload: Option<PathIdentity>,
    pub files: Vec<TorrentFileRecord>,
    pub total_bytes: u64,
    pub selected_bytes: u64,
    /// Advisory checkpoint; piece verification remains authoritative.
    pub downloaded_bytes: u64,
    /// Cumulative across restarts.
    pub uploaded_bytes: u64,
    /// Cumulative across restarts.
    pub seeding_seconds: u64,
    pub ready_at_unix: Option<i64>,
    /// Canonical payload path after verification.
    pub content_path: Option<PathBuf>,
    pub seed_policy: SeedPolicy,
    #[serde(default)]
    pub stop_reason: Option<TorrentStopReason>,
    pub last_activity_unix: Option<i64>,
    /// Redacted, display-safe, and bounded by the backend before persistence.
    pub last_error: Option<String>,
}

#[cfg(test)]
mod torrent_control_tests {
    use super::*;

    #[test]
    fn absent_control_intent_reads_as_running() {
        let record: TorrentRecord = serde_json::from_str(
            r#"{
                "info_hash_v1":"0123456789abcdef0123456789abcdef01234567",
                "source":"metainfo",
                "metadata_file":"meta/example.torrent",
                "phase":"paused_download",
                "files":[],
                "total_bytes":1,
                "selected_bytes":1,
                "downloaded_bytes":0,
                "uploaded_bytes":0,
                "seeding_seconds":0,
                "ready_at_unix":null,
                "content_path":null,
                "seed_policy":{"ratio_limit":null,"time_limit_secs":null},
                "last_activity_unix":null,
                "last_error":null
            }"#,
        )
        .unwrap();
        assert_eq!(record.control_intent, TorrentControlIntent::Running);
        assert_eq!(record.removal_intent, None);
        assert!(!record.seed_policy.stop_on_complete);
        assert_eq!(record.stop_reason, None);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DupeMode {
    Score,
    All,
    Force,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DupeInfo {
    pub key: String,
    pub score: i32,
    pub mode: Option<DupeMode>,
}

/// Byte/article accounting for a job. All sizes in bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobTotals {
    pub size: u64,
    pub par_size: u64,
    pub failed_size: u64,
    pub failed_par_size: u64,
    pub success_size: u64,
    pub total_articles: u32,
    pub success_articles: u32,
    pub failed_articles: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentState {
    Pending,
    Leased {
        server: ServerId,
    },
    /// Decoded and written. `offset`/`len` are positions in the output file
    /// (yEnc `begin - 1` / part length); `crc` is the decoded part CRC32.
    Done {
        offset: u64,
        len: u32,
        crc: u32,
    },
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Segment {
    pub message_id: Box<str>,
    pub number: u32,
    /// Size from the NZB `<segment bytes=..>` attribute (encoded size, advisory).
    pub size: u32,
    pub state: SegmentState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileEntry {
    pub id: FileId,
    pub subject: String,
    pub filename: String,
    pub filename_confirmed: bool,
    pub is_par2: bool,
    pub paused: bool,
    pub groups: Vec<String>,
    /// Post date (unix) from the NZB — drives retention pre-fail and
    /// `PropagationDelay`.
    #[serde(default)]
    pub date: Option<i64>,
    pub segments: SegmentList,
    /// Combined CRC32 of the decoded file, available once all segments are done.
    pub crc32: Option<u32>,
    /// Download writer finished: published intact, or privately sealed for repair
    /// when the job carries a `*File:repair:<id>` parameter.
    #[serde(default)]
    pub finalized: bool,
}

impl FileEntry {
    /// All segments in a terminal state (done or failed).
    pub fn is_terminal(&self) -> bool {
        self.segments
            .iter()
            .all(|s| matches!(s.state, SegmentState::Done { .. } | SegmentState::Failed))
    }

    pub fn done_segments(&self) -> usize {
        self.segments
            .iter()
            .filter(|s| matches!(s.state, SegmentState::Done { .. }))
            .count()
    }

    pub fn has_any_done(&self) -> bool {
        self.segments
            .iter()
            .any(|s| matches!(s.state, SegmentState::Done { .. }))
    }
}

// ---------------------------------------------------------------------------
// Servers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TlsMode {
    None,
    Tls,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CertLevel {
    None,
    Minimal,
    Strict,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerDef {
    pub id: ServerId,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub tls: TlsMode,
    pub username: Option<String>,
    pub password: Option<String>,
    pub active: bool,
    /// Normalized failover tier (NZBGet "Level"): 0 = main, 1 = first backup…
    pub tier: u8,
    /// Servers with the same (tier, group>0) are interchangeable: a
    /// per-article failure on one skips the whole group.
    pub group: u8,
    /// Fill server (NZBGet "Optional"): when blocked, never stalls progress —
    /// selection falls through to the next tier instead of waiting.
    pub fill: bool,
    pub max_connections: u16,
    /// NNTP command pipelining depth (first-class, unlike NZBGet). 1 = off.
    pub pipeline_depth: u8,
    /// 0 = unlimited. Articles older than this are pre-failed on this server.
    pub retention_days: u32,
    pub cert_verification: CertLevel,
}

// ---------------------------------------------------------------------------
// Health (per-mille), formulas carried exactly from NZBGet
// (daemon/queue/DownloadInfo.cpp — CalcHealth / CalcCriticalHealth)
// ---------------------------------------------------------------------------

/// Health of a download in per-mille (0..=1000). 1000 = 100.0%.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Health(pub u16);

impl Health {
    pub const PERFECT: Health = Health(1000);

    /// Fraction of *non-par* data successfully downloaded, per-mille.
    ///
    /// `health = (size − parSize − (failed − parFailed)) × 1000 / (size − parSize)`,
    /// clamped to 999 if any non-par bytes failed, 1000 iff nothing failed.
    pub fn calc(t: &JobTotals) -> Health {
        let non_par_failed = t.failed_size.saturating_sub(t.failed_par_size);
        if non_par_failed == 0 {
            return Health::PERFECT;
        }
        let denom = t.size.saturating_sub(t.par_size);
        if denom == 0 {
            return Health(0);
        }
        let raw = denom.saturating_sub(non_par_failed).saturating_mul(1000) / denom;
        Health(raw.min(999) as u16)
    }

    /// The health threshold below which par-repair is hopeless.
    ///
    /// `goodPar = parSize − parFailed`;
    /// 0 when par data ≥ half of total (repair always feasible);
    /// else `(size − 2·goodPar) × 1000 / (size − goodPar)`;
    /// 850 as an empirical fallback when the result is 1000 and estimation is
    /// allowed (guards against renamed/undetected par files).
    pub fn calc_critical(t: &JobTotals, allow_estimation: bool) -> Health {
        let good_par = t.par_size.saturating_sub(t.failed_par_size);
        if t.size == 0 || good_par.saturating_mul(2) >= t.size {
            return Health(0);
        }
        let denom = t.size - good_par; // > 0 because good_par*2 < size
        let raw = (t.size - 2 * good_par).saturating_mul(1000) / denom;
        let raw = raw.min(1000) as u16;
        if raw == 1000 && allow_estimation {
            Health(850)
        } else {
            Health(raw)
        }
    }
}

// ---------------------------------------------------------------------------
// Job status (native vocabulary; compat strings live in nzbd-compat)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostStage {
    ParRename,
    ParVerify,
    ParRepair,
    RarRename,
    Unpack,
    Cleanup,
    Move,
    PostUnpackRename,
    Script,
    PublicationVerify,
}

impl PostStage {
    /// The wire name — the same snake_case spelling serde produces, but as
    /// a `&'static str` so event payloads and metric labels cannot drift
    /// from the serialized form.
    pub fn as_str(&self) -> &'static str {
        match self {
            PostStage::ParRename => "par_rename",
            PostStage::ParVerify => "par_verify",
            PostStage::ParRepair => "par_repair",
            PostStage::RarRename => "rar_rename",
            PostStage::Unpack => "unpack",
            PostStage::Cleanup => "cleanup",
            PostStage::Move => "move",
            PostStage::PostUnpackRename => "post_unpack_rename",
            PostStage::Script => "script",
            PostStage::PublicationVerify => "publication_verify",
        }
    }

    /// Every variant, in pipeline order. Metrics exposition walks this, so
    /// a stage added above appears on `/metrics` without a second edit.
    pub const ALL: [PostStage; 10] = [
        PostStage::ParRename,
        PostStage::ParVerify,
        PostStage::ParRepair,
        PostStage::RarRename,
        PostStage::Unpack,
        PostStage::Cleanup,
        PostStage::Move,
        PostStage::PostUnpackRename,
        PostStage::Script,
        PostStage::PublicationVerify,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Downloading,
    /// Stopped by a person (or by seed policy, for a torrent). Never a hold.
    Paused,
    /// Stopped by runner on an environmental cause (contract §2.3). The job's
    /// `control` (`lifecycle == "held"`) records the cause, the retry clock
    /// and the deadline; `status == Held` exactly when that control holds
    /// ([`Job::normalize_hold_status`] restores it on every load). A person
    /// pausing a held job sets `control.manual_pause`; the status stays
    /// `Held`. Rows written by 0.5.0 (`paused` + a held control) load as
    /// `Held`; 0.5.0 reads `held` as `paused`.
    Held,
    Fetching, // URL fetch
    PostQueued,
    Post {
        stage: PostStage,
    },
    Completed,
    Failed,
    Deleted,
}

impl JobStatus {
    /// Stopped by a person or by a hold: the job does not run until one of
    /// them lets it.
    pub fn is_stopped(&self) -> bool {
        matches!(self, JobStatus::Paused | JobStatus::Held)
    }
    /// The native wire name. `Post { .. }` is `post_processing`; the stage
    /// travels separately.
    pub fn as_str(&self) -> &'static str {
        match self {
            JobStatus::Fetching => "fetching",
            JobStatus::Queued => "queued",
            JobStatus::Downloading => "downloading",
            JobStatus::Paused => "paused",
            JobStatus::Held => "held",
            JobStatus::PostQueued => "post_queued",
            JobStatus::Post { .. } => "post_processing",
            JobStatus::Completed => "completed",
            JobStatus::Failed => "failed",
            JobStatus::Deleted => "deleted",
        }
    }
}

/// One stage a job passed through, and how long it stayed there.
///
/// The post manager has always measured this — `Stages::enter` stamps an
/// `Instant` on every transition — and then banked it only into the
/// process-wide histogram, so the per-job number was computed and thrown
/// away at the same seam. "Why did THIS one take forty minutes" was
/// unanswerable from a number that had already been averaged with every
/// other job. Recording the span on the job is what makes the queue row's
/// stage timer, the detail pipeline and the history breakdown possible;
/// all three read this one list.
///
/// `ms` is `None` while the stage is still running: the UI shows a live
/// timer from `started_at_unix` and switches to the banked figure when the
/// stage closes, so a restart mid-repair does not invent a duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageSpan {
    pub stage: PostStage,
    pub started_at_unix: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ms: Option<u64>,
}

/// What [`Job::normalize_hold_status`] did to a row's status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldStatusChange {
    Unchanged,
    /// `paused` + a held control (a 0.5.0 row) became `held`.
    Held,
    /// `held` without a holding control became `paused`: the hold record
    /// was lost or replaced. Callers reading stored rows log it.
    LostHold,
}

/// Job param stamped by post-processing when it finishes (value = final
/// PP status). Its presence means "never post-process this job again" —
/// across restarts, leader failovers and lease reclaims.
pub const PP_DONE_PARAM: &str = "*PP:done";

/// Versioned nonterminal control. Revisions are decimal strings on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobControl {
    /// Exact worker hold selected for expiry. Recovery cannot release or
    /// replace it while the authoritative terminal decision is in flight.
    #[serde(default, skip_serializing_if = "is_false")]
    pub expiry_pending: bool,
    pub version: u32,
    pub revision: String,
    pub lifecycle: String,
    pub cause: String,
    pub stage: String,
    pub retry_policy: String,
    pub message: String,
    pub instance: String,
    #[serde(default)]
    pub previous_status: Option<JobStatus>,
    #[serde(default)]
    pub manual_pause: bool,
    /// Number of automatically scheduled post-processing retries already
    /// admitted for a recoverable held delivery job.
    #[serde(default)]
    pub retry_attempt: u8,
    /// Unix time for the next durable automatic retry, when scheduled.
    #[serde(default)]
    pub next_retry_at_unix: Option<i64>,
    /// First time this failure entered a held state; used for the visible
    /// long-wait warning even after the bounded retry schedule is exhausted.
    #[serde(default)]
    pub blocked_since_unix: Option<i64>,
    /// When the last hold in this control's history was released. A new
    /// hold within [`HOLD_EPISODE_SECONDS`] of it is the same outage coming
    /// back (backoff and `blocked_since_unix` carry on); a later one is a
    /// new episode and starts fresh.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released_at_unix: Option<i64>,
    /// Seconds until runner ends this hold as `failed/hold_expired`
    /// (contract §2.3). Relative, because hosts share no clock; rewritten on
    /// every control write and every published snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_in_s: Option<i64>,
    /// The same deadline as a unix time, for display only. The hold-recovery
    /// task enforces it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_unix: Option<i64>,
}
fn is_false(value: &bool) -> bool {
    !*value
}
impl JobControl {
    pub fn hold_cause(&self) -> HoldCause {
        HoldCause::parse(&self.cause)
    }
    /// The job stopped during post-processing (or right before it), so a
    /// retry re-queues post-processing rather than the download.
    pub fn post_side(&self) -> bool {
        matches!(
            self.previous_status,
            Some(JobStatus::Post { .. } | JobStatus::PostQueued | JobStatus::Completed)
        )
    }
}
pub const CONTROL_PARAM: &str = "*Control:v1";

/// Why a job is held. The set is closed: every cause the daemon writes is a
/// variant here, and [`HoldCause::policy`] is an exhaustive match, so a new
/// cause cannot compile without saying how a hold for it ends. The wire
/// form stays the string in `JobControl::cause`.
///
/// Every cause is *environmental*: something that comes back by itself or
/// from a person (storage, space, a mount, a tool). A failure
/// that would fail the same way every time is not a hold — it is a terminal
/// [`FailureReason`] (pipeline contract v2 §2.2–2.3). Every hold carries a
/// deadline after which runner ends the job `failed/hold_expired`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldCause {
    /// The queue owner did not answer a control request in time.
    EngineUnavailable,
    /// The storage under the job stopped answering (ENOTCONN, EIO, ESTALE…):
    /// a dropped network/FUSE mount, or the state volume refusing a save.
    StorageUnavailable,
    /// A write ran out of space.
    Capacity,
    /// A write ran out of quota.
    Quota,
    /// The payload directory could not be allocated.
    Allocation,
    /// The configured root's identity changed (a mount came back as the
    /// empty directory underneath it).
    MountUnavailable,
    /// An extractor or script binary is missing.
    MissingTool,
    /// A cause written by another build (or a legacy terminal cause that the
    /// boot conversion did not recognise). Treated as storage: scheduled
    /// retry with a deadline, never a dead end.
    Unrecognized(String),
}

/// How a hold ends without an operator. Every policy also answers an
/// operator retry, and every hold has a deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HoldPolicy {
    /// Retried on [`HOLD_RETRY_DELAYS_SECONDS`] for as long as it is held.
    ScheduledRetry,
    /// Released when the resource the owner watches comes back.
    ResumeSameJob,
    /// The configured volume's identity is re-checked every recovery pass.
    ReobserveMount,
}

impl HoldPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            HoldPolicy::ScheduledRetry => "scheduled_retry",
            HoldPolicy::ResumeSameJob => "resume_same_job",
            HoldPolicy::ReobserveMount => "reobserve_mount",
        }
    }
    /// Whether the hold waits for a time (`next_retry_at_unix`) rather than
    /// being re-checked every pass.
    pub fn timed(self) -> bool {
        matches!(self, HoldPolicy::ScheduledRetry | HoldPolicy::ResumeSameJob)
    }
}

impl HoldCause {
    /// Every cause this build writes, for tests that must cover the set.
    pub const ALL: [HoldCause; 7] = [
        HoldCause::EngineUnavailable,
        HoldCause::StorageUnavailable,
        HoldCause::Capacity,
        HoldCause::Quota,
        HoldCause::Allocation,
        HoldCause::MountUnavailable,
        HoldCause::MissingTool,
    ];

    pub fn as_str(&self) -> &str {
        match self {
            HoldCause::EngineUnavailable => "engine_unavailable",
            HoldCause::StorageUnavailable => "storage_unavailable",
            HoldCause::Capacity => "capacity",
            HoldCause::Quota => "quota",
            HoldCause::Allocation => "allocation",
            HoldCause::MountUnavailable => "mount_unavailable",
            HoldCause::MissingTool => "missing_tool",
            HoldCause::Unrecognized(s) => s,
        }
    }

    pub fn parse(s: &str) -> HoldCause {
        HoldCause::ALL
            .iter()
            .find(|c| c.as_str() == s)
            .cloned()
            .unwrap_or_else(|| HoldCause::Unrecognized(s.to_string()))
    }

    /// The one table.
    pub fn policy(&self) -> HoldPolicy {
        match self {
            HoldCause::EngineUnavailable
            | HoldCause::StorageUnavailable
            | HoldCause::MissingTool
            | HoldCause::Unrecognized(_) => HoldPolicy::ScheduledRetry,
            HoldCause::Capacity | HoldCause::Quota | HoldCause::Allocation => {
                HoldPolicy::ResumeSameJob
            }
            HoldCause::MountUnavailable => HoldPolicy::ReobserveMount,
        }
    }

    /// The pre-v2 terminal causes a persisted control may still carry. The
    /// boot conversion turns each into the terminal failure the contract
    /// (§2.3) specifies for it; nothing writes these strings any more.
    pub fn legacy_terminal(s: &str) -> Option<FailureReason> {
        match s {
            "io" => Some(FailureReason::Io),
            "identity_conflict" => Some(FailureReason::Identity),
            // An archive no known password opened. Earlier builds held it,
            // though nothing could ever supply the password; it is the
            // release's failure (contract §2.3, 2026-11-27).
            "password_required" => Some(FailureReason::Password),
            "post_failure" => Some(FailureReason::Publish),
            _ => None,
        }
    }

    /// Storage causes are released through the capacity probe, which does
    /// admission work a plain retry must not skip.
    pub fn is_storage(&self) -> bool {
        matches!(
            self,
            HoldCause::Capacity | HoldCause::Quota | HoldCause::Allocation
        )
    }
}

impl std::fmt::Display for HoldCause {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Backoff for automatic holds, indexed by attempts already scheduled and
/// capped at the last entry: a dead mount is re-tried every five minutes for
/// as long as it stays held, and every attempt is visible on the job.
pub const HOLD_RETRY_DELAYS_SECONDS: [i64; 4] = [30, 60, 120, 300];

/// How long after a release a new hold still counts as the same episode:
/// well past the longest backoff step, so a mount that flaps keeps backing
/// off, while a job that ran fine for an hour starts its next blip at 30 s.
pub const HOLD_EPISODE_SECONDS: i64 = 3600;

/// Contract §2.3 default for `[post] hold_deadline_secs`.
pub const HOLD_DEADLINE_SECONDS_DEFAULT: i64 = 24 * 3600;

/// Why a job ended `failed` (contract §2.2). Closed; the serde form is the
/// wire form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureReason {
    Health,
    Fetch,
    Par,
    Unpack,
    Script,
    Publish,
    Io,
    Identity,
    HoldExpired,
    /// The release's archive is encrypted and no known password (the NZB's
    /// own, then `[post] password_file`) opens it. Found by unpack, or
    /// during download from the first archive volume. Stored and sent as
    /// its snake_case name; a binary older than this one cannot read it.
    Password,
}

impl FailureReason {
    pub const ALL: [FailureReason; 10] = [
        FailureReason::Health,
        FailureReason::Fetch,
        FailureReason::Par,
        FailureReason::Unpack,
        FailureReason::Script,
        FailureReason::Publish,
        FailureReason::Io,
        FailureReason::Identity,
        FailureReason::HoldExpired,
        FailureReason::Password,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            FailureReason::Health => "health",
            FailureReason::Fetch => "fetch",
            FailureReason::Par => "par",
            FailureReason::Unpack => "unpack",
            FailureReason::Script => "script",
            FailureReason::Publish => "publish",
            FailureReason::Io => "io",
            FailureReason::Identity => "identity",
            FailureReason::HoldExpired => "hold_expired",
            FailureReason::Password => "password",
        }
    }
    pub fn parse(s: &str) -> Option<FailureReason> {
        FailureReason::ALL.into_iter().find(|r| r.as_str() == s)
    }
    /// The legacy history status string. The `SUCCESS`/`FAILURE` prefix
    /// rule consumers match on still holds for the new strings.
    pub fn history_status(self) -> &'static str {
        match self {
            FailureReason::Health => "FAILURE/HEALTH",
            FailureReason::Fetch => "FAILURE/FETCH",
            FailureReason::Par => "PAR_FAILURE",
            FailureReason::Unpack => "UNPACK_FAILURE",
            FailureReason::Script => "SCRIPT_FAILURE",
            FailureReason::Publish => "FAILURE/PUBLISH",
            FailureReason::Io => "FAILURE/IO",
            FailureReason::Identity => "FAILURE/IDENTITY",
            FailureReason::HoldExpired => "FAILURE/HOLD_EXPIRED",
            FailureReason::Password => "FAILURE/PASSWORD",
        }
    }
    /// Legacy environmental-failure classification. Kept for API compatibility;
    /// it no longer overrides the operator's failed-download retention policy.
    pub fn park_always(self) -> bool {
        matches!(
            self,
            FailureReason::Publish
                | FailureReason::Io
                | FailureReason::Identity
                | FailureReason::HoldExpired
        )
    }
    /// Contract §2.2: whether curator should blocklist the release.
    pub fn blames_release(self, fetch_cause: Option<FetchCause>) -> bool {
        match self {
            FailureReason::Health
            | FailureReason::Par
            | FailureReason::Unpack
            | FailureReason::Password
            | FailureReason::Identity => true,
            FailureReason::Fetch => fetch_cause == Some(FetchCause::Gone),
            FailureReason::Script
            | FailureReason::Publish
            | FailureReason::Io
            | FailureReason::HoldExpired => false,
        }
    }
    /// Contract §2.2: whether runner may assess and publish salvage.
    pub fn salvage_possible(self) -> bool {
        !matches!(self, FailureReason::Fetch | FailureReason::Identity)
    }
}

impl std::fmt::Display for FailureReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a `fetch` failure happened — decides blame (contract §2.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FetchCause {
    /// The indexer answered 404/410/403 (or another non-retried status) for
    /// this item.
    Gone,
    /// Retries through 429/503/timeouts/transport ran out.
    IndexerUnavailable,
}

impl FetchCause {
    pub fn as_str(self) -> &'static str {
        match self {
            FetchCause::Gone => "gone",
            FetchCause::IndexerUnavailable => "indexer_unavailable",
        }
    }
    pub fn parse(s: &str) -> Option<FetchCause> {
        match s {
            "gone" => Some(FetchCause::Gone),
            "indexer_unavailable" => Some(FetchCause::IndexerUnavailable),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalOutcome {
    Completed,
    Failed,
    Cancelled,
}

impl TerminalOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            TerminalOutcome::Completed => "completed",
            TerminalOutcome::Failed => "failed",
            TerminalOutcome::Cancelled => "cancelled",
        }
    }
    pub fn parse(s: &str) -> Option<TerminalOutcome> {
        match s {
            "completed" => Some(TerminalOutcome::Completed),
            "failed" => Some(TerminalOutcome::Failed),
            "cancelled" => Some(TerminalOutcome::Cancelled),
            _ => None,
        }
    }
}

/// The salvage field of `job_pp_finished` (contract §2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Salvage {
    None,
    Pending,
}

impl Salvage {
    pub fn as_str(self) -> &'static str {
        match self {
            Salvage::None => "none",
            Salvage::Pending => "pending",
        }
    }
}

/// What the download phase fetched, for curator's re-grab budget.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fetched {
    pub success_articles: u64,
    pub total_articles: u64,
    pub bytes: u64,
}

impl Fetched {
    pub fn of(job: &Job) -> Fetched {
        let mut fetched = Fetched::default();
        for file in &job.files {
            for segment in &file.segments {
                fetched.total_articles += 1;
                if let SegmentState::Done { len, .. } = segment.state {
                    fetched.success_articles += 1;
                    fetched.bytes += u64::from(len);
                }
            }
        }
        fetched
    }
}

/// A committed publication (contract §2.1 `publication`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publication {
    pub path: String,
    pub generation: String,
    /// The deployed `runner-manifest-v1` digest, bare lowercase hex.
    pub manifest_digest: String,
    pub files: u32,
    pub cross_volume: bool,
}

/// The job param carrying the curator transfer token.
pub const TRANSFER_PARAM: &str = "monarr-transfer";

pub fn transfer_of(params: &[(String, String)]) -> Option<String> {
    params
        .iter()
        .find(|(key, _)| key == TRANSFER_PARAM)
        .map(|(_, value)| value.clone())
}

/// Contract §2.3. Since M6b the persisted status is the projection (a held
/// job is `JobStatus::Held`); `status_projected` stays on the wire as the
/// same value for consumers that read it.
pub fn projected_status(job: &Job) -> &'static str {
    job.status.as_str()
}

pub fn hold_retry_delay_seconds(attempts_made: u8) -> i64 {
    HOLD_RETRY_DELAYS_SECONDS[usize::from(attempts_made).min(HOLD_RETRY_DELAYS_SECONDS.len() - 1)]
}
/// Explicit request to hand a successful publication to Curator.
pub const DELIVERY_INTENT_PARAM: &str = "monarr-delivery";

pub fn has_delivery_intent(params: &[(String, String)]) -> bool {
    params
        .iter()
        .any(|(key, value)| key == DELIVERY_INTENT_PARAM && value == "1")
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Job {
    pub id: JobId,
    pub kind: JobKind,
    /// The **display** name. Free to change after admission: an obfuscated
    /// post names itself from its own par2 metadata the moment that lands,
    /// so this is not a stable identifier and nothing on disk may be keyed
    /// to it. Use [`Job::dir_name`] for storage.
    pub name: String,
    /// The **storage** name: the directory this job's files live under,
    /// fixed at admission and never changed.
    ///
    /// Split from `name` because renaming a job mid-download used to move
    /// its destination out from under the writers — the directory is
    /// recomputed from the name every time a writer spawns, so half the
    /// files would land in the old directory and half in the new one. A
    /// display name that can improve and a path that must not are two
    /// different things.
    ///
    /// Empty on a snapshot written before this existed; read it through
    /// `queue::job_dir_name`, which falls back to sanitizing `name` — the
    /// exact behaviour those jobs already had.
    #[serde(default)]
    pub dir_name: String,
    /// True while `name` is a stand-in rather than something the job's own
    /// documents said.
    ///
    /// Tracked as a flag instead of re-derived from the string, because a
    /// good placeholder is indistinguishable from a real title by
    /// inspection — `monarr · drunkenslug · cc310b99` reads as informative,
    /// which is the point of it, and a gate that asked "does this look
    /// like junk?" would refuse the real name when it finally arrived.
    #[serde(default)]
    pub name_provisional: bool,
    /// Explicit managed-consumer handoff intent, persisted at admission via
    /// the `monarr-delivery=1` parameter. Old snapshots deserialize false.
    #[serde(default)]
    pub delivery_lifecycle: bool,
    /// When this job entered the queue. With the history entry's
    /// completion time this is how long the whole thing took — the one
    /// duration nothing else records. `0` on snapshots written before it
    /// existed.
    #[serde(default)]
    pub queued_at_unix: i64,
    /// The name the job was admitted under, kept when it later renames
    /// itself from its own metadata so the *arr's original reference stays
    /// findable. Empty when the job never renamed.
    #[serde(default)]
    pub original_name: String,
    pub category: Option<String>,
    pub priority: i32,
    pub dupe: DupeInfo,
    /// Post-processing parameters, including e.g. Sonarr's `drone` tracking id.
    pub params: Vec<(String, String)>,
    pub files: Vec<FileEntry>,
    pub totals: JobTotals,
    pub status: JobStatus,
    /// Present only for [`JobKind::Torrent`]. Defaulted so version-1/2 queue
    /// documents retain their exact Usenet meaning when read by schema 3.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub torrent: Option<TorrentRecord>,
    /// Post-processing stages this job has entered, in order. Appended on
    /// every transition and persisted with the snapshot, so a daemon
    /// restart mid-pipeline does not erase where the time went. Defaulted
    /// on read: a queue.json written before this existed loads with an
    /// empty timeline rather than failing to parse.
    #[serde(default)]
    pub stages: Vec<StageSpan>,
}

impl Job {
    pub fn torrent_role(&self) -> Option<&'static str> {
        if self.kind != JobKind::Torrent {
            return None;
        }
        if self.torrent.is_some() {
            return Some("seed");
        }
        self.params
            .iter()
            .any(|(key, value)| key == "*Torrent:Acquisition" && value == "1")
            .then_some("acquisition")
    }
    pub fn seed_donor_job_id(&self) -> Option<JobId> {
        if self.torrent_role() != Some("acquisition") {
            return None;
        }
        self.params
            .iter()
            .find(|(key, _)| key == "*Torrent:Donor")
            .and_then(|(_, value)| value.parse().ok())
            .map(JobId)
    }
    /// New-work lifecycle policy is broader than an optional Curator handoff:
    /// every newly allocated Runner job gets reason-based recovery, while only
    /// jobs with delivery intent publish a Curator Delivery record. Old queue
    /// rows lack this marker and remain in the reviewed legacy cohort.
    pub fn lifecycle_eligible(&self) -> bool {
        self.delivery_lifecycle
            || self
                .params
                .iter()
                .any(|(key, value)| key == "*Runner:LifecycleEligible" && value == "1")
    }

    pub fn control(&self) -> Option<JobControl> {
        self.params
            .iter()
            .find(|(k, _)| k == CONTROL_PARAM)
            .and_then(|(_, v)| serde_json::from_str(v).ok())
    }
    /// The hold record: a held control, or one from a control version this
    /// build does not know (fenced like a hold). The status mirrors it —
    /// see [`Job::normalize_hold_status`].
    pub fn held(&self) -> bool {
        self.control()
            .is_some_and(|c| c.lifecycle == "held" || c.version != 1)
    }
    /// Stop the job without deciding why: `Held` when its control holds,
    /// `Paused` otherwise. For paths that quiesce a job (a writer stop, a
    /// deletion fence, an adopted control) and must not turn a hold into a
    /// person's pause or the reverse.
    pub fn stop(&mut self) {
        self.status = if self.held() {
            JobStatus::Held
        } else {
            JobStatus::Paused
        };
    }
    /// Make the status agree with the hold record, for a row read from
    /// anywhere this build did not write it in this process: the persisted
    /// queue, a replicated cluster record, an imported or adopted job.
    ///
    /// A 0.5.0 row stores a hold as `paused` + a held control: that is
    /// `Held` ([`HoldStatusChange::Held`], the expected upgrade path). A
    /// `held` status whose control no longer holds — a lost or clobbered
    /// control — is stopped without a hold, which is `Paused`, a person
    /// resumes it ([`HoldStatusChange::LostHold`]). That second case hides
    /// damage, so callers reading a row from storage log it.
    ///
    /// Only `Paused`/`Held` are rewritten. A worker control checkpoint can
    /// leave `Paused` (its `manual_pause`) beside a control of a version this
    /// build does not know (`version != 1`, which [`Job::held`] treats as a
    /// hold); such a row turns `Held` on its next load. No 0.5.0 write
    /// produces it.
    pub fn normalize_hold_status(&mut self) -> HoldStatusChange {
        let held = self.held();
        let (status, change) = match self.status {
            JobStatus::Paused if held => (JobStatus::Held, HoldStatusChange::Held),
            JobStatus::Held if !held => (JobStatus::Paused, HoldStatusChange::LostHold),
            status => (status, HoldStatusChange::Unchanged),
        };
        self.status = status;
        change
    }
    pub fn set_control(&mut self, control: &JobControl) {
        self.params.retain(|(k, _)| k != CONTROL_PARAM);
        self.params.push((
            CONTROL_PARAM.into(),
            serde_json::to_string(control).expect("control serializes"),
        ));
    }

    pub fn force_priority(&self) -> bool {
        self.priority >= PRIORITY_FORCE
    }

    /// A protocol-neutral successful-payload readiness fact for native
    /// consumers. Usenet jobs become ready only after a successful durable
    /// post-processing stamp; torrents become ready only after their selected
    /// payload passes piece checks.
    pub fn ready_at_unix(&self) -> Option<i64> {
        self.torrent
            .as_ref()
            .and_then(|torrent| torrent.ready_at_unix)
    }

    /// A terminal download checkpoint retained privately for PAR verification.
    pub fn file_needs_repair(&self, file: FileId) -> bool {
        self.params
            .iter()
            .any(|(key, _)| key == &format!("*File:repair:{}", file.0))
    }

    pub fn ready(&self) -> bool {
        if self.held() {
            return false;
        }
        match self.kind {
            JobKind::Torrent if self.torrent.is_some() => self.ready_at_unix().is_some(),
            JobKind::Torrent | JobKind::Nzb | JobKind::Url => self
                .params
                .iter()
                .any(|(key, value)| key == PP_DONE_PARAM && value == "SUCCESS"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn totals(size: u64, par: u64, failed: u64, par_failed: u64) -> JobTotals {
        JobTotals {
            size,
            par_size: par,
            failed_size: failed,
            failed_par_size: par_failed,
            ..Default::default()
        }
    }

    #[test]
    fn health_perfect_when_nothing_failed() {
        assert_eq!(Health::calc(&totals(1000, 200, 0, 0)), Health(1000));
        // par failures alone don't reduce health (non-par data is intact)
        assert_eq!(Health::calc(&totals(1000, 200, 50, 50)), Health(1000));
    }

    #[test]
    fn health_clamps_to_999_on_any_nonpar_failure() {
        // 1 byte of non-par failure out of 800 non-par bytes: ratio rounds to
        // 998 (floor division), and must never report 1000.
        let h = Health::calc(&totals(1000, 200, 1, 0));
        assert!(h < Health(1000) && h >= Health(998), "got {h:?}");
    }

    #[test]
    fn health_proportional() {
        // non-par = 800, non-par failed = 400 -> 500 per-mille
        assert_eq!(Health::calc(&totals(1000, 200, 400, 0)), Health(500));
        // everything non-par failed -> 0
        assert_eq!(Health::calc(&totals(1000, 200, 800, 0)), Health(0));
    }

    #[test]
    fn critical_health_zero_when_par_covers_half() {
        // good par (500) * 2 >= size (1000): repair always feasible
        assert_eq!(
            Health::calc_critical(&totals(1000, 500, 0, 0), false),
            Health(0)
        );
    }

    #[test]
    fn critical_health_formula() {
        // size=1000, goodPar=200 -> (1000-400)*1000/(1000-200) = 750
        assert_eq!(
            Health::calc_critical(&totals(1000, 200, 0, 0), false),
            Health(750)
        );
        // failed par shrinks goodPar: par=200 with 100 failed -> goodPar=100
        // (1000-200)*1000/(1000-100) = 888
        assert_eq!(
            Health::calc_critical(&totals(1000, 200, 100, 100), false),
            Health(888)
        );
    }

    #[test]
    fn critical_health_estimation_fallback() {
        // No par at all -> raw = 1000; with estimation allowed -> 850
        assert_eq!(
            Health::calc_critical(&totals(1000, 0, 0, 0), true),
            Health(850)
        );
        assert_eq!(
            Health::calc_critical(&totals(1000, 0, 0, 0), false),
            Health(1000)
        );
    }

    #[test]
    fn force_priority_threshold() {
        let mut job = Job {
            id: JobId(1),
            kind: JobKind::Nzb,
            name: "x".into(),
            dir_name: String::new(),
            name_provisional: false,
            delivery_lifecycle: false,
            queued_at_unix: 0,
            original_name: String::new(),
            category: None,
            priority: 100,
            dupe: DupeInfo::default(),
            params: vec![],
            files: vec![],
            totals: JobTotals::default(),
            status: JobStatus::Queued,
            torrent: None,
            stages: Vec::new(),
        };
        assert!(!job.force_priority());
        job.priority = PRIORITY_FORCE;
        assert!(job.force_priority());
    }

    #[test]
    fn usenet_ready_requires_successful_post_processing() {
        let mut job = Job {
            id: JobId(1),
            kind: JobKind::Nzb,
            name: "x".into(),
            dir_name: String::new(),
            name_provisional: false,
            delivery_lifecycle: false,
            queued_at_unix: 0,
            original_name: String::new(),
            category: None,
            priority: 0,
            dupe: DupeInfo::default(),
            params: vec![],
            files: vec![],
            totals: JobTotals::default(),
            status: JobStatus::Completed,
            torrent: None,
            stages: Vec::new(),
        };
        for failure in ["PAR_FAILURE", "UNPACK_FAILURE", "FAILURE/HEALTH"] {
            job.params = vec![(PP_DONE_PARAM.into(), failure.into())];
            assert!(!job.ready(), "{failure} is terminal, not ready");
        }
        job.params = vec![(PP_DONE_PARAM.into(), "SUCCESS_FAILURE".into())];
        assert!(
            !job.ready(),
            "a success-prefixed corrupt stamp must fail closed"
        );
        job.params = vec![(PP_DONE_PARAM.into(), "SUCCESS".into())];
        assert!(job.ready());
    }
    #[test]
    fn control_v1_golden_keeps_decimal_revision_and_ignores_future_fields() {
        let value: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/job-control-v1.json")).unwrap();
        let control: JobControl = serde_json::from_value(value.clone()).unwrap();
        let wire = serde_json::to_value(control).unwrap();
        for key in [
            "version",
            "revision",
            "lifecycle",
            "cause",
            "stage",
            "retry_policy",
            "message",
            "instance",
        ] {
            assert_eq!(wire[key], value[key]);
        }
    }

    #[test]
    fn held_is_its_own_persisted_status_and_a_050_row_loads_as_held() {
        assert_eq!(serde_json::to_string(&JobStatus::Held).unwrap(), "\"held\"");
        let control = |lifecycle: &str| JobControl {
            expiry_pending: false,
            version: 1,
            revision: "1".into(),
            lifecycle: lifecycle.into(),
            cause: "capacity".into(),
            stage: "download_write".into(),
            retry_policy: "scheduled_retry".into(),
            message: String::new(),
            instance: "i".into(),
            previous_status: Some(JobStatus::Downloading),
            manual_pause: false,
            retry_attempt: 0,
            next_retry_at_unix: None,
            blocked_since_unix: None,
            released_at_unix: None,
            deadline_in_s: None,
            deadline_unix: None,
        };
        let mut job = Job {
            id: JobId(1),
            kind: JobKind::Nzb,
            name: "x".into(),
            dir_name: String::new(),
            name_provisional: false,
            delivery_lifecycle: false,
            queued_at_unix: 0,
            original_name: String::new(),
            category: None,
            priority: 0,
            dupe: DupeInfo::default(),
            params: vec![],
            files: vec![],
            totals: JobTotals::default(),
            status: JobStatus::Paused,
            torrent: None,
            stages: Vec::new(),
        };
        // A person's pause is not a hold.
        assert_eq!(job.normalize_hold_status(), HoldStatusChange::Unchanged);
        assert_eq!(job.status, JobStatus::Paused);
        // 0.5.0 stored a hold as `paused` + a held control.
        job.set_control(&control("held"));
        assert_eq!(job.normalize_hold_status(), HoldStatusChange::Held);
        assert_eq!(job.status, JobStatus::Held);
        assert_eq!(projected_status(&job), "held");
        // A `held` status whose control was released is a plain stop.
        job.set_control(&control("running"));
        assert_eq!(job.normalize_hold_status(), HoldStatusChange::LostHold);
        assert_eq!(job.status, JobStatus::Paused);
        // Only a stopped status is rewritten.
        job.status = JobStatus::Queued;
        job.set_control(&control("held"));
        assert_eq!(job.normalize_hold_status(), HoldStatusChange::Unchanged);
        assert_eq!(job.status, JobStatus::Queued);
    }
}
