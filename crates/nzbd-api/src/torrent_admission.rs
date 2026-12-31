//! Native BitTorrent admission and runtime reconciliation.
use axum::extract::State;
use axum::http::{header::CONTENT_TYPE, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router};
use nzbd_engine::backend::{
    BackendAdapterPort, BackendCommand, BackendFact, RemovalOutcome, SafeError, StopReason,
};
use nzbd_engine::torrent_runtime::{validate_removal_payload, RemovalRefusal};
use nzbd_engine::{AddOpts, EngineHandle};
use nzbd_state::torrent_sources::PendingSourceStore;
use nzbd_torrent::{
    inspect_metainfo, PayloadLayout, TorrentAddConfig, TorrentPhase as EnginePhase,
    TorrentRegistry, TorrentSession, TorrentSourceFetchLimits,
};
use nzbd_types::{
    JobId, SeedPolicy, TorrentFileRecord, TorrentPhase, TorrentRecord, TorrentSource,
};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[derive(Clone)]
pub struct TorrentAdmissionService {
    engine: EngineHandle,
    session: TorrentSession,
    registry: Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
    state_dir: PathBuf,
    proxy_enabled: bool,
    dht_enabled: bool,
    default_seed_policy: SeedPolicy,
    category_seed_policies: HashMap<String, SeedPolicy>,
    category_payload_roots: Arc<std::sync::RwLock<HashMap<String, PathBuf>>>,
    upload_limit_bps: Option<u64>,
    source_fetch_limits: TorrentSourceFetchLimits,
    stopped: Arc<std::sync::atomic::AtomicBool>,
    seed_reconcile: Arc<tokio::sync::Mutex<()>>,
    forgotten: Arc<tokio::sync::Mutex<std::collections::HashSet<JobId>>>,
    metadata_tasks: Arc<tokio::sync::Mutex<HashMap<JobId, tokio::task::JoinHandle<()>>>>,
    acquisition_writers: Arc<std::sync::Mutex<HashMap<JobId, usize>>>,
    acquisition_task: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>>,
    #[cfg(test)]
    before_managed_add: Option<Arc<dyn Fn() -> Result<(), AdmissionError> + Send + Sync>>,
}

#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    #[error("{0}")]
    Torrent(#[from] nzbd_torrent::TorrentError),
    #[error("{0}")]
    Engine(#[from] nzbd_engine::EngineError),
    #[error("{0}")]
    State(#[from] nzbd_state::StateError),
    #[error("torrent descriptor I/O failed")]
    Io(#[from] std::io::Error),
    #[error("invalid torrent source encoding")]
    Encoding,
    #[error("pending torrent admission disappeared")]
    MissingPending,
    #[error("torrent backend adapter has already been taken")]
    MissingBackendAdapter,
    #[error("torrent metainfo exceeds the configured limit")]
    MetainfoTooLarge,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionResult {
    pub id: JobId,
    pub created: bool,
    pub info_hash: String,
}

#[derive(Clone)]
struct Association {
    identity: nzbd_torrent::EngineIdentity,
    /// `None` means that the engine's initial paused state has not yet been
    /// reconciled with a queue-owner control. Managed admission deliberately
    /// starts paused, while the durable queue starts runnable.
    applied_pause: Option<bool>,
    /// A start the engine cannot take yet, which the poll issues. Passed on
    /// during a disk check, it would begin a second check of the same files,
    /// and whichever check ends last fails the torrent. After an engine error
    /// the torrent must first be restarted, which checks the disk.
    start_after_check: bool,
    error_restarts: ErrorRestarts,
    content_path: PathBuf,
    files: Vec<PathBuf>,
    uploaded_base: u64,
    engine_uploaded_origin: Option<u64>,
    last_engine_progress: u64,
    last_engine_scanned: u64,
    last_engine_uploaded: u64,
    ready_emitted: bool,
    error_emitted: bool,
}

/// Paces the restarts of a torrent that keeps failing. Each one reads the
/// whole payload, so they must not follow each other without pause.
#[derive(Clone, Default)]
struct ErrorRestarts {
    /// Restarts since the torrent last did useful work.
    count: u32,
    not_before: Option<std::time::Instant>,
}

impl ErrorRestarts {
    const FIRST_DELAY: std::time::Duration = std::time::Duration::from_secs(30);
    const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(60 * 60);

    /// Whether a torrent now in an error state may restart. The first restart
    /// is immediate. A later one waits, twice as long each time, from when
    /// this is first asked.
    fn allow(&mut self, now: std::time::Instant) -> bool {
        if self.count > 0 {
            let doublings = (self.count - 1).min(16);
            let delay = (Self::FIRST_DELAY * (1 << doublings)).min(Self::MAX_DELAY);
            if now < *self.not_before.get_or_insert(now + delay) {
                return false;
            }
        }
        self.count += 1;
        self.not_before = None;
        true
    }
}

impl Association {
    /// Follow the torrent to its new engine handle, whose upload counter
    /// starts again at zero.
    fn reattach(&mut self, identity: nzbd_torrent::EngineIdentity) {
        self.identity = identity;
        self.keep_uploads();
    }

    /// Keep the uploads counted so far, because the engine counts from zero
    /// each time the torrent goes live.
    fn keep_uploads(&mut self) {
        let origin = self.engine_uploaded_origin.unwrap_or(0);
        self.uploaded_base += self.last_engine_uploaded.saturating_sub(origin);
        self.engine_uploaded_origin = Some(0);
        self.last_engine_uploaded = 0;
    }

    /// The torrent's uploads so far, given the engine's current count.
    fn count_uploads(&mut self, engine_uploaded: u64) -> u64 {
        if engine_uploaded < self.last_engine_uploaded {
            self.keep_uploads();
        }
        let origin = *self.engine_uploaded_origin.get_or_insert(engine_uploaded);
        self.uploaded_base
            .saturating_add(engine_uploaded.saturating_sub(origin))
    }

    /// Whether a sample shows new verified data, or uploads once the payload
    /// is complete. A torrent that uploads what it has can still be failing
    /// every write.
    fn does_its_work(&self, stats: &nzbd_torrent::TorrentStats) -> bool {
        stats.phase == EnginePhase::Live
            && (stats.progress_bytes > self.last_engine_progress
                || (stats.finished && stats.uploaded_bytes > self.last_engine_uploaded))
    }

    /// Record an engine sample and report whether any counter advanced. A
    /// moving disk check counts, so a long one does not look idle and yield
    /// its download slot.
    fn advanced(&mut self, stats: &nzbd_torrent::TorrentStats) -> bool {
        let advanced = stats.progress_bytes > self.last_engine_progress
            || stats.scanned_bytes > self.last_engine_scanned
            || stats.uploaded_bytes > self.last_engine_uploaded;
        self.last_engine_progress = if stats.progress_is_settled() {
            stats.progress_bytes
        } else {
            self.last_engine_progress.max(stats.progress_bytes)
        };
        self.last_engine_scanned = stats.scanned_bytes;
        self.last_engine_uploaded = self.last_engine_uploaded.max(stats.uploaded_bytes);
        advanced
    }
}

struct AcquisitionWriter {
    job: JobId,
    writers: Arc<std::sync::Mutex<HashMap<JobId, usize>>>,
}

impl Drop for AcquisitionWriter {
    fn drop(&mut self) {
        let mut writers = self.writers.lock().unwrap();
        if let Some(count) = writers.get_mut(&self.job) {
            *count -= 1;
            if *count == 0 {
                writers.remove(&self.job);
            }
        }
    }
}

impl TorrentAdmissionService {
    pub fn new(
        engine: EngineHandle,
        session: TorrentSession,
        state_dir: PathBuf,
        proxy_enabled: bool,
        dht_enabled: bool,
    ) -> Self {
        Self {
            engine,
            registry: Arc::new(tokio::sync::Mutex::new(TorrentRegistry::new(
                session.clone(),
            ))),
            associations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            session,
            state_dir,
            proxy_enabled,
            dht_enabled,
            default_seed_policy: SeedPolicy::default(),
            category_seed_policies: HashMap::new(),
            category_payload_roots: Arc::new(std::sync::RwLock::new(HashMap::new())),
            upload_limit_bps: None,
            source_fetch_limits: TorrentSourceFetchLimits::default(),
            stopped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            seed_reconcile: Default::default(),
            forgotten: Default::default(),
            metadata_tasks: Default::default(),
            acquisition_writers: Default::default(),
            acquisition_task: Default::default(),
            #[cfg(test)]
            before_managed_add: None,
        }
    }

    pub fn with_source_fetch_limits(mut self, limits: TorrentSourceFetchLimits) -> Self {
        self.source_fetch_limits = limits;
        self
    }

    pub fn with_category_payload_roots(mut self, roots: HashMap<String, PathBuf>) -> Self {
        self.category_payload_roots = Arc::new(std::sync::RwLock::new(roots));
        self
    }

    pub fn register_category_payload_root(&self, category: String, root: PathBuf) {
        self.category_payload_roots
            .write()
            .unwrap()
            .insert(category, root);
    }

    pub fn max_request_body_bytes(&self) -> usize {
        self.source_fetch_limits.max_metainfo_bytes
    }

    pub fn output_root(&self) -> &Path {
        self.session.output_root()
    }

    pub fn seed_defaults(&self, category: Option<&str>) -> SeedPolicy {
        let category = category.and_then(|name| {
            self.category_seed_policies
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, policy)| policy)
        });
        let mut policy = nzbd_engine::torrent_runtime::normalized_seed_policy(
            category
                .and_then(|p| p.ratio_limit)
                .or(self.default_seed_policy.ratio_limit),
            category
                .and_then(|p| p.time_limit_secs)
                .or(self.default_seed_policy.time_limit_secs),
        );
        policy.stop_on_complete = category
            .unwrap_or(&self.default_seed_policy)
            .stop_on_complete;
        policy
    }

    pub fn with_transfer_policy(
        mut self,
        default_seed_policy: SeedPolicy,
        category_seed_policies: HashMap<String, SeedPolicy>,
        upload_limit_bps: Option<u64>,
    ) -> Self {
        self.default_seed_policy = default_seed_policy;
        self.category_seed_policies = category_seed_policies;
        self.upload_limit_bps = upload_limit_bps;
        self
    }

    pub async fn admit_raw(
        &self,
        bytes: Vec<u8>,
        opts: AddOpts,
    ) -> Result<AdmissionResult, AdmissionError> {
        if nzbd_engine::torrent_acquisitions::managed_token(&opts.params)?.is_some() {
            let reservation = self
                .reserve_managed(TorrentSource::Metainfo, &bytes, opts.clone())
                .await?;
            if !reservation.pending {
                return self.managed_replay(reservation.id).await;
            }
            let service = self.clone();
            // The request can vanish while a descriptor write is blocking.
            // The owned task retains its writer receipt until that I/O exits.
            return tokio::spawn(async move {
                let _writer = service
                    .acquire_native_writer(reservation.id)
                    .ok_or(AdmissionError::MissingPending)?;
                let row = service
                    .engine
                    .export_job(reservation.id)
                    .await?
                    .ok_or(AdmissionError::MissingPending)?;
                service
                    .engine
                    .cache_native_torrent_blob(&row, false, bytes.clone())
                    .await?;
                if !service
                    .engine
                    .confirm_managed_torrent_source(reservation.id, native_submission(&row)?)
                    .await?
                {
                    return Err(AdmissionError::MissingPending);
                }
                let result = service
                    .finish(Some(reservation.id), bytes, TorrentSource::Metainfo, opts)
                    .await;
                if let Err(error) = &result {
                    service
                        .handle_native_metadata_failure(reservation.id, error)
                        .await;
                }
                result
            })
            .await
            .map_err(|_| nzbd_engine::EngineError::Closed)?;
        }
        self.finish(None, bytes, TorrentSource::Metainfo, opts)
            .await
    }

    pub async fn admit_source(
        &self,
        source: TorrentSource,
        secret: String,
        opts: AddOpts,
    ) -> Result<AdmissionResult, AdmissionError> {
        match source {
            TorrentSource::Magnet => {
                nzbd_torrent::validate_magnet_source(&secret, self.proxy_enabled)?;
                self.session.validate_magnet_discovery(&secret)?;
            }
            TorrentSource::Url => {
                let url = url::Url::parse(&secret).map_err(|_| AdmissionError::Encoding)?;
                if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
                    return Err(AdmissionError::Encoding);
                }
            }
            TorrentSource::Metainfo => return Err(AdmissionError::Encoding),
        }
        if nzbd_engine::torrent_acquisitions::managed_token(&opts.params)?.is_some() {
            let reservation = self
                .reserve_managed(source, secret.as_bytes(), opts)
                .await?;
            if !reservation.pending {
                return self.managed_replay(reservation.id).await;
            }
            let service = self.clone();
            return tokio::spawn(async move {
                let _writer = service
                    .acquire_native_writer(reservation.id)
                    .ok_or(AdmissionError::MissingPending)?;
                let row = service
                    .engine
                    .export_job(reservation.id)
                    .await?
                    .ok_or(AdmissionError::MissingPending)?;
                if !reservation.source_ready {
                    service
                        .engine
                        .cache_native_torrent_blob(&row, false, secret.into_bytes())
                        .await?;
                    if !service
                        .engine
                        .confirm_managed_torrent_source(reservation.id, native_submission(&row)?)
                        .await?
                    {
                        return Err(AdmissionError::MissingPending);
                    }
                }
                service.start_managed_metadata(reservation.id).await;
                Ok(AdmissionResult {
                    id: reservation.id,
                    created: reservation.created,
                    info_hash: String::new(),
                })
            })
            .await
            .map_err(|_| nzbd_engine::EngineError::Closed)?;
        }
        let job = self
            .engine
            .reserve_torrent_admission(source, secret.as_bytes().to_vec(), opts.clone())
            .await?;
        let attempt = async {
            let bytes = match source {
                TorrentSource::Magnet => self.session.resolve_magnet_metadata(secret).await?,
                TorrentSource::Url => {
                    nzbd_torrent::fetch_torrent_source(
                        &secret,
                        self.source_fetch_limits,
                        self.proxy_enabled,
                    )
                    .await?
                }
                TorrentSource::Metainfo => return Err(AdmissionError::Encoding),
            };
            self.finish(Some(job), bytes, source, opts).await
        }
        .await;
        if attempt.is_err() {
            // Cancellation is conditional on the reservation still being
            // pending. If `finish` committed before a later managed-engine
            // failure, the owner returns false and the durable job remains.
            self.engine.cancel_torrent_admission(job).await?;
        }
        attempt
    }

    async fn reserve_managed(
        &self,
        source: TorrentSource,
        bytes: &[u8],
        opts: AddOpts,
    ) -> Result<nzbd_engine::torrent_acquisitions::ManagedTorrentReservation, AdmissionError> {
        if !self.engine.native_torrent_delivery_supported() {
            return Err(nzbd_engine::EngineError::RequestConflict(
                "native torrent Deliveries require standalone Runner".into(),
            )
            .into());
        }
        let fingerprint =
            nzbd_engine::torrent_acquisitions::submission_fingerprint(source, bytes, &opts)?;
        let mut category = opts.category.clone();
        if let Some(requested) = category.as_deref() {
            category = self
                .category_seed_policies
                .keys()
                .chain(self.category_payload_roots.read().unwrap().keys())
                .find(|name| name.eq_ignore_ascii_case(requested))
                .cloned()
                .or(category);
        }
        let mut policy = self.seed_defaults(category.as_deref());
        if let Some(ratio) = opts.seed_ratio_limit {
            policy.ratio_limit = Some(ratio);
        }
        if let Some(time) = opts.seed_time_limit_secs {
            policy.time_limit_secs = Some(time);
        }
        if let Some(stop) = opts.stop_seeding_on_complete {
            policy.stop_on_complete = stop;
        }
        let root = category
            .as_ref()
            .and_then(|name| {
                self.category_payload_roots
                    .read()
                    .unwrap()
                    .get(name)
                    .cloned()
            })
            .unwrap_or_else(|| self.session.output_root().to_path_buf());
        Ok(self
            .engine
            .reserve_managed_torrent_admission(
                source,
                fingerprint,
                opts,
                nzbd_engine::torrent_acquisitions::ManagedTorrentDefaults {
                    category,
                    seed_policy: policy,
                    payload_root: root,
                },
            )
            .await?)
    }

    async fn managed_replay(&self, id: JobId) -> Result<AdmissionResult, AdmissionError> {
        let hash = self
            .engine
            .export_job(id)
            .await?
            .and_then(|job| {
                job.params
                    .into_iter()
                    .find(|(key, _)| key == nzbd_engine::torrent_acquisitions::INFO_HASH_PARAM)
                    .map(|(_, value)| value)
            })
            .unwrap_or_default();
        Ok(AdmissionResult {
            id,
            created: false,
            info_hash: hash,
        })
    }

    fn disposition_fenced(&self, id: JobId) -> bool {
        self.engine
            .snapshot()
            .job_disposition_fences
            .contains_key(&id)
    }

    fn acquire_native_writer(&self, job: JobId) -> Option<AcquisitionWriter> {
        let mut writers = self.acquisition_writers.lock().unwrap();
        if self.disposition_fenced(job) {
            return None;
        }
        *writers.entry(job).or_default() += 1;
        Some(AcquisitionWriter {
            job,
            writers: self.acquisition_writers.clone(),
        })
    }

    /// A durable owner fence closes all three admission/copy entry points
    /// before the API can use an idle writer lane as acknowledgement.
    pub(crate) async fn disposition_backend_stopped(&self, id: JobId, transfer: &str) -> bool {
        let snapshot = self.engine.snapshot();
        if snapshot
            .job_disposition_fences
            .get(&id)
            .is_none_or(|token| token != transfer)
        {
            return false;
        }
        if self.acquisition_writers.lock().unwrap().contains_key(&id) {
            return false;
        }
        self.metadata_tasks
            .lock()
            .await
            .get(&id)
            .is_none_or(|task| task.is_finished())
    }

    async fn start_managed_metadata(&self, id: JobId) {
        let mut tasks = self.metadata_tasks.lock().await;
        tasks.retain(|_, task| !task.is_finished());
        if self.disposition_fenced(id) || tasks.contains_key(&id) || tasks.len() >= 8 {
            return;
        }
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let service = self.clone();
        tasks.insert(
            id,
            tokio::spawn(async move {
                let result = service.resolve_managed_metadata(id).await;
                if let Err(error) = result {
                    if !service.stopped.load(std::sync::atomic::Ordering::SeqCst)
                        && !service.disposition_fenced(id)
                    {
                        service.handle_native_metadata_failure(id, &error).await;
                    }
                }
            }),
        );
    }

    async fn handle_native_metadata_failure(&self, id: JobId, error: &AdmissionError) {
        use nzbd_torrent::TorrentError;
        let (cause, not_before, permanent) = match error {
            AdmissionError::MissingPending => return,
            AdmissionError::Torrent(
                TorrentError::TorrentSourceRequestFailed { .. }
                | TorrentError::TorrentSourceTimeout { .. }
                | TorrentError::MagnetMetadataTimeout,
            ) => (Some(nzbd_types::HoldCause::StorageUnavailable), None, false),
            AdmissionError::Torrent(TorrentError::TorrentSourceRetry {
                not_before_unix, ..
            }) => (
                Some(nzbd_types::HoldCause::StorageUnavailable),
                *not_before_unix,
                false,
            ),
            AdmissionError::Torrent(TorrentError::TorrentSourceHttpStatus { status, .. })
                if *status >= 500 =>
            {
                (Some(nzbd_types::HoldCause::StorageUnavailable), None, false)
            }
            AdmissionError::Io(error) => (nzbd_engine::io_error_hold_cause(error), None, false),
            // A lifecycle error is an inventory error already rendered to
            // text, with no errno attached; the stderr rule reads it.
            AdmissionError::Engine(nzbd_engine::EngineError::Lifecycle(message))
                if nzbd_engine::stderr_hold_cause(message).is_some() =>
            {
                (nzbd_engine::stderr_hold_cause(message), None, false)
            }
            AdmissionError::State(nzbd_state::StateError::Io { source, .. }) => {
                (nzbd_engine::io_error_hold_cause(source), None, false)
            }
            // Contract §2.3: only environmental causes hold; anything else
            // ends the acquisition rather than waiting on a review.
            _ => (None, None, true),
        };
        // Review #280-10: a cause that is not environmental never holds —
        // the acquisition ends as a typed terminal instead.
        let cause = match cause {
            Some(cause) if !permanent => cause,
            _ => {
                let (reason, fetch_cause) = native_metadata_failure(error);
                if self.engine.fail_native_torrent(id,None,reason,fetch_cause,"torrent_metadata".into(),format!("Torrent metadata is invalid or permanently unavailable ({error}); start a fresh Grab to change the source"),false).await.unwrap_or(false) {
                    self.drain_native_failure(id).await;
                }
                return;
            }
        };
        let _ = self
            .engine
            .hold_job_until(
                id,
                cause,
                "torrent_metadata",
                "Torrent metadata could not be resolved; retry or remove this acquisition",
                not_before,
            )
            .await;
    }

    async fn drain_native_failure(&self, id: JobId) {
        let Ok(Some(row)) = self.engine.export_job(id).await else {
            return;
        };
        if row.status != nzbd_types::JobStatus::Failed {
            return;
        }
        let Some(stage) = row
            .params
            .iter()
            .find(|(key, _)| key == "Failure:Stage")
            .map(|(_, value)| value.clone())
        else {
            return;
        };
        if !matches!(stage.as_str(), "torrent_metadata" | "torrent_source") {
            return;
        }
        let donor = nzbd_engine::torrent_acquisitions::donor(&row);
        let keep = row
            .params
            .iter()
            .any(|(key, value)| key == "*Runner:KeepOnFailure" && value == "1");
        let done = row
            .params
            .iter()
            .any(|(key, value)| key == "*Torrent:FailureRecorded" && value == "1")
            && (stage != "torrent_metadata"
                || row.params.iter().any(|(key, value)| {
                    key == "Delivery:SourceCleanup"
                        && value == if keep { "kept" } else { "deleted" }
                }));
        if done {
            return;
        }
        if !keep && stage == "torrent_metadata" {
            let Ok(Some(claimed)) = self.engine.claim_native_failure_cleanup(id).await else {
                return;
            };
            if self
                .engine
                .retire_native_torrent_blobs(&claimed)
                .await
                .is_err()
            {
                return;
            }
        }
        let cleanup_complete = stage == "torrent_metadata";
        let _ = self
            .engine
            .fail_native_torrent(
                id,
                donor,
                nzbd_types::FailureReason::Io,
                None,
                stage,
                "Torrent source is permanently unavailable; start a fresh Grab".into(),
                cleanup_complete,
            )
            .await;
    }

    async fn resolve_managed_metadata(&self, id: JobId) -> Result<(), AdmissionError> {
        let row = self
            .engine
            .export_job(id)
            .await?
            .ok_or(AdmissionError::MissingPending)?;
        if row.held()
            || !row.params.iter().any(|(key, value)| {
                key == nzbd_engine::torrent_acquisitions::SOURCE_READY_PARAM && value == "1"
            })
        {
            return Ok(());
        }
        let pending = self
            .engine
            .native_torrent_pending(id)
            .await?
            .ok_or(AdmissionError::MissingPending)?;
        let bytes = if let Some(bytes) = self.engine.native_torrent_blob(&row, true).await? {
            bytes
        } else {
            let source = self
                .engine
                .native_torrent_blob(&row, false)
                .await?
                .ok_or(AdmissionError::MissingPending)?;
            let bytes = match pending.source {
                TorrentSource::Metainfo => source,
                TorrentSource::Magnet => {
                    self.session
                        .resolve_magnet_metadata(
                            String::from_utf8(source).map_err(|_| AdmissionError::Encoding)?,
                        )
                        .await?
                }
                TorrentSource::Url => {
                    nzbd_torrent::fetch_torrent_source(
                        &String::from_utf8(source).map_err(|_| AdmissionError::Encoding)?,
                        self.source_fetch_limits,
                        self.proxy_enabled,
                    )
                    .await?
                }
            };
            inspect_metainfo(&bytes, self.proxy_enabled, self.dht_enabled)?;
            self.engine
                .cache_native_torrent_blob(&row, true, bytes)
                .await?
        };
        if self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let current = self
            .engine
            .export_job(id)
            .await?
            .ok_or(AdmissionError::MissingPending)?;
        if current.held() {
            return Ok(());
        }
        let opts = AddOpts {
            category: pending.category,
            priority: pending.priority,
            paused: pending.paused,
            seed_ratio_limit: pending.seed_ratio_limit,
            seed_time_limit_secs: pending.seed_time_limit_secs,
            stop_seeding_on_complete: pending.stop_seeding_on_complete,
            params: pending.params,
            client: pending.client,
            torrent_tags: pending.torrent_tags,
            ..Default::default()
        };
        self.finish(Some(id), bytes, pending.source, opts).await?;
        Ok(())
    }

    /// Reconcile queue-authorized descriptors and pending secret sidecars.
    /// Orphans are removed; linked sources remain until `finish` has made the
    /// descriptor and structural replacement durable.
    pub async fn recover(&self) -> Result<Vec<AdmissionResult>, AdmissionError> {
        self.recover_active().await?;
        self.recover_pending().await
    }

    /// Restore durable torrents without waiting for network-sourced admissions.
    pub async fn recover_active(&self) -> Result<(), AdmissionError> {
        // Recovery plans are captured in owner order, alongside current
        // admissions and linkage; a separately loaded disk snapshot can lag.
        let snapshot = self.engine.recovery_document().await?;
        let source_store = PendingSourceStore::open(&self.state_dir)?;
        let linked = snapshot
            .pending_admissions
            .iter()
            .map(|pending| pending.job_id)
            .collect::<std::collections::HashSet<_>>();
        for orphan in source_store
            .inventory()?
            .into_iter()
            .filter(|job| !linked.contains(job))
        {
            // A new admission may have linked this sidecar since the plan was
            // captured. Only the owner can authorize cleanup against live state.
            self.engine.remove_orphan_torrent_source(orphan).await?;
        }

        let mut payload_roots = vec![self.session.output_root().to_path_buf()];
        payload_roots.extend(
            self.category_payload_roots
                .read()
                .unwrap()
                .values()
                .cloned(),
        );
        for job in &snapshot.jobs {
            if job.params.iter().any(|(key, value)| {
                key == nzbd_engine::torrent_acquisitions::OWNED_SEED_PARAM && value == "1"
            }) {
                if let Some(record) = &job.torrent {
                    if nzbd_engine::torrent_acquisitions::seed_retirement(job).is_some()
                        || record.removal_intent.is_some()
                        || record.removal_outcome.is_some()
                    {
                        continue;
                    }
                    self.ensure_owned_seed_root(job.id, &record.payload_root)
                        .await?;
                    payload_roots.push(record.payload_root.clone());
                }
            }
        }
        for job in &snapshot.jobs {
            if nzbd_engine::torrent_acquisitions::seed_retirement(job)
                .is_some_and(|marker| marker.phase == "requested")
            {
                self.attach_seed(job.id).await?;
            }
        }
        let restore_plan = nzbd_engine::torrent_runtime::plan_restore_with_roots(
            &snapshot.jobs,
            &HashMap::new(),
            &payload_roots,
            &std::collections::HashSet::new(),
        );
        if !restore_plan.diagnostics.is_empty() {
            tracing::warn!(
                rejected = restore_plan.diagnostics.len(),
                "torrent recovery left unsafe or terminal records fenced"
            );
        }

        for request in restore_plan.requests {
            let job = snapshot.jobs.iter().find(|job| job.id == request.job);
            let Some(job) = job else {
                continue;
            };
            let Some(torrent) = &job.torrent else {
                continue;
            };
            if nzbd_engine::torrent_acquisitions::seed_retirement(job).is_some() {
                continue;
            }
            let payload_root = if torrent.payload_root.as_os_str().is_empty() {
                self.session.output_root()
            } else {
                &torrent.payload_root
            };
            if !payload_roots.iter().any(|root| root == payload_root)
                && !self
                    .category_payload_roots
                    .read()
                    .unwrap()
                    .values()
                    .any(|root| root == payload_root)
            {
                tracing::warn!(
                    job = job.id.0,
                    "torrent recovery refused an unauthorized payload root"
                );
                continue;
            }
            let bytes = self.read_seed_descriptor(job).await?;
            let descriptor = inspect_metainfo(&bytes, self.proxy_enabled, self.dht_enabled)?;
            let layout = payload_layout(job);
            let content_path = descriptor.content_path(payload_root, layout);
            let files = descriptor
                .files
                .iter()
                .map(|(path, _)| path.clone())
                .collect();
            let mut registry = self.registry.lock().await;
            let identities = registry
                .restore_selected([nzbd_torrent::RestoreDescriptor {
                    metainfo: bytes,
                    expected_info_hash_v1: request.info_hash_v1,
                    preferred_id: request.preferred_engine_id,
                    selected_files: Some(request.selected_files),
                    output_root: (!torrent.payload_root.as_os_str().is_empty())
                        .then(|| torrent.payload_root.clone()),
                    layout,
                }])
                .await?;
            if let Some(identity) = identities.into_iter().next() {
                let engine_uploaded_origin = upload_origin(&registry, &identity);
                self.associations.lock().await.insert(
                    job.id,
                    Association {
                        identity,
                        applied_pause: None,
                        start_after_check: false,
                        error_restarts: ErrorRestarts::default(),
                        content_path,
                        files,
                        uploaded_base: torrent.uploaded_bytes,
                        engine_uploaded_origin,
                        last_engine_progress: torrent.downloaded_bytes,
                        last_engine_scanned: 0,
                        last_engine_uploaded: 0,
                        ready_emitted: torrent.ready_at_unix.is_some(),
                        error_emitted: false,
                    },
                );
            }
        }
        Ok(())
    }

    /// Retry pending sources after the API listener is ready. Magnet lookup
    /// can take 120 seconds per job and must not hold the health check offline.
    pub async fn recover_pending(&self) -> Result<Vec<AdmissionResult>, AdmissionError> {
        // Recovery plans are captured in owner order, alongside current
        // admissions and linkage; a separately loaded disk snapshot can lag.
        let snapshot = self.engine.recovery_document().await?;
        let source_store = PendingSourceStore::open(&self.state_dir)?;
        let mut restored = Vec::new();
        for pending in snapshot.pending_admissions {
            if snapshot.jobs.iter().any(|row| {
                row.id == pending.job_id && nzbd_engine::torrent_acquisitions::is_acquisition(row)
            }) {
                self.start_managed_metadata(pending.job_id).await;
                continue;
            }
            let opts = AddOpts {
                category: pending.category.clone(),
                priority: pending.priority,
                paused: pending.paused,
                seed_ratio_limit: pending.seed_ratio_limit,
                seed_time_limit_secs: pending.seed_time_limit_secs,
                stop_seeding_on_complete: pending.stop_seeding_on_complete,
                params: pending.params.clone(),
                client: pending.client.clone(),
                torrent_tags: pending.torrent_tags.clone(),
                ..Default::default()
            };
            let attempt: Result<AdmissionResult, AdmissionError> = async {
                let source_bytes = source_store.read(pending.job_id)?;
                let bytes = match pending.source {
                    TorrentSource::Magnet => {
                        self.session
                            .resolve_magnet_metadata(
                                String::from_utf8(source_bytes)
                                    .map_err(|_| AdmissionError::Encoding)?,
                            )
                            .await?
                    }
                    TorrentSource::Url => {
                        nzbd_torrent::fetch_torrent_source(
                            &String::from_utf8(source_bytes)
                                .map_err(|_| AdmissionError::Encoding)?,
                            self.source_fetch_limits,
                            self.proxy_enabled,
                        )
                        .await?
                    }
                    TorrentSource::Metainfo => source_bytes,
                };
                self.finish(Some(pending.job_id), bytes, pending.source, opts)
                    .await
            }
            .await;
            match attempt {
                Ok(result) => restored.push(result),
                Err(AdmissionError::MissingPending) => tracing::info!(
                    job = pending.job_id.0,
                    "pending torrent admission was removed during recovery"
                ),
                Err(error)
                    if pending.source == TorrentSource::Magnet
                        && deterministic_magnet_recovery_failure(&error) =>
                {
                    match self.engine.cancel_torrent_admission(pending.job_id).await {
                        Ok(true) => tracing::warn!(
                            job = pending.job_id.0,
                            error = %error,
                            "deterministically rejected pending magnet was removed during recovery"
                        ),
                        Ok(false) => tracing::info!(
                            job = pending.job_id.0,
                            "pending torrent admission was removed during recovery"
                        ),
                        Err(cancel_error) => tracing::error!(
                            job = pending.job_id.0,
                            error = %cancel_error,
                            "could not remove rejected pending magnet; continuing recovery"
                        ),
                    }
                }
                Err(error) => tracing::warn!(
                    job = pending.job_id.0,
                    source = ?pending.source,
                    error = %error,
                    "pending torrent admission could not be recovered; continuing with later jobs"
                ),
            }
        }
        Ok(restored)
    }

    /// Start the single consumer of queue-owner backend controls. The daemon
    /// still decides when this feature-gated service is mounted; once it is,
    /// controls remain ordered on the existing backend FIFO.
    pub fn spawn_backend_executor(&self) -> Result<tokio::task::JoinHandle<()>, AdmissionError> {
        let adapter = self
            .engine
            .take_backend_adapter()
            .ok_or(AdmissionError::MissingBackendAdapter)?;
        let registry = self.registry.clone();
        let associations = self.associations.clone();
        let upload_limit_bps = self.upload_limit_bps;
        let stored = StoredTorrents {
            engine: self.engine.clone(),
            state_dir: self.state_dir.clone(),
            default_root: self.session.output_root().to_path_buf(),
            proxy_enabled: self.proxy_enabled,
            dht_enabled: self.dht_enabled,
        };
        let seed_reconcile = self.seed_reconcile.clone();
        let forgotten = self.forgotten.clone();
        let acquisition_service = self.clone();
        *self.acquisition_task.lock().unwrap() = Some(tokio::spawn(async move {
            acquisition_service.run_acquisitions().await;
        }));
        Ok(tokio::spawn(async move {
            run_backend_executor(
                adapter,
                registry,
                associations,
                upload_limit_bps,
                stored,
                seed_reconcile,
                forgotten,
            )
            .await;
        }))
    }

    pub async fn shutdown(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let acquisition = self.acquisition_task.lock().unwrap().take();
        if let Some(task) = acquisition {
            let _ = task.await;
        }
        let metadata = std::mem::take(&mut *self.metadata_tasks.lock().await);
        for task in metadata.into_values() {
            task.abort();
            let _ = task.await;
        }
        self.session.stop().await;
    }

    /// Return the retained descriptor for an authorized live torrent. The
    /// persisted path is always relative and is revalidated at read time so a
    /// corrupted snapshot cannot turn this endpoint into an arbitrary file
    /// read.
    pub async fn export_metainfo(&self, job: JobId) -> Result<Option<Vec<u8>>, AdmissionError> {
        let Some(job) = self.engine.export_job(job).await? else {
            return Ok(None);
        };
        if job.torrent.is_none() {
            return Ok(None);
        }
        Ok(Some(self.read_seed_descriptor(&job).await?))
    }

    /// Folder between a torrent's payload root and its listed files; empty
    /// when the files lie directly in the root.
    pub async fn payload_subfolder(
        &self,
        job: &nzbd_types::Job,
    ) -> Result<PathBuf, AdmissionError> {
        let bytes = self.read_seed_descriptor(job).await?;
        let descriptor = inspect_metainfo(&bytes, self.proxy_enabled, self.dht_enabled)?;
        Ok(descriptor.output_folder(Path::new(""), payload_layout(job)))
    }

    async fn read_seed_descriptor(&self, job: &nzbd_types::Job) -> Result<Vec<u8>, AdmissionError> {
        read_seed_descriptor(&self.engine, &self.state_dir, job).await
    }

    async fn finish(
        &self,
        pending: Option<JobId>,
        bytes: Vec<u8>,
        source: TorrentSource,
        mut opts: AddOpts,
    ) -> Result<AdmissionResult, AdmissionError> {
        if bytes.len() > self.source_fetch_limits.max_metainfo_bytes {
            return Err(AdmissionError::MetainfoTooLarge);
        }
        // Parser diagnostics come from the embedded engine and are not an API
        // contract (and may echo hostile bytes). At this boundary they are a
        // generic client-input failure; named policy errors stay named.
        let descriptor =
            inspect_metainfo(&bytes, self.proxy_enabled, self.dht_enabled).map_err(|error| {
                match error {
                    nzbd_torrent::TorrentError::Engine(_) => AdmissionError::Encoding,
                    other => AdmissionError::Torrent(other),
                }
            })?;
        // Match qBittorrent/*arr category names case-insensitively while
        // retaining the configured spelling in durable queue state.
        if let Some(requested) = opts.category.as_deref() {
            let canonical = self
                .category_seed_policies
                .keys()
                .find(|name| name.eq_ignore_ascii_case(requested))
                .cloned()
                .or_else(|| {
                    self.category_payload_roots
                        .read()
                        .unwrap()
                        .keys()
                        .find(|name| name.eq_ignore_ascii_case(requested))
                        .cloned()
                });
            if let Some(canonical) = canonical {
                opts.category = Some(canonical);
            }
        }
        let category_policy = opts.category.as_ref().and_then(|category| {
            self.category_seed_policies
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(category))
                .map(|(_, policy)| policy)
        });
        let mut seed_policy = nzbd_engine::torrent_runtime::normalized_seed_policy(
            opts.seed_ratio_limit
                .or_else(|| category_policy.and_then(|policy| policy.ratio_limit))
                .or(self.default_seed_policy.ratio_limit),
            opts.seed_time_limit_secs
                .or_else(|| category_policy.and_then(|policy| policy.time_limit_secs))
                .or(self.default_seed_policy.time_limit_secs),
        );
        seed_policy.stop_on_complete = opts.stop_seeding_on_complete.unwrap_or_else(|| {
            category_policy
                .unwrap_or(&self.default_seed_policy)
                .stop_on_complete
        });
        let mut payload_root = opts
            .category
            .as_ref()
            .and_then(|category| {
                self.category_payload_roots
                    .read()
                    .unwrap()
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(category))
                    .map(|(_, root)| root.clone())
            })
            .unwrap_or_else(|| self.session.output_root().to_path_buf());
        let managed = nzbd_engine::torrent_acquisitions::managed_token(&opts.params)?.is_some();
        let reserved = if managed {
            let row = self
                .engine
                .export_job(pending.ok_or(AdmissionError::MissingPending)?)
                .await?
                .ok_or(AdmissionError::MissingPending)?;
            let defaults = nzbd_engine::torrent_acquisitions::reserved_defaults(&row)
                .ok_or(AdmissionError::MissingPending)?;
            payload_root = defaults.payload_root;
            seed_policy = defaults.seed_policy;
            opts.category = defaults.category;
            Some(row)
        } else {
            None
        };
        TorrentSession::validate_metainfo_filesystem(&bytes, &payload_root)?;
        let job = match pending {
            Some(job) => job,
            None => {
                self.engine
                    .reserve_torrent_admission(TorrentSource::Metainfo, bytes.clone(), opts.clone())
                    .await?
            }
        };
        let native_descriptor = if let Some(origin) = reserved.as_ref() {
            let metadata = source != TorrentSource::Metainfo;
            let bytes = self
                .engine
                .cache_native_torrent_blob(origin, metadata, bytes.clone())
                .await?;
            Some(
                nzbd_engine::torrent_acquisitions::NativeDescriptorRef::prepare(
                    origin, metadata, &bytes,
                )?,
            )
        } else {
            None
        };
        let relative = if managed {
            PathBuf::from(format!("torrents/native-cache/admission-{}.torrent", job.0))
        } else {
            PathBuf::from(format!(
                "torrents/sources/{}.torrent",
                descriptor.info_hash_v1
            ))
        };
        if !managed {
            let destination = self.state_dir.join(&relative);
            let persisted = bytes.clone();
            tokio::task::spawn_blocking(move || persist_descriptor(&destination, &persisted))
                .await
                .map_err(|_| AdmissionError::Encoding)??;
        }
        let record = TorrentRecord {
            info_hash_v1: descriptor.info_hash_v1.clone(),
            source,
            metadata_file: relative,
            payload_root: payload_root.clone(),
            phase: TorrentPhase::Queued,
            control_intent: nzbd_types::TorrentControlIntent::Running,
            removal_intent: None,
            removal_outcome: None,
            removal_confirmed_at_unix: None,
            created_payload: None,
            stop_reason: None,
            files: descriptor
                .files
                .iter()
                .map(|(path, length)| TorrentFileRecord {
                    path: path.clone(),
                    length: *length,
                    selected: true,
                    downloaded_bytes: 0,
                })
                .collect(),
            total_bytes: descriptor.total_bytes,
            selected_bytes: descriptor.total_bytes,
            downloaded_bytes: 0,
            uploaded_bytes: 0,
            seeding_seconds: 0,
            ready_at_unix: None,
            content_path: None,
            seed_policy,
            last_activity_unix: None,
            last_error: None,
        };
        let (id, backend_job, created) = if managed {
            let fingerprint =
                native_submission(reserved.as_ref().ok_or(AdmissionError::MissingPending)?)?;
            let accepted = self
                .engine
                .commit_managed_torrent_admission(
                    job,
                    descriptor.name.clone(),
                    opts,
                    record,
                    fingerprint,
                    native_descriptor.ok_or(AdmissionError::MissingPending)?,
                )
                .await?;
            if !accepted.seed_created {
                if let Some(row) = reserved.as_ref() {
                    self.engine.retire_native_torrent_blobs(row).await?;
                }
                return Ok(AdmissionResult {
                    id: accepted.id,
                    created: accepted.created,
                    info_hash: descriptor.info_hash_v1,
                });
            }
            (accepted.id, accepted.donor_id, accepted.created)
        } else {
            match self
                .engine
                .commit_torrent_admission(job, descriptor.name.clone(), opts, record)
                .await?
                .ok_or(AdmissionError::MissingPending)?
            {
                Err(existing) => {
                    return Ok(AdmissionResult {
                        id: existing,
                        created: false,
                        info_hash: descriptor.info_hash_v1,
                    });
                }
                Ok(id) => (id, id, true),
            }
        };
        if let Some(row) = reserved.as_ref() {
            self.engine.retire_native_torrent_blobs(row).await?;
        }
        if let Err(error) = self.attach_seed(backend_job).await {
            if !managed {
                return Err(error);
            }
            self.handle_seed_association_failure(backend_job, &error, "torrent_attach")
                .await;
        }
        Ok(AdmissionResult {
            id,
            created,
            info_hash: descriptor.info_hash_v1,
        })
    }

    async fn attach_seed(&self, id: JobId) -> Result<(), AdmissionError> {
        let _serial = self.seed_reconcile.lock().await;
        if self.forgotten.lock().await.contains(&id) {
            return Ok(());
        }
        let associated = self.associations.lock().await.get(&id).cloned();
        if let Some(association) = associated {
            if self
                .registry
                .lock()
                .await
                .is_controllable(&association.identity)
            {
                return Ok(());
            }
            self.associations.lock().await.remove(&id);
        }
        let job = self
            .engine
            .export_job(id)
            .await?
            .ok_or(AdmissionError::MissingPending)?;
        let record = job.torrent.as_ref().ok_or(AdmissionError::MissingPending)?;
        let retiring = nzbd_engine::torrent_acquisitions::seed_retirement(&job)
            .is_some_and(|marker| marker.phase == "requested");
        if !retiring
            && (matches!(
                job.status,
                nzbd_types::JobStatus::Failed | nzbd_types::JobStatus::Deleted
            ) || record.removal_intent.is_some())
        {
            return Err(AdmissionError::MissingPending);
        }
        if job.params.iter().any(|(key, value)| {
            key == nzbd_engine::torrent_acquisitions::OWNED_SEED_PARAM && value == "1"
        }) {
            if retiring {
                let marker = nzbd_engine::torrent_acquisitions::seed_retirement(&job)
                    .ok_or(AdmissionError::MissingPending)?;
                let source = self
                    .engine
                    .artifacts()
                    .get(&marker.source.artifact)
                    .map_err(|e| nzbd_engine::EngineError::Lifecycle(e.to_string()))?;
                if !source.owned
                    || source.generation != marker.source.generation
                    || source.path != record.payload_root
                    || source.terminal()
                {
                    return Err(AdmissionError::MissingPending);
                }
            } else {
                self.ensure_owned_seed_root(id, &record.payload_root)
                    .await?;
            }
        }
        let bytes = self.read_seed_descriptor(&job).await?;
        let descriptor = inspect_metainfo(&bytes, self.proxy_enabled, self.dht_enabled)?;
        if descriptor.info_hash_v1 != record.info_hash_v1 {
            return Err(AdmissionError::Encoding);
        }
        #[cfg(test)]
        if let Some(hook) = &self.before_managed_add {
            hook()?;
        }
        let current = self
            .engine
            .export_job(id)
            .await?
            .ok_or(AdmissionError::MissingPending)?;
        let exact = current.torrent.as_ref().is_some_and(|now| {
            now.info_hash_v1 == record.info_hash_v1
                && now.payload_root == record.payload_root
                && now.metadata_file == record.metadata_file
                && (now.removal_intent.is_none()
                    || (retiring
                        && nzbd_engine::torrent_acquisitions::seed_retirement(&current)
                            .is_some_and(|marker| marker.phase == "requested")))
        });
        if !exact {
            return Err(AdmissionError::MissingPending);
        }
        let layout = payload_layout(&job);
        let output_folder = descriptor.output_folder(&record.payload_root, layout);
        let mut created = None;
        let mut registry = self.registry.lock().await;
        let identity = if let Some(identity) =
            registry.recover_committed(&record.info_hash_v1, &output_folder)?
        {
            identity
        } else {
            // The engine creates the root if it is missing.
            let _ = std::fs::create_dir_all(&record.payload_root);
            let root = path_identity(&record.payload_root);
            let identity = registry
                .add_committed(
                    bytes,
                    TorrentAddConfig {
                        paused: true,
                        output_root: Some(record.payload_root.clone()),
                        layout,
                        // The engine then creates every file itself, or fails.
                        overwrite: false,
                        ..Default::default()
                    },
                )
                .await?;
            // Unless a disk was mounted there meanwhile.
            if root.is_some() && root == path_identity(&record.payload_root) {
                created = path_identity(&descriptor.content_path(&record.payload_root, layout));
            }
            identity
        };
        let engine_uploaded_origin = upload_origin(&registry, &identity);
        self.associations.lock().await.insert(
            id,
            Association {
                identity,
                applied_pause: None,
                start_after_check: false,
                error_restarts: ErrorRestarts::default(),
                content_path: descriptor.content_path(&record.payload_root, layout),
                files: descriptor.files.into_iter().map(|(path, _)| path).collect(),
                uploaded_base: record.uploaded_bytes,
                engine_uploaded_origin,
                last_engine_progress: record.downloaded_bytes,
                last_engine_scanned: 0,
                last_engine_uploaded: 0,
                ready_emitted: record.ready_at_unix.is_some(),
                error_emitted: false,
            },
        );
        drop(registry);
        if let Some(payload) = created {
            if !matches!(
                self.engine.record_payload_created(id, payload).await,
                Ok(true)
            ) {
                tracing::warn!(
                    job = id.0,
                    "could not record that a torrent's files are its own; \
                     they are kept if it is deleted before it finishes"
                );
            }
        }
        Ok(())
    }

    async fn handle_seed_association_failure(
        &self,
        id: JobId,
        error: &AdmissionError,
        stage: &str,
    ) {
        let Ok(Some(job)) = self.engine.export_job(id).await else {
            return;
        };
        if !nzbd_engine::torrent_acquisitions::is_managed_seed(&job) {
            return;
        }
        // A managed seed runs after its terminal; its recovery is retried
        // as storage (contract §2.1: seed retirement never ends the job).
        let mut cause = match error {
            AdmissionError::Io(error) => nzbd_engine::io_error_hold_cause(error),
            // Rendered inventory text, no errno attached: the stderr rule.
            AdmissionError::Engine(nzbd_engine::EngineError::Lifecycle(message)) => {
                nzbd_engine::stderr_hold_cause(message)
            }
            _ => None,
        }
        .unwrap_or(nzbd_types::HoldCause::StorageUnavailable);
        if matches!(
            error,
            AdmissionError::Torrent(nzbd_torrent::TorrentError::DuplicateEngineIdentity)
        ) {
            if let Some(record) = job.torrent.as_ref() {
                let older = self
                    .associations
                    .lock()
                    .await
                    .iter()
                    .find(|(other, association)| {
                        **other != id && association.identity.info_hash_v1 == record.info_hash_v1
                    })
                    .map(|(other, _)| *other);
                if let Some(older) = older {
                    if let Ok(Some(old)) = self.engine.export_job(older).await {
                        if nzbd_engine::torrent_acquisitions::is_managed_seed(&old)
                            && !old.held()
                            && (nzbd_engine::torrent_acquisitions::seed_retirement(&old).is_some()
                                || old
                                    .torrent
                                    .as_ref()
                                    .is_some_and(|record| record.phase == TorrentPhase::Failed))
                        {
                            cause = nzbd_types::HoldCause::StorageUnavailable;
                        }
                    }
                }
            }
        }
        let _ = self
            .engine
            .hold_job(
                id,
                cause,
                stage,
                "Native seed association or retirement requires recovery; payload source retained",
            )
            .await;
    }

    async fn advance_seed_retirement(&self, seed: &nzbd_types::Job) -> Result<(), AdmissionError> {
        if !nzbd_engine::torrent_acquisitions::is_managed_seed(seed) {
            return Ok(());
        }
        let record = seed
            .torrent
            .as_ref()
            .ok_or(AdmissionError::MissingPending)?;
        if record.phase == TorrentPhase::Failed
            && !record.files.iter().any(|file| {
                file.selected && file.length > 0 && file.downloaded_bytes >= file.length
            })
        {
            for child in &self.engine.snapshot().jobs {
                if child.seed_donor_job_id == Some(seed.id)
                    && !child.pp_done
                    && child.status != nzbd_types::JobStatus::Failed
                {
                    self.engine.fail_native_torrent(child.id,Some(seed.id),nzbd_types::FailureReason::Io,None,"torrent_source".into(),"Torrent seed failed before any selected file was completely hash-verified; start a fresh Grab".into(),false).await?;
                }
            }
        }
        if record.phase == TorrentPhase::Failed
            && !record.files.iter().any(|file| {
                file.selected && file.length > 0 && file.downloaded_bytes >= file.length
            })
        {
            // Contract §2.1: a torrent that stops without a verified payload is
            // terminal `failed/io`; its bytes are parked (salvage pending).
            self.engine
                .fail_job(
                    seed.id,
                    nzbd_types::FailureReason::Io,
                    None,
                    "torrent_attach",
                    "Failed seed source has no current verified-file proof",
                )
                .await?;
            return Ok(());
        }
        if nzbd_engine::torrent_acquisitions::seed_retirement(seed).is_none() {
            self.engine.begin_managed_seed_retirement(seed.id).await?;
        }
        let Some(current) = self.engine.export_job(seed.id).await? else {
            return Ok(());
        };
        if nzbd_engine::torrent_acquisitions::seed_retirement(&current)
            .is_some_and(|marker| marker.phase == "requested")
        {
            // Restart/regrant restores the exact existing source paused, then
            // the existing ordered removal command supplies a real forget ACK.
            self.attach_seed(seed.id).await?;
        }
        Ok(())
    }

    async fn run_acquisitions(self) {
        let mut cursor = 0u32;
        while !self.stopped.load(std::sync::atomic::Ordering::SeqCst) {
            let snapshot = self.engine.snapshot();
            self.forgotten.lock().await.retain(|id| {
                snapshot.jobs.iter().any(|job| job.id == *id)
                    && !snapshot
                        .native_seed_retirements
                        .get(id)
                        .is_some_and(|marker| {
                            matches!(marker.phase.as_str(), "detached" | "deleted")
                        })
            });
            for summary in &snapshot.jobs {
                if summary.torrent_role == Some("acquisition")
                    && summary.status == nzbd_types::JobStatus::Failed
                {
                    self.drain_native_failure(summary.id).await;
                } else if summary.torrent_role == Some("acquisition")
                    && summary.seed_donor_job_id.is_none()
                    && matches!(
                        summary.status,
                        nzbd_types::JobStatus::Fetching
                            | nzbd_types::JobStatus::Queued
                            | nzbd_types::JobStatus::Paused
                    )
                    && summary
                        .control
                        .as_ref()
                        .is_none_or(|control| control.lifecycle != "held")
                {
                    self.start_managed_metadata(summary.id).await;
                } else if summary.torrent_role == Some("seed") {
                    let Ok(Some(seed)) = self.engine.export_job(summary.id).await else {
                        continue;
                    };
                    if !nzbd_engine::torrent_acquisitions::is_managed_seed(&seed) {
                        continue;
                    }
                    if let Some(control) =
                        seed.control().filter(|control| control.lifecycle == "held")
                    {
                        if matches!(
                            control.stage.as_str(),
                            "torrent_attach" | "torrent_seed_forget"
                        ) && !control.manual_pause
                            && control
                                .next_retry_at_unix
                                .is_some_and(|at| at <= unix_now())
                        {
                            let _ = self
                                .engine
                                .release_hold(
                                    seed.id,
                                    control.revision,
                                    nzbd_engine::RetryBy::Recovery,
                                )
                                .await;
                        }
                        continue;
                    }
                    if !matches!(
                        seed.status,
                        nzbd_types::JobStatus::Failed | nzbd_types::JobStatus::Deleted
                    ) && nzbd_engine::torrent_acquisitions::seed_retirement(&seed).is_none()
                    {
                        if let Err(error) = self.attach_seed(summary.id).await {
                            self.handle_seed_association_failure(
                                summary.id,
                                &error,
                                "torrent_attach",
                            )
                            .await;
                        }
                    }
                    if let Err(error) = self.advance_seed_retirement(&seed).await {
                        self.handle_seed_association_failure(
                            seed.id,
                            &error,
                            "torrent_seed_retire",
                        )
                        .await;
                    }
                }
            }
            let mut rows = snapshot
                .jobs
                .iter()
                .filter(|row| row.torrent_role == Some("acquisition") && !row.pp_done)
                .collect::<Vec<_>>();
            rows.sort_by_key(|row| (row.id.0 <= cursor, row.id.0));
            for summary in rows {
                cursor = summary.id.0;
                let Ok(Some(job)) = self.engine.export_job(summary.id).await else {
                    continue;
                };
                let Some(donor_id) = nzbd_engine::torrent_acquisitions::donor(&job) else {
                    continue;
                };
                if job.held() {
                    continue;
                }
                if !matches!(
                    job.status,
                    nzbd_types::JobStatus::Queued | nzbd_types::JobStatus::Downloading
                ) {
                    continue;
                }
                let Ok(Some(donor)) = self.engine.export_job(donor_id).await else {
                    continue;
                };
                let Some(record) = donor.torrent.as_ref().filter(|record| {
                    record.selected_bytes > 0
                        && ((record.ready_at_unix.is_some()
                            && record.downloaded_bytes >= record.selected_bytes)
                            || (record.phase == TorrentPhase::Failed
                                && record.files.iter().any(|file| {
                                    file.selected
                                        && file.length > 0
                                        && file.downloaded_bytes >= file.length
                                })))
                }) else {
                    continue;
                };
                let Some(_writer) = self.acquire_native_writer(job.id) else {
                    continue;
                };
                if !self
                    .engine
                    .start_torrent_acquisition(job.id)
                    .await
                    .unwrap_or(false)
                {
                    continue;
                }
                if record.phase == TorrentPhase::Failed
                    && !nzbd_engine::torrent_acquisitions::seed_retirement(&donor)
                        .is_some_and(|marker| marker.phase == "detached")
                {
                    continue;
                }
                let metainfo = match self.read_seed_descriptor(&donor).await {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        // The donor's descriptor is unreadable: the
                        // acquisition cannot proceed (terminal failed/io).
                        self.engine
                            .fail_job(
                                job.id,
                                nzbd_types::FailureReason::Io,
                                None,
                                "torrent_source",
                                &error.to_string(),
                            )
                            .await
                            .ok();
                        continue;
                    }
                };
                let source_root = record.payload_root.clone();
                let selected = record
                    .files
                    .iter()
                    .filter(|file| {
                        file.selected
                            && (record.phase != TorrentPhase::Failed
                                || (file.length > 0 && file.downloaded_bytes >= file.length))
                    })
                    .map(|file| (file.path.clone(), file.length))
                    .collect::<Vec<_>>();
                let hash = record.info_hash_v1.clone();
                let target_root = self.engine.processing_root().to_path_buf();
                let target = target_root.join(&job.dir_name);
                let keep = job
                    .params
                    .iter()
                    .any(|(key, value)| key == "*Runner:KeepOnFailure" && value == "1");
                let inventory = self.engine.artifacts();
                let admission = nzbd_types::transfer_of(&job.params).and_then(|transfer| {
                    job.params
                        .iter()
                        .find(|(key, _)| {
                            key == nzbd_engine::torrent_acquisitions::ADMISSION_GENERATION_PARAM
                        })
                        .map(
                            |(_, generation)| nzbd_state::artifacts::JobAdmissionBinding {
                                job_id: job.id.0,
                                transfer,
                                instance: inventory.installation.clone(),
                                generation: generation.clone(),
                            },
                        )
                });
                let engine = self.engine.clone();
                let id = job.id;
                let stopped = self.stopped.clone();
                let copied = tokio::task::spawn_blocking(move || {
                    let selected_paths = selected
                        .iter()
                        .map(|(path, _)| path.clone())
                        .collect::<Vec<_>>();
                    let live = || {
                        let snapshot = engine.snapshot();
                        if !stopped.load(std::sync::atomic::Ordering::SeqCst)
                            && !snapshot.job_disposition_fences.contains_key(&id)
                            && snapshot.jobs.iter().any(|row| {
                                row.id == id
                                    && row.status == nzbd_types::JobStatus::Downloading
                                    && row.control.as_ref().is_none_or(|control| {
                                        control.lifecycle != "held" && !control.manual_pause
                                    })
                            })
                        {
                            Ok(())
                        } else {
                            Err(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "torrent acquisition control changed",
                            ))
                        }
                    };
                    inventory.copy_torrent_acquisition_verified(
                        id.0,
                        donor_id.0,
                        &hash,
                        &source_root,
                        &selected,
                        &target_root,
                        &target,
                        keep,
                        admission.as_ref(),
                        &|reader| {
                            nzbd_torrent::verify_selected_payload(
                                &metainfo,
                                &selected_paths,
                                &|path, offset, buffer| reader.read_exact_at(path, offset, buffer),
                                &live,
                            )
                            .map_err(|error| {
                                nzbd_state::artifacts::Error::Io(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    error.to_string(),
                                ))
                            })
                        },
                        &live,
                    )
                })
                .await;
                match copied {
                    Ok(Ok(source)) => {
                        let _ = self
                            .engine
                            .complete_torrent_acquisition(id, donor_id, source)
                            .await;
                    }
                    Ok(Err(nzbd_state::artifacts::Error::Io(error)))
                        if error.kind() == std::io::ErrorKind::Interrupted => {}
                    result => {
                        let message = match &result {
                            Ok(Err(error)) => error.to_string(),
                            Err(_) => "torrent copy worker failed".into(),
                            _ => unreachable!(),
                        };
                        let cause = match &result {
                            Ok(Err(nzbd_state::artifacts::Error::Io(error)))
                                if error.kind() == std::io::ErrorKind::WouldBlock =>
                            {
                                Some(nzbd_types::HoldCause::StorageUnavailable)
                            }
                            Ok(Err(nzbd_state::artifacts::Error::Io(error))) => {
                                nzbd_engine::io_error_hold_cause(error)
                            }
                            _ => None,
                        };
                        match cause {
                            Some(cause) => {
                                let _ = self
                                    .engine
                                    .hold_torrent_acquisition(id, cause, message)
                                    .await;
                            }
                            // Contract §2.2: a copy that cannot succeed is the
                            // acquisition's terminal `failed/io`.
                            None => {
                                let _ = self
                                    .engine
                                    .fail_job(
                                        id,
                                        nzbd_types::FailureReason::Io,
                                        None,
                                        "torrent_source",
                                        &message,
                                    )
                                    .await;
                            }
                        }
                    }
                }
                break;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }

    async fn ensure_owned_seed_root(&self, job: JobId, path: &Path) -> Result<(), AdmissionError> {
        let configured = std::iter::once(self.session.output_root().to_path_buf())
            .chain(
                self.category_payload_roots
                    .read()
                    .unwrap()
                    .values()
                    .cloned(),
            )
            .collect::<Vec<_>>();
        let root = path
            .parent()
            .filter(|root| configured.iter().any(|allowed| allowed == root))
            .ok_or(AdmissionError::Encoding)?
            .to_path_buf();
        if path.file_name().and_then(|name| name.to_str())
            != Some(format!(".runner-seed-{}", job.0).as_str())
        {
            return Err(AdmissionError::Encoding);
        }
        let inventory = self.engine.artifacts();
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            inventory.allocate_for_delivery(job.0, &root, &path, true, false)
        })
        .await
        .map_err(|_| AdmissionError::Encoding)?
        .map_err(|error| {
            AdmissionError::Engine(nzbd_engine::EngineError::Lifecycle(error.to_string()))
        })?;
        if !self.engine.sync_managed_seed_keep(job).await? {
            return Err(AdmissionError::MissingPending);
        }
        Ok(())
    }

    pub async fn scan_watch_once(
        &self,
        dir: &Path,
    ) -> Result<Vec<AdmissionResult>, AdmissionError> {
        let mut entries = std::fs::read_dir(dir)
            .map_err(|e| nzbd_state::StateError::Io {
                op: "read torrent watch directory",
                path: dir.to_path_buf(),
                source: e,
            })?
            .filter_map(Result::ok)
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.file_name());
        let mut results = Vec::new();
        for entry in entries {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("torrent") {
                continue;
            }
            let bytes = std::fs::read(&path).map_err(|e| nzbd_state::StateError::Io {
                op: "read torrent watch source",
                path: path.clone(),
                source: e,
            })?;
            let result = match self.admit_raw(bytes, AddOpts::default()).await {
                Ok(result) => result,
                Err(error) if error.is_input_error() => {
                    std::fs::rename(&path, path.with_extension("torrent.rejected")).map_err(
                        |e| nzbd_state::StateError::Io {
                            op: "rename rejected torrent watch source",
                            path: path.clone(),
                            source: e,
                        },
                    )?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let suffix = if result.created {
                "processed"
            } else {
                "duplicate"
            };
            std::fs::rename(&path, path.with_extension(format!("torrent.{suffix}"))).map_err(
                |e| nzbd_state::StateError::Io {
                    op: "rename torrent watch source",
                    path: path.clone(),
                    source: e,
                },
            )?;
            results.push(result);
        }
        Ok(results)
    }
}

async fn run_backend_executor(
    mut adapter: BackendAdapterPort,
    registry: Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
    upload_limit_bps: Option<u64>,
    stored: StoredTorrents,
    seed_reconcile: Arc<tokio::sync::Mutex<()>>,
    forgotten: Arc<tokio::sync::Mutex<std::collections::HashSet<JobId>>>,
) {
    let engine = &stored.engine;
    enum Wake {
        Command(Option<BackendCommand>),
        Poll,
    }

    let mut poll = tokio::time::interval(std::time::Duration::from_secs(1));
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    registry
        .lock()
        .await
        .set_upload_limit_bps(rate_limit(upload_limit_bps));
    loop {
        let wake = tokio::select! {
            command = adapter.next_command() => Wake::Command(command),
            _ = poll.tick() => Wake::Poll,
        };
        let command = match wake {
            Wake::Command(Some(command)) => command,
            Wake::Command(None) => break,
            Wake::Poll => {
                issue_held_starts(&registry, &associations).await;
                publish_backend_state(&adapter, &registry, &associations, engine).await;
                continue;
            }
        };
        let fact = match command {
            BackendCommand::Start { job } => {
                apply_pause_resume(job, false, StopReason::Paused, &registry, &associations).await
            }
            BackendCommand::Pause { job } => {
                apply_pause_resume(job, true, StopReason::Paused, &registry, &associations).await
            }
            BackendCommand::PauseForSeedPolicy { job } => {
                apply_pause_resume(
                    job,
                    true,
                    StopReason::SeedPolicyReached,
                    &registry,
                    &associations,
                )
                .await
            }
            BackendCommand::PauseForStorage { job } => {
                apply_pause_resume(job, true, StopReason::StorageHold, &registry, &associations)
                    .await
            }
            BackendCommand::PauseForScheduler { job } => {
                apply_pause_resume(
                    job,
                    true,
                    StopReason::SchedulerYield,
                    &registry,
                    &associations,
                )
                .await
            }
            BackendCommand::Resume { job } => {
                apply_pause_resume(job, false, StopReason::Paused, &registry, &associations).await
            }
            BackendCommand::Remove {
                job,
                delete_data,
                content_path,
                files,
                allowed_roots,
            } => {
                let _serial = seed_reconcile.lock().await;
                let fact = apply_remove(
                    job,
                    delete_data,
                    SavedPayload {
                        content_path,
                        files,
                        allowed_roots,
                    },
                    &stored,
                    &registry,
                    &associations,
                )
                .await;
                if matches!(
                    &fact,
                    BackendFact::Removed {
                        outcome: RemovalOutcome::DataDeleted | RemovalOutcome::DataKept,
                        ..
                    }
                ) {
                    forgotten.lock().await.insert(job);
                }
                if adapter.structural(fact).await.is_err() {
                    break;
                }
                continue;
            }
            // Transfer limits are session-global; pause, resume, and removal
            // retain per-job ownership through the association table.
            BackendCommand::SetDownloadLimit { bytes_per_sec } => {
                registry
                    .lock()
                    .await
                    .set_download_limit_bps(rate_limit(bytes_per_sec));
                None
            }
            BackendCommand::SetUploadLimit { bytes_per_sec } => {
                registry
                    .lock()
                    .await
                    .set_upload_limit_bps(rate_limit(bytes_per_sec));
                None
            }
            BackendCommand::SetPriority { .. } => None,
        };
        if let Some(fact) = fact {
            if let BackendFact::Failed { job, error } = &fact {
                if error.as_str() == "torrent control target is unavailable" {
                    if let Ok(Some(row)) = engine.export_job(*job).await {
                        if nzbd_engine::torrent_acquisitions::is_managed_seed(&row) {
                            associations.lock().await.remove(job);
                            let _=engine.hold_job(*job,nzbd_types::HoldCause::StorageUnavailable,"torrent_attach","Backend handle was lost; reattach and verify the retained source").await;
                            continue;
                        }
                    }
                }
            }
            if adapter.structural(fact).await.is_err() {
                break;
            }
        }
    }
}

fn rate_limit(bytes_per_sec: Option<u64>) -> Option<std::num::NonZeroU32> {
    bytes_per_sec
        .and_then(|rate| u32::try_from(rate).ok())
        .and_then(std::num::NonZeroU32::new)
}

async fn publish_backend_state(
    adapter: &BackendAdapterPort,
    registry: &Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: &Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
    engine: &EngineHandle,
) {
    let accepted_ready = engine
        .snapshot()
        .jobs
        .iter()
        .filter(|job| job.ready_at_unix.is_some())
        .map(|job| job.id)
        .collect::<std::collections::HashSet<_>>();
    {
        let mut associations = associations.lock().await;
        for (job, association) in associations.iter_mut() {
            // Explicit missing-file recovery revokes historical readiness.
            // Rearm completion delivery until the owner accepts a fresh Ready.
            association.ready_emitted = accepted_ready.contains(job);
        }
    }
    let association_snapshot = associations.lock().await.clone();
    let samples = {
        let registry = registry.lock().await;
        association_snapshot
            .iter()
            .filter_map(|(job, association)| {
                registry
                    .stats(&association.identity)
                    .map(|stats| (*job, stats))
            })
            .collect::<Vec<_>>()
    };

    for (job, stats) in samples {
        let (progress, ready, error) = {
            let mut associations = associations.lock().await;
            let Some(association) = associations.get_mut(&job) else {
                continue;
            };
            let uploaded_bytes = association.count_uploads(stats.uploaded_bytes);
            let worked = association.does_its_work(&stats);
            let progressed = association.advanced(&stats);
            if worked {
                association.error_restarts = ErrorRestarts::default();
            }
            if stats.error.is_none() {
                association.error_emitted = false;
            }
            let last_activity_unix = (progressed || stats.peers.live > 0).then(unix_now);
            let useful_peers = u32::try_from(stats.peers.live).unwrap_or(u32::MAX);
            let progress = nzbd_engine::backend::TransferProgress {
                downloaded_bytes: stats.progress_bytes,
                verified_bytes: stats.progress_bytes,
                verified_settled: stats.progress_is_settled(),
                file_progress_bytes: association
                    .files
                    .iter()
                    .map(|path| {
                        stats
                            .content_files
                            .iter()
                            .find(|file| &file.relative_path == path)
                            .map_or(0, |file| file.progress_bytes.min(file.size_bytes))
                    })
                    .collect(),
                uploaded_bytes,
                download_bps: stats.download_bps,
                upload_bps: stats.upload_bps,
                useful_peers,
                last_activity_unix,
            };
            let ready = (stats.finished && !association.ready_emitted)
                .then(|| (association.content_path.clone(), association.files.clone()));
            let error = stats
                .error
                .filter(|_| !association.error_emitted)
                .inspect(|_| {
                    association.error_emitted = true;
                    // The owner now counts the torrent as stopped and decides
                    // whether to start it, so a held start must not.
                    association.start_after_check = false;
                });
            (progress, ready, error)
        };
        adapter.progress(job, progress);

        if let Some((content_path, files)) = ready {
            let durable =
                tokio::task::spawn_blocking(move || durable_content_path(&content_path, &files))
                    .await
                    .ok()
                    .and_then(Result::ok);
            let fact = match durable {
                Some(content_path) => BackendFact::Ready { job, content_path },
                None => BackendFact::Stopped {
                    job,
                    reason: StopReason::MissingContent,
                },
            };
            if adapter.structural(fact).await.is_err() {
                return;
            }
            // The next poll observes the queue owner's durable ready stamp
            // before latching this association. Until then, retrying Ready is
            // intentional: channel delivery is not owner acceptance.
        }

        if let Some(error) = error {
            // The torrent backend reports its error as text with no errno
            // attached; the stderr rule reads it.
            let reason =
                if nzbd_engine::out_of_space(nzbd_engine::stderr_hold_cause(&error).as_ref()) {
                    StopReason::StorageFull
                } else {
                    StopReason::Transient
                };
            if adapter
                .structural(BackendFact::Stopped { job, reason })
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

/// A managed seed owns its payload root (`.runner-seed-<job>`), and the
/// verified copy into a job reads the files directly below it. Every other
/// torrent shares its root with the rest of its category.
fn payload_layout(job: &nzbd_types::Job) -> PayloadLayout {
    if nzbd_engine::torrent_acquisitions::is_managed_seed(job) {
        PayloadLayout::PrivateRoot
    } else {
        PayloadLayout::SharedRoot
    }
}

fn durable_content_path(content_path: &Path, files: &[PathBuf]) -> std::io::Result<PathBuf> {
    let canonical = std::fs::canonicalize(content_path)?;
    if canonical.is_file() {
        std::fs::File::open(&canonical)?.sync_all()?;
    } else {
        for relative in files {
            let file = std::fs::canonicalize(canonical.join(relative))?;
            if !file.starts_with(&canonical) || !file.is_file() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "torrent payload escaped its canonical content root",
                ));
            }
            std::fs::File::open(file)?.sync_all()?;
        }
    }
    #[cfg(unix)]
    if let Some(parent) = canonical.parent() {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(canonical)
}

/// What is needed to find the payload of a torrent the engine does not have.
#[derive(Clone)]
struct StoredTorrents {
    engine: EngineHandle,
    state_dir: PathBuf,
    /// Payload root of the torrents that recorded none.
    default_root: PathBuf,
    proxy_enabled: bool,
    dht_enabled: bool,
}

struct StoredTorrent {
    descriptor: nzbd_torrent::MetainfoDescriptor,
    root: PathBuf,
    layout: PayloadLayout,
}

impl StoredTorrents {
    /// Read a torrent's folder and files from its record and its retained
    /// metainfo, as restart recovery does.
    async fn locate(&self, job: &nzbd_types::Job) -> Result<StoredTorrent, AdmissionError> {
        let record = job.torrent.as_ref().ok_or(AdmissionError::MissingPending)?;
        let metainfo = read_seed_descriptor(&self.engine, &self.state_dir, job).await?;
        let descriptor = inspect_metainfo(&metainfo, self.proxy_enabled, self.dht_enabled)?;
        if descriptor.info_hash_v1 != record.info_hash_v1 {
            return Err(AdmissionError::Encoding);
        }
        let root = if record.payload_root.as_os_str().is_empty() {
            &self.default_root
        } else {
            &record.payload_root
        };
        Ok(StoredTorrent {
            descriptor,
            root: root.clone(),
            layout: payload_layout(job),
        })
    }
}

async fn read_seed_descriptor(
    engine: &EngineHandle,
    state_dir: &Path,
    job: &nzbd_types::Job,
) -> Result<Vec<u8>, AdmissionError> {
    if let Some(bytes) = engine.native_torrent_descriptor(job).await? {
        return Ok(bytes);
    }
    let record = job.torrent.as_ref().ok_or(AdmissionError::MissingPending)?;
    if record.metadata_file.is_absolute()
        || record
            .metadata_file
            .components()
            .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(AdmissionError::Encoding);
    }
    let path = state_dir.join(&record.metadata_file);
    Ok(tokio::task::spawn_blocking(move || std::fs::read(path))
        .await
        .map_err(|_| AdmissionError::Encoding)??)
}

/// The payload facts the queue owner saved, sent with a removal.
struct SavedPayload {
    /// Set once the owner accepted the payload as complete.
    content_path: Option<PathBuf>,
    files: Vec<TorrentFileRecord>,
    allowed_roots: Vec<PathBuf>,
}

impl SavedPayload {
    /// Prove that deleting `files` at `owned_path`, where the engine writes
    /// them, deletes only what the saved record covers.
    fn authorize(&self, owned_path: &Path, files: &[PathBuf]) -> Result<(), RemovalRefusal> {
        match &self.content_path {
            Some(saved) => {
                validate_removal_payload(saved, &self.files, &self.allowed_roots)?;
                if std::fs::canonicalize(saved).ok() != std::fs::canonicalize(owned_path).ok() {
                    return Err(RemovalRefusal::InventoryMismatch);
                }
            }
            // An unfinished payload was never resolved and saved, so its
            // place is derived. A link there leads to something else.
            None => {
                validate_removal_payload(owned_path, &self.files, &self.allowed_roots)?;
                if std::fs::symlink_metadata(owned_path).is_ok_and(|found| found.is_symlink()) {
                    return Err(RemovalRefusal::UnsafeRoot);
                }
            }
        }
        if !self.files.iter().map(|file| &file.path).eq(files) {
            return Err(RemovalRefusal::InventoryMismatch);
        }
        Ok(())
    }
}

/// Whether any payload file is on disk. One that cannot be examined counts.
fn payload_exists(content_path: &Path, files: &[PathBuf]) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    let exists = |path: &Path| match std::fs::symlink_metadata(path) {
        Ok(_) => true,
        Err(error) => !matches!(error.kind(), NotFound | NotADirectory),
    };
    if content_path.is_dir() {
        files.iter().any(|file| exists(&content_path.join(file)))
    } else {
        exists(content_path)
    }
}

/// What is at a path now, or `None` if that cannot be told.
fn path_identity(path: &Path) -> Option<nzbd_types::PathIdentity> {
    let found = std::fs::metadata(path).ok()?;
    let created = found.created().ok();
    let created = created.and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
    #[cfg(unix)]
    let inode = Some(std::os::unix::fs::MetadataExt::ino(&found));
    #[cfg(not(unix))]
    let inode = None;
    let identity = nzbd_types::PathIdentity {
        inode,
        created_unix_ns: created.and_then(|age| u64::try_from(age.as_nanos()).ok()),
    };
    (identity.inode.is_some() || identity.created_unix_ns.is_some()).then_some(identity)
}

/// Whether the files of an unfinished torrent are its own: the engine created
/// them all, and what is at `content_path` is still the same. The engine
/// refuses to write over files that were there before, but the row stays.
/// Verified data proves nothing, because the disk check also counts data that
/// was already there.
fn owns_unfinished_payload(job: &nzbd_types::Job, content_path: &Path) -> bool {
    payload_layout(job) == PayloadLayout::PrivateRoot
        || job.torrent.as_ref().is_some_and(|torrent| {
            torrent.created_payload.is_some()
                && torrent.created_payload == path_identity(content_path)
        })
}

/// Whether another torrent uses any of these files. Names are compared
/// without case, as some file systems do.
fn payload_is_shared(
    job: JobId,
    content_path: &Path,
    files: &[PathBuf],
    associations: &HashMap<JobId, Association>,
) -> bool {
    use std::collections::HashSet;
    // A multi-file payload is a folder with the files below it, and a single
    // file is its own content path.
    fn paths<'a>(content: &'a Path, files: &'a [PathBuf]) -> impl Iterator<Item = PathBuf> + 'a {
        let folder = content.is_dir();
        files.iter().map(move |file| match folder {
            true => content.join(file),
            false => content.to_path_buf(),
        })
    }
    let lower = |name: &std::ffi::OsStr| name.to_string_lossy().to_lowercase();
    let names = files
        .iter()
        .filter_map(|file| file.file_name().map(lower))
        .collect::<HashSet<_>>();
    let mut ours = None;
    associations.iter().any(|(other, association)| {
        // Only look at the disk for a torrent with a file of the same name:
        // this holds the locks, and its volume may not answer.
        let mut theirs = association.files.iter().filter_map(|file| file.file_name());
        if *other == job || !theirs.any(|name| names.contains(&lower(name))) {
            return false;
        }
        let resolved = |content: &Path, files: &[PathBuf]| {
            let content = std::fs::canonicalize(content).ok()?;
            let paths = paths(&content, files).map(|path| lower(path.as_os_str()));
            Some(paths.collect::<HashSet<_>>())
        };
        let ours = ours.get_or_insert_with(|| resolved(content_path, files));
        match (
            ours,
            resolved(&association.content_path, &association.files),
        ) {
            (Some(ours), Some(theirs)) => !ours.is_disjoint(&theirs),
            _ => false,
        }
    })
}

/// Keep a torrent whose removal failed from running. The queue no longer
/// controls a torrent that is being removed, so nothing else would stop it.
async fn quiet_failed_removal(registry: &TorrentRegistry, association: &mut Association) {
    // The attempt may have given it a new engine id.
    let hash = &association.identity.info_hash_v1;
    if let Some(identity) = registry.identity_at(hash, &association.content_path) {
        if identity != association.identity {
            association.reattach(identity);
        }
    }
    association.start_after_check = false;
    if registry.pause(&association.identity).await.is_ok() {
        association.applied_pause = Some(true);
    }
}

/// Whether the engine's torrent with this hash belongs to another job. The job
/// that has it has its folder too. An association whose torrent is gone from
/// the engine proves nothing.
fn another_job_has(
    job: JobId,
    hash: &str,
    registry: &TorrentRegistry,
    associations: &HashMap<JobId, Association>,
) -> bool {
    associations.iter().any(|(other, association)| {
        *other != job
            && association.identity.info_hash_v1 == hash
            && registry
                .identity_at(hash, &association.content_path)
                .is_some()
    })
}

async fn apply_remove(
    job: JobId,
    delete_data: bool,
    saved: SavedPayload,
    stored: &StoredTorrents,
    registry: &Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: &Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
) -> BackendFact {
    // Nothing is proved, so the saved intent stays and can be retried.
    let retry = BackendFact::Stopped {
        job,
        reason: StopReason::Transient,
    };
    let removed = |outcome| BackendFact::Removed { job, outcome };
    let mut registry = registry.lock().await;
    let mut associations = associations.lock().await;
    // Find the torrent again before anything is done to it. Its engine id may
    // have changed, and the same torrent may since have been added for another
    // job, in the same folder or in another one.
    if let Some(association) = associations.get(&job) {
        let hash = &association.identity.info_hash_v1;
        let current = registry
            .identity_at(hash, &association.content_path)
            .filter(|_| !another_job_has(job, hash, &registry, &associations));
        match current {
            Some(identity) if identity == association.identity => {}
            Some(identity) => associations.get_mut(&job).unwrap().reattach(identity),
            None => {
                associations.remove(&job);
                if !delete_data {
                    // The engine has nothing of this job.
                    return removed(RemovalOutcome::DataKept);
                }
            }
        }
    }
    let association = associations.get(&job).cloned();
    let Ok(Some(row)) = stored.engine.export_job(job).await else {
        return retry;
    };
    let retiring = nzbd_engine::torrent_acquisitions::seed_retirement(&row).is_some();
    if !retiring
        && row
            .torrent
            .as_ref()
            .is_some_and(|torrent| torrent.removal_outcome.is_some())
    {
        // An earlier request already removed it.
        return retry;
    }
    let mut detached = None;
    let (content_path, files) = match &association {
        Some(association) => (association.content_path.clone(), association.files.clone()),
        // Restart recovery leaves out a torrent that is being removed, and a
        // failed deletion leaves the engine without it.
        None => {
            // A retiring seed is attached again by its own recovery.
            if retiring {
                return retry;
            }
            let Some(record) = &row.torrent else {
                return retry;
            };
            let hash = &record.info_hash_v1;
            let unclaimed = registry
                .identity_by_hash(hash)
                .is_some_and(|identity| registry.is_controllable(&identity))
                && !another_job_has(job, hash, &registry, &associations);
            if unclaimed {
                return retry;
            }
            if !delete_data {
                // The engine only runs what this process gave it.
                return removed(RemovalOutcome::DataKept);
            }
            let Ok(torrent) = stored.locate(&row).await else {
                tracing::warn!(job = job.0, "cannot read the files of a removed torrent");
                return removed(RemovalOutcome::RefusedInventoryMismatch);
            };
            let content_path = torrent
                .descriptor
                .content_path(&torrent.root, torrent.layout);
            let files = torrent.descriptor.files.iter();
            let files = files.map(|(path, _)| path.clone()).collect::<Vec<_>>();
            detached = Some(torrent);
            (content_path, files)
        }
    };
    // Keep files that are not only this torrent's. With no file there, perhaps
    // because their volume is not mounted, nothing is deleted and nothing may
    // be reported as deleted.
    let delete_data = delete_data
        && (saved.content_path.is_some() || owns_unfinished_payload(&row, &content_path))
        && !payload_is_shared(job, &content_path, &files, &associations)
        && (payload_exists(&content_path, &files)
            || saved
                .content_path
                .as_ref()
                .is_some_and(|saved| payload_exists(saved, &files)));
    if delete_data {
        if let Err(refusal) = saved.authorize(&content_path, &files) {
            if let Some(association) = associations.get_mut(&job) {
                quiet_failed_removal(&registry, association).await;
            }
            return removed(match refusal {
                RemovalRefusal::UnsafeRoot => RemovalOutcome::RefusedUnsafeRoot,
                RemovalRefusal::InventoryMismatch => RemovalOutcome::RefusedInventoryMismatch,
            });
        }
    }
    let deleted = match (&association, detached) {
        (Some(association), _) => match registry.delete(&association.identity, delete_data).await {
            Ok(()) | Err(nzbd_torrent::TorrentError::MissingHandle) => {
                associations.remove(&job);
                true
            }
            Err(error) => {
                // The engine's text can carry a path; do not log it.
                let cause = nzbd_engine::stderr_hold_cause(&error.to_string());
                tracing::warn!(job = job.0, ?cause, "could not remove a torrent");
                if let Some(association) = associations.get_mut(&job) {
                    quiet_failed_removal(&registry, association).await;
                }
                if !delete_data {
                    return retry;
                }
                false
            }
        },
        (None, Some(torrent)) if delete_data => tokio::task::spawn_blocking(move || {
            torrent
                .descriptor
                .delete_payload(&torrent.root, torrent.layout)
        })
        .await
        .is_ok_and(|result| {
            result
                .inspect_err(|error| {
                    tracing::warn!(job = job.0, %error, "could not delete a torrent file");
                })
                .is_ok()
        }),
        (None, _) => true,
    };
    removed(if !delete_data {
        RemovalOutcome::DataKept
    } else if deleted && !payload_exists(&content_path, &files) {
        // Checked, because the engine only logs a file it could not delete.
        RemovalOutcome::DataDeleted
    } else {
        RemovalOutcome::DataDeletionIncomplete
    })
}

async fn apply_pause_resume(
    job: JobId,
    pause: bool,
    pause_reason: StopReason,
    registry: &Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: &Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
) -> Option<BackendFact> {
    // Same lock order as `attach_seed`.
    let mut registry = registry.lock().await;
    let mut associations = associations.lock().await;
    let Some(association) = associations.get_mut(&job) else {
        // The durable queue commit precedes managed-engine association. A
        // scheduler Start can cross that narrow boundary, so keep it
        // retryable rather than terminally failing a valid admission.
        return Some(BackendFact::Stopped {
            job,
            reason: StopReason::Transient,
        });
    };
    // An engine error ends an earlier start, so another is not a duplicate,
    // unless that one is still waiting to be issued.
    let start_ended = !pause
        && !association.start_after_check
        && engine_phase(&registry, association) == Some(EnginePhase::Error);
    if pause && pause_reason == StopReason::Paused {
        // The next start is the user's, not a retry. This holds even if the
        // torrent already yielded its slot. The disk guard's pause proves
        // nothing: its probe can pass while this torrent's writes still fail.
        association.error_restarts = ErrorRestarts::default();
    }
    if association.applied_pause == Some(pause) && !start_ended {
        return None;
    }
    let result = if pause {
        // The last count before the engine drops it. A later start could pass
        // it before the next poll, which would then see no restart.
        if let Some(stats) = registry.stats(&association.identity) {
            association.count_uploads(stats.uploaded_bytes);
            association.last_engine_uploaded = stats.uploaded_bytes;
        }
        registry.pause(&association.identity).await
    } else {
        issue_start(&mut registry, association).await
    };
    match result {
        Ok(()) => {
            association.applied_pause = Some(pause);
            if pause {
                association.keep_uploads();
                association.start_after_check = false;
                Some(BackendFact::Stopped {
                    job,
                    reason: pause_reason,
                })
            } else {
                Some(BackendFact::Resumed { job })
            }
        }
        // Never send an engine diagnostic across the owner boundary: it may
        // contain a passkey, query, peer address, or untrusted path. A handle
        // that disappeared is terminal; any other refusal is retryable.
        Err(error) => Some(control_error_fact(job, error)),
    }
}

/// The engine's upload count at which a torrent joins the queue. One that is
/// paused has uploaded nothing since it was added. What a running one uploaded
/// so far may be in the queue's total already, so its first sample decides.
fn upload_origin(
    registry: &TorrentRegistry,
    identity: &nzbd_torrent::EngineIdentity,
) -> Option<u64> {
    (registry.is_paused(identity) == Some(true)).then_some(0)
}

fn engine_phase(registry: &TorrentRegistry, association: &Association) -> Option<EnginePhase> {
    registry
        .stats(&association.identity)
        .map(|stats| stats.phase)
}

/// Start a torrent, or do what must come first and leave the start held in
/// [`Association::start_after_check`] for the poll.
///
/// A torrent in an error state is replaced by a paused one, so the engine
/// never runs a check that would go live by itself, and never refuses a pause.
async fn issue_start(
    registry: &mut TorrentRegistry,
    association: &mut Association,
) -> Result<(), nzbd_torrent::TorrentError> {
    match engine_phase(registry, association) {
        Some(EnginePhase::Initializing) => {
            association.start_after_check = true;
            Ok(())
        }
        Some(EnginePhase::Error) => {
            association.start_after_check = true;
            if !association.error_restarts.allow(std::time::Instant::now()) {
                return Ok(());
            }
            // Report the next error even if no poll sees this one cleared.
            association.error_emitted = false;
            match registry.restart_failed(&association.identity).await {
                Ok(identity) => association.reattach(identity),
                // Still in its error state, which the poll reports. The
                // engine's text can carry a path; do not log it.
                Err(_) => tracing::warn!(
                    info_hash = association.identity.info_hash_v1,
                    "a failed torrent could not be restarted"
                ),
            }
            Ok(())
        }
        _ => {
            registry.resume(&association.identity).await?;
            association.start_after_check = false;
            Ok(())
        }
    }
}

/// Issue the starts held in [`Association::start_after_check`]. One that the
/// engine still cannot take stays held for the next poll.
async fn issue_held_starts(
    registry: &Arc<tokio::sync::Mutex<TorrentRegistry>>,
    associations: &Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
) {
    // Same lock order as `attach_seed`.
    let mut registry = registry.lock().await;
    let mut associations = associations.lock().await;
    for (job, association) in associations.iter_mut() {
        if association.start_after_check && issue_start(&mut registry, association).await.is_err() {
            // The engine's text can carry a passkey or a path; do not log it.
            tracing::warn!(job = job.0, "held torrent start failed");
        }
    }
}

fn control_failure(job: JobId) -> BackendFact {
    BackendFact::Failed {
        job,
        error: SafeError::from_redacted("torrent control target is unavailable"),
    }
}

fn control_error_fact(job: JobId, error: nzbd_torrent::TorrentError) -> BackendFact {
    if matches!(error, nzbd_torrent::TorrentError::MissingHandle) {
        control_failure(job)
    } else {
        BackendFact::Stopped {
            job,
            reason: StopReason::Transient,
        }
    }
}

#[derive(Deserialize)]
struct TypedRequest {
    source: TypedSource,
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    paused: bool,
    #[serde(default)]
    seed_ratio_limit: Option<f64>,
    #[serde(default)]
    seed_time_limit_secs: Option<u64>,
    #[serde(default)]
    stop_seeding_on_complete: Option<bool>,
    #[serde(default)]
    params: std::collections::BTreeMap<String, String>,
}
#[derive(Deserialize)]
struct TypedSource {
    #[serde(rename = "type")]
    kind: String,
    uri: String,
}

pub fn router(service: TorrentAdmissionService) -> Router {
    let body_limit = service.max_request_body_bytes().saturating_add(64 * 1024);
    Router::new()
        .route(
            "/api/v1/jobs",
            axum::routing::post(post_job).layer(axum::extract::DefaultBodyLimit::max(body_limit)),
        )
        .with_state(service)
}

fn native_submission(job: &nzbd_types::Job) -> Result<String, AdmissionError> {
    job.params
        .iter()
        .find(|(key, _)| key == nzbd_engine::torrent_acquisitions::SUBMISSION_PARAM)
        .map(|(_, value)| value.clone())
        .ok_or(AdmissionError::MissingPending)
}

async fn post_job(
    State(service): State<TorrentAdmissionService>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    service.handle_http_post(headers, body).await
}

impl TorrentAdmissionService {
    pub async fn handle_http_post(&self, headers: HeaderMap, body: axum::body::Bytes) -> Response {
        self.handle_http_post_with_options(headers, body, AddOpts::default())
            .await
    }

    pub async fn handle_http_post_with_options(
        &self,
        headers: HeaderMap,
        body: axum::body::Bytes,
        mut raw_options: AddOpts,
    ) -> Response {
        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .unwrap_or("");
        let client = headers
            .get("x-nzbd-client")
            .or_else(|| headers.get(axum::http::header::USER_AGENT))
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        raw_options.client = client.clone();
        let result = match content_type {
            "application/x-bittorrent" => self.admit_raw(body.to_vec(), raw_options).await,
            "application/json" => match serde_json::from_slice::<TypedRequest>(&body) {
                Ok(request) => {
                    if request.params.keys().any(|key| key.starts_with('*')) {
                        return (
                            StatusCode::UNPROCESSABLE_ENTITY,
                            Json(json!({"error":"parameter keys starting with '*' are reserved"})),
                        )
                            .into_response();
                    }
                    let source = match request.source.kind.as_str() {
                        "magnet" => TorrentSource::Magnet,
                        "torrent_url" => TorrentSource::Url,
                        _ => {
                            return (
                                StatusCode::UNPROCESSABLE_ENTITY,
                                Json(json!({"error":"unsupported torrent source type"})),
                            )
                                .into_response();
                        }
                    };
                    self.admit_source(
                        source,
                        request.source.uri,
                        AddOpts {
                            category: request.category,
                            priority: request.priority,
                            paused: request.paused,
                            seed_ratio_limit: request.seed_ratio_limit,
                            seed_time_limit_secs: request.seed_time_limit_secs,
                            stop_seeding_on_complete: request.stop_seeding_on_complete,
                            params: request.params.into_iter().collect(),
                            client,
                            ..Default::default()
                        },
                    )
                    .await
                }
                Err(_) => {
                    return (
                        StatusCode::UNPROCESSABLE_ENTITY,
                        Json(json!({"error":"invalid typed torrent request"})),
                    )
                        .into_response();
                }
            },
            _ => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({"error":"unsupported torrent content type"})),
                )
                    .into_response();
            }
        };
        match result {
            Ok(result) if result.created && result.info_hash.is_empty() => (
                StatusCode::ACCEPTED, Json(json!({"id":result.id,"pending":true,"created":true})),
            ).into_response(),
            Ok(result) if result.created => (
                StatusCode::CREATED,
                Json(json!({"id":result.id,"info_hash":result.info_hash})),
            )
                .into_response(),
            Ok(result) => (
                StatusCode::OK,
                Json(json!({"id":result.id,"info_hash":result.info_hash,"created":false})),
            )
                .into_response(),
            Err(AdmissionError::Engine(nzbd_engine::EngineError::RequestConflict(message))) => (
                StatusCode::CONFLICT, Json(json!({"error":message,"code":"request_conflict"})),
            ).into_response(),
            Err(AdmissionError::Torrent(
                nzbd_torrent::TorrentError::MagnetMetadataTimeout,
            )) => (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({"error":"Magnet metadata could not be resolved within 120 seconds. Check peer availability and DHT or tracker connectivity, then retry."})),
            )
                .into_response(),
            Err(error) if error.is_input_error() => (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"error":error.to_string()})),
            )
                .into_response(),
            Err(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error":"torrent admission failed"})),
            )
                .into_response(),
        }
    }
}

impl AdmissionError {
    fn is_input_error(&self) -> bool {
        matches!(self, Self::Encoding | Self::MetainfoTooLarge)
            || matches!(self, Self::Torrent(error) if !matches!(error, nzbd_torrent::TorrentError::Engine(_)))
    }
}

fn deterministic_magnet_recovery_failure(error: &AdmissionError) -> bool {
    match error {
        AdmissionError::Torrent(
            nzbd_torrent::TorrentError::Engine(_)
            | nzbd_torrent::TorrentError::MagnetMetadataTimeout
            | nzbd_torrent::TorrentError::MissingResolvedMagnet,
        ) => false,
        AdmissionError::Torrent(_)
        | AdmissionError::Encoding
        | AdmissionError::MetainfoTooLarge => true,
        AdmissionError::Engine(_)
        | AdmissionError::State(_)
        | AdmissionError::Io(_)
        | AdmissionError::MissingPending
        | AdmissionError::MissingBackendAdapter => false,
    }
}

fn persist_descriptor(path: &Path, bytes: &[u8]) -> Result<(), nzbd_state::StateError> {
    use std::io::Write;
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let io = |op, path: &Path, source| nzbd_state::StateError::Io {
        op,
        path: path.into(),
        source,
    };
    let parent = path.parent().expect("descriptor has parent");
    std::fs::create_dir_all(parent)
        .map_err(|e| io("create torrent descriptor directory", parent, e))?;
    match std::fs::read(path) {
        Ok(existing) if existing == bytes => return Ok(()),
        Ok(_) => {
            return Err(nzbd_state::StateError::Corrupt(
                "immutable torrent descriptor changed".into(),
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io("read torrent descriptor", path, error)),
    }
    let tmp = parent.join(format!(
        ".descriptor-{}-{}.tmp",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .map_err(|e| io("create torrent descriptor", &tmp, e))?;
        file.write_all(bytes)
            .and_then(|_| file.sync_all())
            .map_err(|e| io("persist torrent descriptor", &tmp, e))?;
        match std::fs::hard_link(&tmp, path) {
            Ok(()) => {}
            Err(error)
                if error.kind() == std::io::ErrorKind::AlreadyExists
                    && std::fs::read(path).is_ok_and(|existing| existing == bytes) => {}
            Err(error) => return Err(io("publish torrent descriptor", path, error)),
        }
        std::fs::File::open(parent)
            .and_then(|file| file.sync_all())
            .map_err(|e| io("fsync torrent descriptor directory", parent, e))
    })();
    let _ = std::fs::remove_file(tmp);
    result
}

/// Contract §2.2 for a permanent metadata failure: a source URL the item's
/// host answered 4xx for is `fetch{gone}` (the release is gone); a local
/// read/write/state failure is `io`; metainfo that cannot be what it claims
/// (unparseable, wrong info-hash, invalid) is `identity`.
fn native_metadata_failure(
    error: &AdmissionError,
) -> (nzbd_types::FailureReason, Option<nzbd_types::FetchCause>) {
    use nzbd_torrent::TorrentError;
    use nzbd_types::{FailureReason, FetchCause};
    match error {
        AdmissionError::Torrent(TorrentError::TorrentSourceHttpStatus { status, .. })
            if (400..500).contains(status) =>
        {
            (FailureReason::Fetch, Some(FetchCause::Gone))
        }
        AdmissionError::Torrent(
            TorrentError::TorrentSourceRequestFailed { .. }
            | TorrentError::TorrentSourceTimeout { .. }
            | TorrentError::TorrentSourceRetry { .. }
            | TorrentError::TorrentSourceHttpStatus { .. }
            | TorrentError::MagnetMetadataTimeout,
        ) => (FailureReason::Fetch, Some(FetchCause::IndexerUnavailable)),
        AdmissionError::Torrent(_) => (FailureReason::Identity, None),
        _ => (FailureReason::Io, None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;
    use nzbd_engine::backend::backend_channel;
    use nzbd_engine::{Engine, EngineConfig, Tuning};
    use nzbd_torrent::disk_faults::DiskFaults;
    use nzbd_torrent::{TorrentAddConfig, TorrentSessionConfig};
    use sha1::{Digest, Sha1};
    use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tower::ServiceExt;

    const DHT_SWARM_FILE: &str = "dht-production.bin";

    fn metainfo(name: &[u8]) -> Vec<u8> {
        fn bytes(out: &mut Vec<u8>, value: &[u8]) {
            out.extend_from_slice(value.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(value);
        }
        let mut torrent = b"d4:infod6:lengthi1e4:name".to_vec();
        bytes(&mut torrent, name);
        torrent.extend_from_slice(b"12:piece lengthi16384e6:pieces20:");
        torrent.extend_from_slice(&[0; 20]);
        torrent.extend_from_slice(b"ee");
        torrent
    }

    fn swarm_info(payload: &[u8], private: bool) -> (Vec<u8>, [u8; 20]) {
        fn bytes(out: &mut Vec<u8>, value: &[u8]) {
            out.extend_from_slice(value.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(value);
        }
        let mut info = vec![b'd'];
        bytes(&mut info, b"length");
        info.extend_from_slice(format!("i{}e", payload.len()).as_bytes());
        bytes(&mut info, b"name");
        bytes(&mut info, DHT_SWARM_FILE.as_bytes());
        bytes(&mut info, b"piece length");
        info.extend_from_slice(format!("i{}e", payload.len()).as_bytes());
        bytes(&mut info, b"pieces");
        bytes(&mut info, &Sha1::digest(payload));
        if private {
            bytes(&mut info, b"private");
            info.extend_from_slice(b"i1e");
        }
        info.push(b'e');
        let info_hash = Sha1::digest(&info).into();
        (info, info_hash)
    }

    fn swarm_metainfo(payload: &[u8], private: bool) -> (Vec<u8>, [u8; 20]) {
        fn bytes(out: &mut Vec<u8>, value: &[u8]) {
            out.extend_from_slice(value.len().to_string().as_bytes());
            out.push(b':');
            out.extend_from_slice(value);
        }
        let (info, info_hash) = swarm_info(payload, private);
        let mut torrent = vec![b'd'];
        if private {
            bytes(&mut torrent, b"announce");
            bytes(&mut torrent, b"http://127.0.0.1:9/announce");
        }
        bytes(&mut torrent, b"info");
        torrent.extend_from_slice(&info);
        torrent.push(b'e');
        (torrent, info_hash)
    }

    fn peer_handshake(info_hash: [u8; 20]) -> Vec<u8> {
        let mut handshake = Vec::with_capacity(68);
        handshake.push(19);
        handshake.extend_from_slice(b"BitTorrent protocol");
        let mut reserved = [0_u8; 8];
        reserved[5] = 0x10;
        handshake.extend_from_slice(&reserved);
        handshake.extend_from_slice(&info_hash);
        handshake.extend_from_slice(b"-NZ0001-METAPREFLT12");
        assert_eq!(handshake.len(), 68);
        handshake
    }

    fn extended_message(extension_id: u8, payload: &[u8]) -> Vec<u8> {
        let length = u32::try_from(payload.len() + 2).unwrap();
        let mut message = Vec::with_capacity(payload.len() + 6);
        message.extend_from_slice(&length.to_be_bytes());
        message.push(20);
        message.push(extension_id);
        message.extend_from_slice(payload);
        message
    }

    async fn read_peer_message(stream: &mut TcpStream) -> Vec<u8> {
        let mut length = [0_u8; 4];
        stream.read_exact(&mut length).await.unwrap();
        let mut message = vec![0_u8; u32::from_be_bytes(length) as usize];
        stream.read_exact(&mut message).await.unwrap();
        message
    }

    fn advertised_metadata_id(payload: &[u8]) -> Option<u8> {
        let marker = b"11:ut_metadatai";
        let start = payload
            .windows(marker.len())
            .position(|window| window == marker)?
            + marker.len();
        let end = payload[start..].iter().position(|byte| *byte == b'e')? + start;
        std::str::from_utf8(&payload[start..end]).ok()?.parse().ok()
    }

    async fn metadata_peer(listener: TcpListener, info: Vec<u8>, info_hash: [u8; 20]) {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut incoming_handshake = [0_u8; 68];
        stream.read_exact(&mut incoming_handshake).await.unwrap();
        assert_eq!(&incoming_handshake[28..48], &info_hash);
        stream.write_all(&peer_handshake(info_hash)).await.unwrap();
        let handshake = format!("d1:md11:ut_metadatai1ee13:metadata_sizei{}ee", info.len());
        stream
            .write_all(&extended_message(0, handshake.as_bytes()))
            .await
            .unwrap();
        let response_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut response_id = None;
            loop {
                let request = read_peer_message(&mut stream).await;
                if request.starts_with(&[20, 0]) {
                    response_id = advertised_metadata_id(&request[2..]);
                }
                if request.starts_with(&[20, 1]) {
                    break response_id.unwrap();
                }
            }
        })
        .await
        .unwrap();
        let mut response =
            format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len()).into_bytes();
        response.extend_from_slice(&info);
        stream
            .write_all(&extended_message(response_id, &response))
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }

    fn dht_transaction_id(packet: &[u8]) -> [u8; 2] {
        let marker = b"1:t2:";
        let start = packet
            .windows(marker.len())
            .position(|window| window == marker)
            .expect("DHT request did not contain a two-byte transaction id")
            + marker.len();
        [packet[start], packet[start + 1]]
    }

    fn compact_ipv4(address: SocketAddr) -> [u8; 6] {
        let SocketAddr::V4(address) = address else {
            panic!("loopback DHT fixture requires IPv4");
        };
        let mut compact = [0_u8; 6];
        compact[..4].copy_from_slice(&address.ip().octets());
        compact[4..].copy_from_slice(&address.port().to_be_bytes());
        compact
    }

    fn dht_response(
        transaction: [u8; 2],
        node_id: [u8; 20],
        node: SocketAddr,
        peer: Option<SocketAddr>,
    ) -> Vec<u8> {
        let mut response = b"d1:rd2:id20:".to_vec();
        response.extend_from_slice(&node_id);
        if let Some(peer) = peer {
            response.extend_from_slice(b"5:token4:test6:valuesl6:");
            response.extend_from_slice(&compact_ipv4(peer));
            response.extend_from_slice(b"ee");
        } else {
            response.extend_from_slice(b"5:nodes26:");
            response.extend_from_slice(&node_id);
            response.extend_from_slice(&compact_ipv4(node));
            response.push(b'e');
        }
        response.extend_from_slice(b"1:t2:");
        response.extend_from_slice(&transaction);
        response.extend_from_slice(b"1:y1:re");
        response
    }

    async fn dht_swarm_node(
        socket: tokio::net::UdpSocket,
        info_hash: [u8; 20],
        peer: SocketAddr,
        get_peers_count: Arc<AtomicUsize>,
    ) {
        let node_id = [0x24; 20];
        let node = socket.local_addr().unwrap();
        let mut packet = [0_u8; 2048];
        loop {
            let (length, source) = socket.recv_from(&mut packet).await.unwrap();
            let request = &packet[..length];
            let transaction = dht_transaction_id(request);
            let discovered_peer = if request
                .windows(b"9:get_peers".len())
                .any(|window| window == b"9:get_peers")
            {
                let marker = b"9:info_hash20:";
                let start = request
                    .windows(marker.len())
                    .position(|window| window == marker)
                    .expect("get_peers request omitted info_hash")
                    + marker.len();
                assert_eq!(&request[start..start + 20], &info_hash);
                get_peers_count.fetch_add(1, Ordering::SeqCst);
                Some(peer)
            } else {
                None
            };
            socket
                .send_to(
                    &dht_response(transaction, node_id, node, discovered_peer),
                    source,
                )
                .await
                .unwrap();
        }
    }

    async fn empty_dht_node(
        socket: tokio::net::UdpSocket,
        get_peers_count: Arc<AtomicUsize>,
        first_get_peers: Option<tokio::sync::oneshot::Sender<()>>,
    ) {
        let node_id = [0x25; 20];
        let node = socket.local_addr().unwrap();
        let mut packet = [0_u8; 2048];
        let mut first_get_peers = first_get_peers;
        loop {
            let (length, source) = socket.recv_from(&mut packet).await.unwrap();
            let request = &packet[..length];
            if request
                .windows(b"9:get_peers".len())
                .any(|window| window == b"9:get_peers")
            {
                get_peers_count.fetch_add(1, Ordering::SeqCst);
                if let Some(ready) = first_get_peers.take() {
                    let _ = ready.send(());
                }
            }
            let transaction = dht_transaction_id(request);
            socket
                .send_to(&dht_response(transaction, node_id, node, None), source)
                .await
                .unwrap();
        }
    }

    async fn service(tmp: &tempfile::TempDir) -> (TorrentAdmissionService, EngineHandle) {
        let root = std::fs::canonicalize(tmp.path()).unwrap().join("payload");
        service_with_root(tmp, root).await
    }

    /// The engine gets the root as configured, and the session resolves it,
    /// as in the daemon.
    async fn service_with_root(
        tmp: &tempfile::TempDir,
        root: PathBuf,
    ) -> (TorrentAdmissionService, EngineHandle) {
        let state = tmp.path().join("state");
        let mut config = EngineConfig::single_node(
            vec![],
            state.clone(),
            tmp.path().join("dest"),
            Tuning::default(),
            None,
        );
        config.torrent_payload_roots = vec![root.clone()];
        let engine = Engine::spawn(config).await.unwrap();
        let session = TorrentSession::start(root, TorrentSessionConfig::default())
            .await
            .unwrap();
        (
            TorrentAdmissionService::new(engine.clone(), session, state, false, false),
            engine,
        )
    }

    fn managed_options(token: &str) -> AddOpts {
        AddOpts {
            params: vec![
                ("monarr-delivery".into(), "1".into()),
                ("monarr-transfer".into(), token.into()),
            ],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn managed_same_hash_copies_preserve_donor_descriptor_and_reserved_defaults() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let original = metainfo(b"native.mkv");
        let first = service
            .admit_raw(original.clone(), managed_options("native-first"))
            .await
            .unwrap();
        let child = engine.export_job(first.id).await.unwrap().unwrap();
        assert_eq!(child.torrent_role(), Some("acquisition"));
        let donor_id = child.seed_donor_job_id().unwrap();
        let before = engine.export_job(donor_id).await.unwrap().unwrap();
        assert_eq!(
            service.export_metainfo(donor_id).await.unwrap().unwrap(),
            original
        );
        let mut changed = b"d7:comment3:new".to_vec();
        changed.extend_from_slice(&original[1..]);
        let second = service
            .admit_raw(changed, managed_options("native-second"))
            .await
            .unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            engine
                .export_job(second.id)
                .await
                .unwrap()
                .unwrap()
                .seed_donor_job_id(),
            Some(donor_id)
        );
        let after = engine.export_job(donor_id).await.unwrap().unwrap();
        assert_eq!(before.category, after.category);
        assert_eq!(before.priority, after.priority);
        assert_eq!(before.control(), after.control());
        assert_eq!(before.params, after.params);
        assert_eq!(before.torrent, after.torrent);
        assert_eq!(
            service.export_metainfo(donor_id).await.unwrap().unwrap(),
            original
        );
        assert!(!service
            .state_dir
            .join(format!(
                "torrents/native-cache/admission-{}.torrent",
                second.id.0
            ))
            .exists());
        let mut changed_defaults = service.clone();
        changed_defaults.default_seed_policy.stop_on_complete = true;
        let replay = changed_defaults
            .admit_raw(original.clone(), managed_options("native-first"))
            .await
            .unwrap();
        assert_eq!(replay.id, first.id);
        assert!(!replay.created);
        let defaults = nzbd_engine::torrent_acquisitions::reserved_defaults(
            &engine.export_job(first.id).await.unwrap().unwrap(),
        )
        .unwrap();
        assert!(!defaults.seed_policy.stop_on_complete);
        let mut different = managed_options("native-first");
        different.priority = 50;
        assert!(matches!(
            service.admit_raw(original, different).await,
            Err(AdmissionError::Engine(
                nzbd_engine::EngineError::RequestConflict(_)
            ))
        ));
        service.shutdown().await;
        engine.shutdown().await;
    }

    /// Path components and contents.
    type PayloadFile = (&'static [&'static str], &'static [u8]);

    /// A torrent whose info dictionary lists its files, with padding files
    /// that align each one to a piece, as releases do.
    fn multi_file_metainfo(name: &str, files: &[PayloadFile]) -> Vec<u8> {
        fn text(out: &mut Vec<u8>, value: &str) {
            out.extend_from_slice(format!("{}:{value}", value.len()).as_bytes());
        }
        const PIECE: usize = 16 * 1024;
        let mut out = b"d4:infod5:filesl".to_vec();
        let mut payload = Vec::new();
        for (index, (path, data)) in files.iter().enumerate() {
            out.extend_from_slice(format!("d6:lengthi{}e4:pathl", data.len()).as_bytes());
            path.iter().for_each(|part| text(&mut out, part));
            out.extend_from_slice(b"ee");
            payload.extend_from_slice(data);
            let padding = payload.len().next_multiple_of(PIECE) - payload.len();
            if index + 1 < files.len() {
                out.extend_from_slice(format!("d4:attr1:p6:lengthi{padding}e4:pathl").as_bytes());
                text(&mut out, ".pad");
                text(&mut out, &format!("{index}"));
                out.extend_from_slice(b"ee");
                payload.resize(payload.len() + padding, 0);
            }
        }
        let hashes = payload
            .chunks(PIECE)
            .flat_map(Sha1::digest)
            .collect::<Vec<_>>();
        out.extend_from_slice(b"e4:name");
        text(&mut out, name);
        out.extend_from_slice(
            format!("12:piece lengthi{PIECE}e6:pieces{}:", hashes.len()).as_bytes(),
        );
        out.extend_from_slice(&hashes);
        out.extend_from_slice(b"ee");
        out
    }

    async fn wait_for(what: &str, mut done: impl AsyncFnMut() -> bool) {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            while !done().await {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_file_torrents_sharing_a_root_get_their_own_folders_and_finish() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("payload");
        let releases: [(&str, [PayloadFile; 2]); 2] = [
            (
                "First.Release",
                [
                    (&["info.nfo"], b"first"),
                    (&["Subs", "en.srt"], &[1; 40_000]),
                ],
            ),
            (
                "Second.Release",
                [
                    (&["info.nfo"], b"second"),
                    (&["Subs", "en.srt"], &[2; 40_000]),
                ],
            ),
        ];

        let (first_run, engine) = service(&tmp).await;
        let mut jobs = Vec::new();
        for (name, files) in &releases {
            let accepted = first_run
                .admit_raw(multi_file_metainfo(name, files), AddOpts::default())
                .await
                .unwrap();
            jobs.push(accepted.id);
            // The engine allocates its files when the torrent is added.
            let folder = root.join(name);
            wait_for("allocated files", async || {
                folder.join("info.nfo").is_file() && folder.join("Subs/en.srt").is_file()
            })
            .await;
        }
        assert!(!root.join("info.nfo").exists());
        first_run.shutdown().await;
        engine.shutdown().await;

        for (name, files) in &releases {
            for (path, data) in files {
                let file = path.iter().fold(root.join(name), |at, part| at.join(part));
                std::fs::write(file, data).unwrap();
            }
        }

        let (second_run, engine) = service(&tmp).await;
        second_run.recover_active().await.unwrap();
        let executor = second_run.spawn_backend_executor().unwrap();
        for (id, (name, files)) in jobs.into_iter().zip(&releases) {
            wait_for("a ready torrent", async || {
                let job = engine.export_job(id).await.unwrap().unwrap();
                job.torrent.unwrap().ready_at_unix.is_some()
            })
            .await;
            let job = engine.export_job(id).await.unwrap().unwrap();
            let subfolder = second_run.payload_subfolder(&job).await.unwrap();
            assert_eq!(subfolder, Path::new(name));
            let record = job.torrent.unwrap();
            let folder = std::fs::canonicalize(root.join(name)).unwrap();
            assert_eq!(record.content_path, Some(folder.clone()));
            assert_ne!(record.phase, TorrentPhase::MissingFiles);
            assert_eq!(std::fs::read(folder.join("info.nfo")).unwrap(), files[0].1);
        }
        second_run.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();
    }

    const UNFINISHED: [PayloadFile; 2] = [
        (&["info.nfo"], b"unfinished"),
        (&["Subs", "en.srt"], &[4; 40_000]),
    ];

    async fn admit_unfinished(service: &TorrentAdmissionService, folder: &Path) -> JobId {
        let accepted = service
            .admit_raw(
                multi_file_metainfo("Unfinished.Release", &UNFINISHED),
                AddOpts::default(),
            )
            .await
            .unwrap();
        wait_for("allocated files", async || {
            folder.join("info.nfo").is_file() && folder.join("Subs/en.srt").is_file()
        })
        .await;
        accepted.id
    }

    async fn wait_until_removed(engine: &EngineHandle, id: JobId) {
        wait_for("the removed torrent", async || {
            engine.export_job(id).await.unwrap().is_none()
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unfinished_torrent_is_deleted_with_its_data() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (service, engine) = service(&tmp).await;
        let executor = service.spawn_backend_executor().unwrap();
        let id = admit_unfinished(&service, &folder).await;
        let neighbour = tmp.path().join("payload/neighbour.bin");
        std::fs::write(&neighbour, b"not ours").unwrap();

        assert!(engine.delete_job(id, true).await.unwrap());
        wait_until_removed(&engine, id).await;
        assert!(!folder.exists());
        assert!(neighbour.is_file());
        service.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_interrupted_by_a_restart_can_be_retried() {
        for delete_data in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            let (first_run, engine) = service(&tmp).await;
            let id = admit_unfinished(&first_run, &folder).await;
            // Saved, but no executor runs to carry it out.
            assert!(engine.delete_job(id, true).await.unwrap());
            first_run.shutdown().await;
            engine.shutdown().await;

            let (second_run, engine) = service(&tmp).await;
            second_run.recover_active().await.unwrap();
            let executor = second_run.spawn_backend_executor().unwrap();
            let record = engine.export_job(id).await.unwrap().unwrap();
            assert!(record.torrent.unwrap().removal_intent.is_some());
            assert!(engine.delete_job(id, delete_data).await.unwrap());
            wait_until_removed(&engine, id).await;
            assert_eq!(folder.join("info.nfo").exists(), !delete_data);
            assert_eq!(folder.join("Subs/en.srt").exists(), !delete_data);
            second_run.shutdown().await;
            engine.shutdown().await;
            executor.await.unwrap();
        }
    }

    /// Carry out a removal as the executor does, and return what it reports.
    async fn remove(
        service: &TorrentAdmissionService,
        id: JobId,
        delete_data: bool,
    ) -> BackendFact {
        let job = service.engine.export_job(id).await.unwrap().unwrap();
        let record = job.torrent.unwrap();
        let root = service.session.output_root().to_path_buf();
        apply_remove(
            id,
            delete_data,
            SavedPayload {
                content_path: record.content_path,
                files: record.files,
                allowed_roots: vec![root.clone()],
            },
            &StoredTorrents {
                engine: service.engine.clone(),
                state_dir: service.state_dir.clone(),
                default_root: root,
                proxy_enabled: false,
                dht_enabled: false,
            },
            &service.registry,
            &service.associations,
        )
        .await
    }

    fn removed(job: JobId, outcome: RemovalOutcome) -> BackendFact {
        BackendFact::Removed { job, outcome }
    }

    /// Forget what this process knows of a torrent, as a restart does for one
    /// that is being removed.
    async fn detach(service: &TorrentAdmissionService, id: JobId) {
        let association = service.associations.lock().await.remove(&id).unwrap();
        let mut registry = service.registry.lock().await;
        registry.delete(&association.identity, false).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_without_payload_does_not_report_deleted_data() {
        for detached in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            if detached {
                detach(&service, id).await;
            }
            // As when their volume is not mounted.
            let elsewhere = tmp.path().join("elsewhere");
            std::fs::rename(&folder, &elsewhere).unwrap();
            assert_eq!(
                remove(&service, id, true).await,
                removed(id, RemovalOutcome::DataKept)
            );
            assert!(!folder.exists(), "nothing may be created in its place");
            assert!(elsewhere.join("info.nfo").is_file());
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_that_cannot_be_deleted_are_reported_and_deleted_later() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (service, engine) = service(&tmp).await;
        let id = admit_unfinished(&service, &folder).await;
        // A folder in place of a file cannot be deleted as one.
        let blocked = folder.join("info.nfo");
        std::fs::remove_file(&blocked).unwrap();
        std::fs::create_dir(&blocked).unwrap();
        // By the engine, then without it.
        for _ in 0..2 {
            assert_eq!(
                remove(&service, id, true).await,
                removed(id, RemovalOutcome::DataDeletionIncomplete)
            );
            assert!(blocked.is_dir());
        }
        std::fs::remove_dir(&blocked).unwrap();
        std::fs::write(&blocked, b"unfinished").unwrap();
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataDeleted)
        );
        assert!(!folder.exists());
        assert!(service.registry.lock().await.identities().is_empty());
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_that_were_there_before_the_torrent_are_kept() {
        // Its row is left behind by the failed add, or finds the files after
        // a restart.
        for restarted in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            std::fs::create_dir_all(&folder).unwrap();
            let existing = folder.join("info.nfo");
            std::fs::write(&existing, b"unfinished").unwrap();
            let (mut service, mut engine) = service(&tmp).await;
            service
                .admit_raw(
                    multi_file_metainfo("Unfinished.Release", &UNFINISHED),
                    AddOpts::default(),
                )
                .await
                .unwrap_err();
            let id = engine.snapshot().jobs[0].id;
            if restarted {
                service.shutdown().await;
                engine.shutdown().await;
                (service, engine) = self::service(&tmp).await;
                service.recover_active().await.unwrap();
            }
            let attached = service.associations.lock().await.contains_key(&id);
            assert_eq!(attached, restarted);
            assert_eq!(
                remove(&service, id, true).await,
                removed(id, RemovalOutcome::DataKept)
            );
            assert_eq!(std::fs::read(&existing).unwrap(), b"unfinished");
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    /// Adding a lost torrent again can give it a new engine id. If its
    /// deletion then fails, the association still has the old one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_torrent_with_a_new_engine_id_is_removed_from_the_engine() {
        for delete_data in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            {
                let mut associations = service.associations.lock().await;
                associations.get_mut(&id).unwrap().identity.id += 100;
            }
            let outcome = if delete_data {
                RemovalOutcome::DataDeleted
            } else {
                RemovalOutcome::DataKept
            };
            assert_eq!(
                remove(&service, id, delete_data).await,
                removed(id, outcome)
            );
            assert_eq!(folder.exists(), !delete_data);
            assert!(service.registry.lock().await.identities().is_empty());
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_another_torrent_uses_are_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (service, engine) = service(&tmp).await;
        let id = admit_unfinished(&service, &folder).await;
        let shared = async |content_path: PathBuf, file: &str| {
            let mut associations = service.associations.lock().await;
            let theirs = Association {
                content_path,
                files: vec![PathBuf::from(file)],
                ..associations[&id].clone()
            };
            associations.insert(JobId(99), theirs);
            let ours = &associations[&id];
            payload_is_shared(id, &ours.content_path, &ours.files, &associations)
        };
        // Another file, another folder, and a single file in our folder.
        assert!(!shared(folder.clone(), "other.nfo").await);
        assert!(!shared(folder.join("Subs"), "info.nfo").await);
        assert!(shared(folder.join("info.nfo"), "info.nfo").await);
        assert!(shared(folder.clone(), "INFO.NFO").await);
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataKept)
        );
        assert!(folder.join("info.nfo").is_file());
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_a_payload_known_to_be_new_is_owned_before_it_finishes() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let folder = tmp.path().join("payload/Unfinished.Release");
        let id = admit_unfinished(&service, &folder).await;
        let mut job = engine.export_job(id).await.unwrap().unwrap();
        assert!(owns_unfinished_payload(&job, &folder));
        // Another disk can have the same inode at this path.
        let created = job.torrent.as_ref().unwrap().created_payload.unwrap();
        if let Some(at) = created.created_unix_ns {
            job.torrent.as_mut().unwrap().created_payload = Some(nzbd_types::PathIdentity {
                created_unix_ns: Some(at + 1),
                ..created
            });
            assert!(!owns_unfinished_payload(&job, &folder));
        }
        // A row from an earlier version, even with verified data.
        let torrent = job.torrent.as_mut().unwrap();
        torrent.created_payload = None;
        torrent.downloaded_bytes = 1;
        assert!(!owns_unfinished_payload(&job, &folder));
        // A managed seed's folder belongs to it alone.
        let private = nzbd_engine::torrent_acquisitions::OWNED_SEED_PARAM;
        job.params.push((private.into(), "1".into()));
        assert!(owns_unfinished_payload(&job, &folder));
        service.shutdown().await;
        engine.shutdown().await;
    }

    /// The engine can have the same torrent for another job, after this one's
    /// was lost. Its engine id may even be this one's old id.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_leaves_the_same_torrent_of_another_job_alone() {
        for (same_id, claimed, delete_data) in [
            (true, true, true),
            (false, true, true),
            (true, true, false),
            (false, true, false),
            (true, false, true),
            (false, false, false),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            let mut ours = service.associations.lock().await[&id].clone();
            let their_folder = tmp.path().join("payload/.runner-seed-99");
            let theirs = {
                let mut registry = service.registry.lock().await;
                registry.delete(&ours.identity, false).await.unwrap();
                let config = TorrentAddConfig {
                    paused: true,
                    output_root: Some(their_folder.clone()),
                    layout: PayloadLayout::PrivateRoot,
                    ..Default::default()
                };
                let metainfo = multi_file_metainfo("Unfinished.Release", &UNFINISHED);
                registry.add_committed(metainfo, config).await.unwrap()
            };
            ours.identity.id = theirs.id + usize::from(!same_id);
            {
                let mut associations = service.associations.lock().await;
                if claimed {
                    let other = Association {
                        identity: theirs.clone(),
                        content_path: their_folder.clone(),
                        ..ours.clone()
                    };
                    associations.insert(JobId(99), other);
                }
                associations.insert(id, ours);
            }

            let expected = match (claimed, delete_data) {
                (true, true) => removed(id, RemovalOutcome::DataDeleted),
                (_, false) => removed(id, RemovalOutcome::DataKept),
                // Another job is about to claim it, so this one waits.
                (false, true) => BackendFact::Stopped {
                    job: id,
                    reason: StopReason::Transient,
                },
            };
            assert_eq!(remove(&service, id, delete_data).await, expected);
            assert_eq!(folder.exists(), !(claimed && delete_data));
            assert!(their_folder.join("info.nfo").is_file());
            assert!(their_folder.join("Subs/en.srt").is_file());
            assert_eq!(service.registry.lock().await.identities(), [theirs]);
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    /// The reverse: a job whose torrent is gone does not keep the engine's
    /// torrent from the job that has it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_removal_is_not_misled_by_a_job_that_lost_the_same_torrent() {
        for delete_data in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let folder = tmp.path().join("payload/Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            {
                let mut associations = service.associations.lock().await;
                let lost = Association {
                    content_path: tmp.path().join("payload/elsewhere"),
                    ..associations[&id].clone()
                };
                associations.insert(JobId(99), lost);
            }
            let outcome = if delete_data {
                RemovalOutcome::DataDeleted
            } else {
                RemovalOutcome::DataKept
            };
            assert_eq!(
                remove(&service, id, delete_data).await,
                removed(id, outcome)
            );
            assert_eq!(folder.exists(), !delete_data);
            assert!(service.registry.lock().await.identities().is_empty());
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_that_appear_after_a_failed_add_are_kept() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (mut service, engine) = service(&tmp).await;
        service.before_managed_add = Some(Arc::new(|| Err(AdmissionError::MissingPending)));
        service
            .admit_raw(
                multi_file_metainfo("Unfinished.Release", &UNFINISHED),
                AddOpts::default(),
            )
            .await
            .unwrap_err();
        let id = engine.snapshot().jobs[0].id;
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("info.nfo"), b"theirs").unwrap();
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataKept)
        );
        assert_eq!(std::fs::read(folder.join("info.nfo")).unwrap(), b"theirs");
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn files_on_a_volume_mounted_after_the_torrent_was_added_are_kept() {
        for detached in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("payload");
            let folder = root.join("Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            if detached {
                detach(&service, id).await;
            }
            // A mount hides the folder the torrent was written to.
            std::fs::rename(&root, tmp.path().join("hidden")).unwrap();
            std::fs::create_dir_all(folder.join("Subs")).unwrap();
            std::fs::write(folder.join("info.nfo"), b"theirs").unwrap();
            std::fs::write(folder.join("Subs/en.srt"), b"theirs").unwrap();
            assert_eq!(
                remove(&service, id, true).await,
                removed(id, RemovalOutcome::DataKept)
            );
            assert_eq!(std::fs::read(folder.join("info.nfo")).unwrap(), b"theirs");
            assert_eq!(
                std::fs::read(folder.join("Subs/en.srt")).unwrap(),
                b"theirs"
            );
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    /// Nothing else would stop it: the queue only starts and pauses torrents
    /// that are not being removed.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_torrent_whose_deletion_failed_stays_stopped() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("payload/single.bin");
        let (service, engine) = service(&tmp).await;
        let accepted = service
            .admit_raw(metainfo(b"single.bin"), AddOpts::default())
            .await
            .unwrap();
        let id = accepted.id;
        let identity = service.associations.lock().await[&id].identity.clone();
        {
            let registry = service.registry.lock().await;
            registry.wait_until_initialized(&identity).await.unwrap();
            registry.resume(&identity).await.unwrap();
        }
        service
            .associations
            .lock()
            .await
            .get_mut(&id)
            .unwrap()
            .start_after_check = true;
        let allow_deletion = |allowed: bool| {
            use std::os::unix::fs::PermissionsExt;
            let mode = if allowed { 0o755 } else { 0o555 };
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(file.parent().unwrap(), mode).unwrap();
        };
        allow_deletion(false);
        if std::fs::write(file.with_file_name("probe"), b"").is_ok() {
            // Permissions do not stop root, so nothing would fail.
            allow_deletion(true);
            service.shutdown().await;
            engine.shutdown().await;
            return;
        }
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataDeletionIncomplete)
        );
        assert!(!service.associations.lock().await[&id].start_after_check);
        assert_eq!(
            service.registry.lock().await.is_paused(&identity),
            Some(true)
        );
        assert!(file.is_file());
        allow_deletion(true);
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataDeleted)
        );
        assert!(!file.exists());
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_refused_torrent_does_not_start_when_its_check_ends() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (service, engine) = service(&tmp).await;
        let id = admit_unfinished(&service, &folder).await;
        let start_held = async |held: Option<bool>| {
            let mut associations = service.associations.lock().await;
            let association = associations.get_mut(&id).unwrap();
            if let Some(held) = held {
                association.start_after_check = held;
            }
            association.start_after_check
        };
        start_held(Some(true)).await;
        let identity = service.associations.lock().await[&id].identity.clone();
        {
            let registry = service.registry.lock().await;
            registry.wait_until_initialized(&identity).await.unwrap();
            registry.resume(&identity).await.unwrap();
            assert_eq!(registry.is_paused(&identity), Some(false));
        }
        let target = tmp.path().join("payload/Another.Release");
        std::fs::rename(&folder, &target).unwrap();
        std::os::unix::fs::symlink(&target, &folder).unwrap();
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::RefusedUnsafeRoot)
        );
        assert!(!start_held(None).await);
        assert_eq!(
            service.registry.lock().await.is_paused(&identity),
            Some(true)
        );
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unfinished_payload_behind_a_link_is_not_deleted() {
        use std::os::unix::fs::symlink;
        for detached in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path().join("payload");
            let folder = root.join("Unfinished.Release");
            let (service, engine) = service(&tmp).await;
            let id = admit_unfinished(&service, &folder).await;
            if detached {
                detach(&service, id).await;
            }
            let subs = folder.join("Subs");
            let refused = |outcome| removed(id, outcome);

            // A folder within the payload leads out of it.
            let outside = tmp.path().join("outside");
            std::fs::rename(&subs, &outside).unwrap();
            symlink(&outside, &subs).unwrap();
            assert_eq!(
                remove(&service, id, true).await,
                refused(RemovalOutcome::RefusedInventoryMismatch)
            );
            std::fs::remove_file(&subs).unwrap();
            std::fs::rename(&outside, &subs).unwrap();

            // The payload folder leads out of the root, or to another's.
            for target in [tmp.path().join("outside"), root.join("Another.Release")] {
                std::fs::rename(&folder, &target).unwrap();
                symlink(&target, &folder).unwrap();
                assert_eq!(
                    remove(&service, id, true).await,
                    refused(RemovalOutcome::RefusedUnsafeRoot)
                );
                assert!(target.join("info.nfo").is_file());
                assert!(target.join("Subs/en.srt").is_file());
                std::fs::remove_file(&folder).unwrap();
                std::fs::rename(&target, &folder).unwrap();
            }

            // A refusal does not prevent a later removal.
            assert_eq!(
                remove(&service, id, false).await,
                removed(id, RemovalOutcome::DataKept)
            );
            assert!(folder.join("info.nfo").is_file());
            service.shutdown().await;
            engine.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_detached_torrent_is_not_deleted_without_its_exact_file_list() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("payload/Unfinished.Release");
        let (service, engine) = service(&tmp).await;
        let id = admit_unfinished(&service, &folder).await;
        detach(&service, id).await;
        let job = engine.export_job(id).await.unwrap().unwrap();
        let metainfo = service
            .state_dir
            .join(job.torrent.as_ref().unwrap().metadata_file.clone());
        let original = std::fs::read(&metainfo).unwrap();
        let other = multi_file_metainfo("Unfinished.Release", &UNFINISHED[..1]);
        for replaced in [Some(other), None] {
            match replaced {
                Some(bytes) => std::fs::write(&metainfo, bytes).unwrap(),
                None => std::fs::remove_file(&metainfo).unwrap(),
            }
            assert_eq!(
                remove(&service, id, true).await,
                removed(id, RemovalOutcome::RefusedInventoryMismatch)
            );
            assert!(folder.join("info.nfo").is_file());
        }
        std::fs::write(&metainfo, original).unwrap();
        assert_eq!(
            remove(&service, id, true).await,
            removed(id, RemovalOutcome::DataDeleted)
        );
        assert!(!folder.exists());
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multi_file_managed_seed_finishes_and_is_copied_into_its_job() {
        let tmp = tempfile::tempdir().unwrap();
        let files: [PayloadFile; 2] = [
            (&["movie.mkv"], b"feature"),
            (&["Subs", "en.srt"], &[3; 40_000]),
        ];
        let (first_run, engine) = service(&tmp).await;
        let accepted = first_run
            .admit_raw(
                multi_file_metainfo("Managed.Release", &files),
                managed_options("multi-file"),
            )
            .await
            .unwrap();
        let child = engine.export_job(accepted.id).await.unwrap().unwrap();
        let donor = child.seed_donor_job_id().unwrap();
        let record = engine.export_job(donor).await.unwrap().unwrap();
        let root = record.torrent.unwrap().payload_root;
        wait_for("allocated files", async || {
            root.join("movie.mkv").is_file() && root.join("Subs/en.srt").is_file()
        })
        .await;
        first_run.shutdown().await;
        engine.shutdown().await;
        std::fs::write(root.join("movie.mkv"), files[0].1).unwrap();
        std::fs::write(root.join("Subs/en.srt"), files[1].1).unwrap();

        let (second_run, engine) = service(&tmp).await;
        second_run.recover_active().await.unwrap();
        let executor = second_run.spawn_backend_executor().unwrap();
        wait_for("a ready donor", async || {
            let job = engine.export_job(donor).await.unwrap().unwrap();
            job.torrent.unwrap().ready_at_unix.is_some()
        })
        .await;
        let job = engine.export_job(donor).await.unwrap().unwrap();
        let subfolder = second_run.payload_subfolder(&job).await.unwrap();
        assert_eq!(subfolder, Path::new(""));
        assert_eq!(
            job.torrent.unwrap().content_path,
            Some(std::fs::canonicalize(&root).unwrap())
        );
        let copy = engine.processing_root().join(&child.dir_name);
        wait_for("the verified copy", async || {
            std::fs::read(copy.join("movie.mkv")).is_ok_and(|data| data == files[0].1)
                && std::fs::read(copy.join("Subs/en.srt")).is_ok_and(|data| data == files[1].1)
        })
        .await;
        second_run.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn torrent_under_a_symlinked_root_finishes_restores_and_is_deleted() {
        let tmp = tempfile::tempdir().unwrap();
        let volume = std::fs::canonicalize(tmp.path()).unwrap().join("volume");
        std::fs::create_dir(&volume).unwrap();
        let link = tmp.path().join("link");
        std::os::unix::fs::symlink(&volume, &link).unwrap();
        let root = link.join("films");
        let files: [PayloadFile; 1] = [(&["movie.mkv"], b"feature")];

        let (first_run, engine) = service_with_root(&tmp, root.clone()).await;
        let accepted = first_run
            .admit_raw(
                multi_file_metainfo("Linked.Release", &files),
                AddOpts::default(),
            )
            .await
            .unwrap();
        let folder = volume.join("films/Linked.Release");
        let movie = folder.join("movie.mkv");
        wait_for("allocated files", async || movie.is_file()).await;
        first_run.shutdown().await;
        engine.shutdown().await;
        std::fs::write(&movie, files[0].1).unwrap();

        let (second_run, engine) = service_with_root(&tmp, root.clone()).await;
        second_run.recover_active().await.unwrap();
        let executor = second_run.spawn_backend_executor().unwrap();
        let record = async |engine: &EngineHandle| {
            let job = engine.export_job(accepted.id).await.unwrap();
            job.and_then(|job| job.torrent)
        };
        wait_for("a ready torrent", async || {
            record(&engine).await.unwrap().ready_at_unix.is_some()
        })
        .await;
        assert_eq!(
            record(&engine).await.unwrap().content_path,
            Some(folder.clone())
        );
        second_run.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();

        let (third_run, engine) = service_with_root(&tmp, root).await;
        third_run.recover_active().await.unwrap();
        assert!(third_run
            .associations
            .lock()
            .await
            .contains_key(&accepted.id));
        let executor = third_run.spawn_backend_executor().unwrap();
        assert!(engine.delete_job(accepted.id, true).await.unwrap());
        wait_for("the deleted torrent", async || {
            record(&engine).await.is_none()
        })
        .await;
        assert!(!movie.exists());
        third_run.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();
    }

    #[tokio::test]
    async fn paused_managed_seed_stays_attached_with_executor_running() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let executor = service.spawn_backend_executor().unwrap();
        let mut opts = managed_options("paused-executor");
        opts.paused = true;
        let accepted = service
            .admit_raw(swarm_metainfo(b"verified-private-payload", true).0, opts)
            .await
            .unwrap();
        let child = engine.export_job(accepted.id).await.unwrap().unwrap();
        let donor = child.seed_donor_job_id().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
        let row = engine.export_job(donor).await.unwrap().unwrap();
        assert!(!row.held(), "{:?}", row.control());
        assert_eq!(row.status, nzbd_types::JobStatus::Paused);
        assert!(service.associations.lock().await.contains_key(&donor));
        service.shutdown().await;
        engine.shutdown().await;
        executor.await.unwrap();
    }

    #[tokio::test]
    async fn managed_descriptor_survives_child_blob_retirement_until_seed_finalization() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let bytes = metainfo(b"pinned.mkv");
        let accepted = service
            .admit_raw(bytes.clone(), managed_options("descriptor-pinned"))
            .await
            .unwrap();
        let child = engine.export_job(accepted.id).await.unwrap().unwrap();
        let donor = child.seed_donor_job_id().unwrap();
        engine.retire_native_torrent_blobs(&child).await.unwrap();
        assert_eq!(
            service.export_metainfo(donor).await.unwrap().unwrap(),
            bytes
        );
        assert!(engine.delete_job(child.id, false).await.unwrap());
        assert_eq!(
            service.export_metainfo(donor).await.unwrap().unwrap(),
            bytes
        );
        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn managed_http_pending_replays_same_id_after_restart_and_preserves_current_intent() {
        let tmp = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ready = release.clone();
        let bytes = metainfo(b"pending.mkv");
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let count = count.clone();
                let ready = ready.clone();
                let bytes = bytes.clone();
                tokio::spawn(async move {
                    let mut buffer = [0u8; 4096];
                    let _ = stream.read(&mut buffer).await;
                    count.fetch_add(1, Ordering::SeqCst);
                    while !ready.load(Ordering::SeqCst) {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        bytes.len()
                    );
                    let _ = stream.write_all(header.as_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                });
            }
        });
        let body = json!({"source":{"type":"torrent_url","uri":format!("http://{address}/native.torrent")},"params":{"monarr-delivery":"1","monarr-transfer":"pending-native"}}).to_string();
        let request = || {
            axum::http::Request::post("/api/v1/jobs")
                .header(CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(body.clone()))
                .unwrap()
        };
        let (first_service, first_engine) = service(&tmp).await;
        let first = router(first_service.clone())
            .oneshot(request())
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::ACCEPTED);
        let first: serde_json::Value =
            serde_json::from_slice(&first.into_body().collect().await.unwrap().to_bytes()).unwrap();
        let id = JobId(first["id"].as_u64().unwrap() as u32);
        first_engine.pause_job(id).await.unwrap();
        first_engine.set_priority(id, 90).await.unwrap();
        first_engine.set_keep_on_failure(id, true).await.unwrap();
        let replay = router(first_service.clone())
            .oneshot(request())
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let replay: serde_json::Value =
            serde_json::from_slice(&replay.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(replay["id"], first["id"]);
        assert!(calls.load(Ordering::SeqCst) <= 1);
        first_service.shutdown().await;
        first_engine.shutdown().await;
        drop(first_service);
        drop(first_engine);
        let (second_service, second_engine) = service(&tmp).await;
        let replay = router(second_service.clone())
            .oneshot(request())
            .await
            .unwrap();
        assert_eq!(replay.status(), StatusCode::OK);
        let replay: serde_json::Value =
            serde_json::from_slice(&replay.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(replay["id"], first["id"]);
        release.store(true, Ordering::SeqCst);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while second_engine
                .native_torrent_pending(id)
                .await
                .unwrap()
                .is_some()
            {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let row = second_engine.export_job(id).await.unwrap().unwrap();
        assert_eq!(row.status, nzbd_types::JobStatus::Paused);
        assert_eq!(row.priority, 90);
        assert!(row
            .params
            .iter()
            .any(|(key, value)| key == "*Runner:KeepOnFailure" && value == "1"));
        assert_eq!(row.torrent_role(), Some("acquisition"));
        assert!(row.seed_donor_job_id().is_some());
        second_service.shutdown().await;
        second_engine.shutdown().await;
        server.abort();
    }

    fn stored_torrents(engine: &EngineHandle, base: &Path) -> StoredTorrents {
        StoredTorrents {
            engine: engine.clone(),
            state_dir: base.join("state"),
            default_root: base.join("payload"),
            proxy_enabled: false,
            dht_enabled: false,
        }
    }

    async fn next_fact(owner: &mut nzbd_engine::backend::BackendOwnerPort) -> BackendFact {
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if let Ok(fact) = owner.try_structural() {
                    return fact;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("backend executor did not emit a structural fact")
    }

    #[test]
    fn transient_control_errors_do_not_terminally_fail_the_job() {
        let job = JobId(7);
        assert_eq!(
            control_error_fact(
                job,
                nzbd_torrent::TorrentError::Engine("initializing".into())
            ),
            BackendFact::Stopped {
                job,
                reason: StopReason::Transient,
            }
        );
        assert_eq!(
            control_error_fact(job, nzbd_torrent::TorrentError::MissingHandle),
            BackendFact::Failed {
                job,
                error: SafeError::from_redacted("torrent control target is unavailable"),
            }
        );
    }

    #[test]
    fn recovery_keeps_transient_magnet_failures_and_reaps_policy_failures() {
        assert!(!deterministic_magnet_recovery_failure(
            &AdmissionError::Torrent(nzbd_torrent::TorrentError::MagnetMetadataTimeout)
        ));
        assert!(!deterministic_magnet_recovery_failure(
            &AdmissionError::Torrent(nzbd_torrent::TorrentError::Engine(
                "peer stream exhausted".into()
            ))
        ));
        assert!(deterministic_magnet_recovery_failure(
            &AdmissionError::Torrent(nzbd_torrent::TorrentError::PrivateMetainfoWithDht)
        ));
        assert!(deterministic_magnet_recovery_failure(
            &AdmissionError::Torrent(nzbd_torrent::TorrentError::MagnetDiscoveryUnavailable)
        ));
        assert!(deterministic_magnet_recovery_failure(
            &AdmissionError::Torrent(nzbd_torrent::TorrentError::InvalidResolvedMagnetMetadata)
        ));
    }

    #[tokio::test]
    async fn native_seed_policy_edit_and_defaults_preserve_explicit_intent() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let service = service.with_transfer_policy(
            SeedPolicy {
                stop_on_complete: true,
                ratio_limit: Some(2.0),
                time_limit_secs: Some(3600),
            },
            HashMap::from([(
                "Linux".into(),
                SeedPolicy {
                    stop_on_complete: false,
                    ratio_limit: Some(0.0),
                    time_limit_secs: None,
                },
            )]),
            None,
        );
        assert!(service.seed_defaults(None).stop_on_complete);
        let category = service.seed_defaults(Some("linux"));
        assert!(!category.stop_on_complete);
        assert_eq!(
            category.ratio_limit, None,
            "category zero explicitly overrides the global ratio"
        );
        assert_eq!(category.time_limit_secs, Some(3600));
        let added = service
            .admit_raw(
                metainfo(b"policy"),
                AddOpts {
                    stop_seeding_on_complete: Some(false),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let original = engine
            .export_job(added.id)
            .await
            .unwrap()
            .unwrap()
            .torrent
            .unwrap();
        assert!(
            !original.seed_policy.stop_on_complete,
            "per-add false overrides the global stop policy"
        );
        let app = crate::router(engine.clone());
        for (body, expected) in [
            (json!({"ratio_limit": -1}), StatusCode::UNPROCESSABLE_ENTITY),
            (
                json!({"time_limit_secs": 0}),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (json!({"stop_on_complete": true}), StatusCode::OK),
        ] {
            let response = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("PUT")
                        .uri(format!("/api/v1/jobs/{}/torrent/seed-policy", added.id.0))
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
        let job = engine.export_job(added.id).await.unwrap().unwrap();
        assert!(job.torrent.unwrap().seed_policy.stop_on_complete);
        assert!(
            engine
                .snapshot()
                .jobs
                .iter()
                .find(|j| j.id == added.id)
                .unwrap()
                .seed_policy
                .unwrap()
                .stop_on_complete
        );
        // A previously completed association must report completion again
        // when explicit recovery has revoked the owner's ready stamp.
        service
            .associations
            .lock()
            .await
            .get_mut(&added.id)
            .unwrap()
            .ready_emitted = true;
        let (_owner, adapter) = nzbd_engine::backend::backend_channel(1, 1);
        publish_backend_state(&adapter, &service.registry, &service.associations, &engine).await;
        assert!(!service.associations.lock().await[&added.id].ready_emitted);
        engine.shutdown().await;
        service.session.stop().await;
    }

    #[test]
    fn a_moving_disk_check_is_activity_but_a_stuck_one_is_not() {
        let mut association = Association {
            identity: nzbd_torrent::EngineIdentity {
                id: 7,
                info_hash_v1: "a".repeat(40),
            },
            applied_pause: None,
            start_after_check: false,
            error_restarts: ErrorRestarts::default(),
            content_path: PathBuf::new(),
            files: vec![],
            uploaded_base: 0,
            engine_uploaded_origin: None,
            last_engine_progress: 50,
            last_engine_scanned: 0,
            last_engine_uploaded: 0,
            ready_emitted: false,
            error_emitted: false,
        };
        let sample = |phase, progress_bytes, scanned_bytes| nzbd_torrent::TorrentStats {
            phase,
            progress_bytes,
            scanned_bytes,
            uploaded_bytes: 0,
            total_bytes: 100,
            file_progress_bytes: vec![],
            content_files: vec![],
            download_bps: 0,
            upload_bps: 0,
            eta_seconds: None,
            peers: Default::default(),
            discovery: Default::default(),
            finished: false,
            error: None,
        };
        use nzbd_torrent::TorrentPhase::{Initializing, Live};

        assert!(association.advanced(&sample(Initializing, 0, 10)));
        assert!(!association.advanced(&sample(Initializing, 0, 10)));
        assert!(association.advanced(&sample(Initializing, 0, 11)));
        assert!(!association.advanced(&sample(Live, 1, 0)));
        assert!(
            association.advanced(&sample(Live, 2, 0)),
            "real progress below the old checkpoint is activity"
        );

        let mut uploading = sample(Live, 2, 0);
        uploading.uploaded_bytes = 1;
        assert!(!association.does_its_work(&uploading));
        uploading.finished = true;
        assert!(association.does_its_work(&uploading));
        assert!(association.does_its_work(&sample(Live, 3, 0)));
    }

    #[tokio::test]
    async fn backend_executor_pauses_and_resumes_once_per_state_change() {
        let tmp = tempfile::tempdir().unwrap();
        let session =
            TorrentSession::start(tmp.path().join("payload"), TorrentSessionConfig::default())
                .await
                .unwrap();
        let mut registry = TorrentRegistry::new(session.clone());
        let identity = registry
            .add_committed(
                metainfo(b"executor.bin"),
                TorrentAddConfig {
                    paused: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let registry = Arc::new(tokio::sync::Mutex::new(registry));
        let associations = Arc::new(tokio::sync::Mutex::new(HashMap::from([(
            JobId(7),
            Association {
                identity: identity.clone(),
                applied_pause: None,
                start_after_check: false,
                error_restarts: ErrorRestarts::default(),
                content_path: tmp.path().join("payload/executor.bin"),
                files: vec![PathBuf::from("executor.bin")],
                uploaded_base: 0,
                engine_uploaded_origin: None,
                last_engine_progress: 0,
                last_engine_scanned: 0,
                last_engine_uploaded: 0,
                ready_emitted: false,
                error_emitted: false,
            },
        )])));
        let (mut owner, adapter) = backend_channel(8, 8);
        let engine = Engine::spawn(EngineConfig::single_node(
            vec![],
            tmp.path().join("executor-state"),
            tmp.path().join("executor-dest"),
            Tuning::default(),
            None,
        ))
        .await
        .unwrap();
        let executor = tokio::spawn(run_backend_executor(
            adapter,
            registry.clone(),
            associations,
            None,
            stored_torrents(&engine, tmp.path()),
            Default::default(),
            Default::default(),
        ));

        owner
            .try_command(BackendCommand::Pause { job: JobId(7) })
            .unwrap();
        assert_eq!(
            next_fact(&mut owner).await,
            BackendFact::Stopped {
                job: JobId(7),
                reason: StopReason::Paused,
            }
        );
        assert_eq!(registry.lock().await.is_paused(&identity), Some(true));

        owner
            .try_command(BackendCommand::Pause { job: JobId(7) })
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), next_fact(&mut owner))
                .await
                .is_err()
        );

        owner
            .try_command(BackendCommand::Resume { job: JobId(7) })
            .unwrap();
        assert_eq!(
            next_fact(&mut owner).await,
            BackendFact::Resumed { job: JobId(7) }
        );
        assert_eq!(registry.lock().await.is_paused(&identity), Some(false));

        owner
            .try_command(BackendCommand::Resume { job: JobId(7) })
            .unwrap();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), next_fact(&mut owner))
                .await
                .is_err()
        );

        owner
            .try_command(BackendCommand::Pause { job: JobId(8) })
            .unwrap();
        assert_eq!(
            next_fact(&mut owner).await,
            BackendFact::Stopped {
                job: JobId(8),
                reason: StopReason::Transient,
            }
        );

        drop(owner);
        executor.await.unwrap();
        engine.shutdown().await;
        session.stop().await;
    }

    /// The test's hold on the disk. Letting go ends a stall, because a failed
    /// test cannot shut its runtime down while a read is still waiting.
    struct TestDisk(Arc<DiskFaults>);

    impl TestDisk {
        fn set_full(&self, full: bool) {
            self.0.full.store(full, Ordering::SeqCst);
        }

        fn set_stalled(&self, stalled: bool) {
            self.0.stalled.store(stalled, Ordering::SeqCst);
        }
    }

    impl Drop for TestDisk {
        fn drop(&mut self) {
            self.set_stalled(false);
        }
    }

    /// A torrent being fetched by the real engine, from a peer on this host,
    /// behind the real backend executor. The test plays the queue owner.
    struct ControlledTorrent {
        tmp: tempfile::TempDir,
        disk: TestDisk,
        seeder: TorrentSession,
        session: TorrentSession,
        registry: Arc<tokio::sync::Mutex<TorrentRegistry>>,
        associations: Arc<tokio::sync::Mutex<HashMap<JobId, Association>>>,
        identity: nzbd_torrent::EngineIdentity,
        owner: nzbd_engine::backend::BackendOwnerPort,
        engine: EngineHandle,
        executor: tokio::task::JoinHandle<()>,
    }

    impl ControlledTorrent {
        const JOB: JobId = JobId(7);
        const PAYLOAD: &'static [u8] = &[7; 200_000];
        const START: BackendCommand = BackendCommand::Start { job: Self::JOB };
        const PAUSE: BackendCommand = BackendCommand::Pause { job: Self::JOB };
        const STARTED: BackendFact = BackendFact::Resumed { job: Self::JOB };
        const PAUSED: BackendFact = BackendFact::Stopped {
            job: Self::JOB,
            reason: StopReason::Paused,
        };
        const DISK_FULL: BackendFact = BackendFact::Stopped {
            job: Self::JOB,
            reason: StopReason::StorageFull,
        };

        /// Added by admission, to a disk with room.
        async fn admitted() -> Self {
            Self::new(false, false).await
        }

        /// Added by restart recovery, which reopens existing files, to a disk
        /// that is full, so its first check fails.
        async fn restored_to_a_full_disk() -> Self {
            let mut torrent = Self::new(true, true).await;
            torrent.wait_for_fact(Self::DISK_FULL).await;
            torrent
        }

        async fn new(overwrite: bool, disk_full: bool) -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let metainfo = swarm_metainfo(Self::PAYLOAD, false).0;
            let name = nzbd_torrent::inspect_metainfo(&metainfo, false, false)
                .unwrap()
                .name;
            let seed_root = tmp.path().join("seed");
            std::fs::create_dir_all(&seed_root).unwrap();
            std::fs::write(seed_root.join(&name), Self::PAYLOAD).unwrap();
            let seeder = TorrentSession::start_with_dht_bootstrap_for_test(
                seed_root,
                TorrentSessionConfig {
                    listen_port_range: Some(30_000..60_000),
                    ..Default::default()
                },
                Vec::new(),
            )
            .await
            .unwrap();
            let seed = seeder
                .add_metainfo(
                    metainfo.clone(),
                    TorrentAddConfig {
                        overwrite: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            seed.wait_until_completed().await.unwrap();
            let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, seeder.tcp_listen_port().unwrap()));

            let disk = TestDisk(Arc::default());
            disk.set_full(disk_full);
            let session = TorrentSession::start_with_disk_faults_for_test(
                tmp.path().join("payload"),
                TorrentSessionConfig {
                    listen_port_range: Some(30_000..60_000),
                    ..Default::default()
                },
                disk.0.clone(),
            )
            .await
            .unwrap();
            let mut registry = TorrentRegistry::new(session.clone());
            let identity = registry
                .add_committed(
                    metainfo,
                    TorrentAddConfig {
                        paused: true,
                        overwrite,
                        initial_peers: vec![peer],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let registry = Arc::new(tokio::sync::Mutex::new(registry));
            let associations = Arc::new(tokio::sync::Mutex::new(HashMap::from([(
                Self::JOB,
                Association {
                    identity: identity.clone(),
                    applied_pause: None,
                    start_after_check: false,
                    error_restarts: ErrorRestarts::default(),
                    content_path: tmp.path().join("payload").join(&name),
                    files: vec![PathBuf::from(name)],
                    uploaded_base: 0,
                    engine_uploaded_origin: None,
                    last_engine_progress: 0,
                    last_engine_scanned: 0,
                    last_engine_uploaded: 0,
                    ready_emitted: false,
                    error_emitted: false,
                },
            )])));
            let (owner, adapter) = backend_channel(8, 64);
            let engine = Engine::spawn(EngineConfig::single_node(
                vec![],
                tmp.path().join("state"),
                tmp.path().join("dest"),
                Tuning::default(),
                None,
            ))
            .await
            .unwrap();
            let executor = tokio::spawn(run_backend_executor(
                adapter,
                registry.clone(),
                associations.clone(),
                None,
                stored_torrents(&engine, tmp.path()),
                Default::default(),
                Default::default(),
            ));
            Self {
                tmp,
                disk,
                seeder,
                session,
                registry,
                associations,
                identity,
                owner,
                engine,
                executor,
            }
        }

        /// Start it, and let the disk fill up while it downloads.
        async fn fail_with_a_full_disk(&mut self) {
            self.wait_for_phase(EnginePhase::Paused).await;
            self.disk.set_full(true);
            self.command(Self::START, Self::STARTED).await;
            self.wait_for_fact(Self::DISK_FULL).await;
            assert_eq!(self.stats().await.phase, EnginePhase::Error);
        }

        async fn stats(&self) -> nzbd_torrent::TorrentStats {
            self.registry.lock().await.stats(&self.identity).unwrap()
        }

        async fn wait_for_phase(&self, wanted: EnginePhase) {
            wait_for(&format!("{wanted:?}"), async || {
                self.stats().await.phase == wanted
            })
            .await;
        }

        async fn wait_until_finished(&self) {
            wait_for("the finished payload", async || self.stats().await.finished).await;
        }

        async fn command(&mut self, command: BackendCommand, wanted: BackendFact) {
            self.owner.try_command(command).unwrap();
            self.wait_for_fact(wanted).await;
        }

        async fn wait_for_fact(&mut self, wanted: BackendFact) {
            let mut other = Vec::new();
            let found = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    match self.owner.try_structural() {
                        Ok(fact) if fact == wanted => return,
                        Ok(fact) => other.push(fact),
                        Err(_) => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
                    }
                }
            })
            .await;
            assert!(found.is_ok(), "expected {wanted:?}, got {other:?}");
        }

        /// Let a new peer download the whole payload from this torrent alone.
        async fn serve_a_peer(&self, name: &str) {
            let peer = TorrentSession::start_with_dht_bootstrap_for_test(
                self.tmp.path().join(name),
                TorrentSessionConfig::default(),
                Vec::new(),
            )
            .await
            .unwrap();
            let port = self.session.tcp_listen_port().unwrap();
            let download = peer
                .add_metainfo(
                    swarm_metainfo(Self::PAYLOAD, false).0,
                    TorrentAddConfig {
                        initial_peers: vec![SocketAddr::from((Ipv4Addr::LOCALHOST, port))],
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            tokio::time::timeout(
                std::time::Duration::from_secs(10),
                download.wait_until_completed(),
            )
            .await
            .expect("the peer finishes")
            .unwrap();
            peer.stop().await;
        }

        async fn wait_for_uploads(&mut self, wanted: u64) {
            let mut seen = 0;
            let found = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while seen < wanted {
                    if let Some(progress) = self.owner.latest_progress().get(&Self::JOB) {
                        seen = progress.uploaded_bytes;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await;
            assert!(
                found.is_ok(),
                "expected {wanted} uploaded bytes, got {seen}"
            );
        }

        async fn stop(self) {
            drop(self.owner);
            self.executor.await.unwrap();
            self.engine.shutdown().await;
            self.session.stop().await;
            self.seeder.stop().await;
            drop(self.tmp);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_after_an_engine_error_finishes_the_download() {
        let mut torrent = ControlledTorrent::admitted().await;
        torrent.fail_with_a_full_disk().await;

        torrent.disk.set_full(false);
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_until_finished().await;
        torrent.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn uploads_before_and_after_a_pause_are_both_counted() {
        let payload = ControlledTorrent::PAYLOAD.len() as u64;
        let mut torrent = ControlledTorrent::admitted().await;
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_until_finished().await;
        torrent.serve_a_peer("first").await;
        // Paused at once, before a poll has to have seen the last uploads.
        torrent
            .command(ControlledTorrent::PAUSE, ControlledTorrent::PAUSED)
            .await;
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.serve_a_peer("second").await;
        torrent.wait_for_uploads(2 * payload).await;
        torrent.stop().await;
    }

    /// A torrent added paused has uploaded nothing yet, so what its first
    /// sample reports was all uploaded since.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn uploads_before_the_first_sample_are_counted() {
        let torrent = ControlledTorrent::admitted().await;
        let registry = torrent.registry.clone();
        let mut association = torrent.associations.lock().await[&ControlledTorrent::JOB].clone();
        association.uploaded_base = 100;
        association.engine_uploaded_origin =
            upload_origin(&*registry.lock().await, &torrent.identity);
        assert_eq!(association.count_uploads(30), 130);
        torrent.stop().await;
    }

    #[test]
    fn uploads_before_and_after_a_restart_are_both_counted() {
        let identity = |id| nzbd_torrent::EngineIdentity {
            id,
            info_hash_v1: "a".repeat(40),
        };
        let mut association = Association {
            identity: identity(7),
            applied_pause: None,
            start_after_check: false,
            error_restarts: ErrorRestarts::default(),
            content_path: PathBuf::new(),
            files: vec![],
            uploaded_base: 100,
            engine_uploaded_origin: Some(20),
            last_engine_progress: 0,
            last_engine_scanned: 0,
            last_engine_uploaded: 50,
            ready_emitted: false,
            error_emitted: false,
        };
        association.reattach(identity(8));
        assert_eq!(association.identity.id, 8);
        assert_eq!(association.uploaded_base, 130);
        assert_eq!(association.engine_uploaded_origin, Some(0));
        assert_eq!(association.last_engine_uploaded, 0);
    }

    #[test]
    fn repeated_error_restarts_are_paced() {
        let mut restarts = ErrorRestarts::default();
        let mut now = std::time::Instant::now();
        assert!(restarts.allow(now), "the first restart is immediate");
        for expected in [30, 60, 120, 240, 480, 960, 1920, 3600, 3600] {
            assert!(!restarts.allow(now));
            now += std::time::Duration::from_secs(expected - 1);
            assert!(!restarts.allow(now));
            now += std::time::Duration::from_secs(1);
            assert!(restarts.allow(now), "after {expected} s");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_restart_that_fails_again_is_reported_and_waits() {
        let mut torrent = ControlledTorrent::admitted().await;
        torrent.fail_with_a_full_disk().await;
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_for_fact(ControlledTorrent::DISK_FULL).await;

        // Told of the error, the owner may give the slot to another torrent.
        let held = torrent.associations.lock().await[&ControlledTorrent::JOB].start_after_check;
        assert!(!held, "the failed start must not try again by itself");

        // Or it answers with another start. With room again it
        // would finish at once, but the next restart is not due.
        torrent.disk.set_full(false);
        torrent.owner.try_command(ControlledTorrent::START).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        assert_eq!(torrent.stats().await.phase, EnginePhase::Error);

        // Neither the scheduler nor the disk guard ends the wait.
        let restarts = async |torrent: &ControlledTorrent| {
            torrent.associations.lock().await[&ControlledTorrent::JOB]
                .error_restarts
                .count
        };
        torrent
            .command(
                BackendCommand::PauseForStorage {
                    job: ControlledTorrent::JOB,
                },
                // Not a full-disk report: no write failed.
                BackendFact::Stopped {
                    job: ControlledTorrent::JOB,
                    reason: StopReason::StorageHold,
                },
            )
            .await;
        assert_eq!(restarts(&torrent).await, 1);

        // The user does, though the torrent is paused already.
        torrent.owner.try_command(ControlledTorrent::PAUSE).unwrap();
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_until_finished().await;
        torrent.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_torrent_paused_in_an_engine_error_can_be_started_again() {
        let mut torrent = ControlledTorrent::admitted().await;
        torrent.fail_with_a_full_disk().await;

        torrent
            .command(ControlledTorrent::PAUSE, ControlledTorrent::PAUSED)
            .await;
        torrent.disk.set_full(false);
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_until_finished().await;
        torrent.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pause_during_the_recheck_after_an_engine_error_holds() {
        let mut torrent = ControlledTorrent::restored_to_a_full_disk().await;

        torrent.disk.set_full(false);
        torrent.disk.set_stalled(true);
        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_for_phase(EnginePhase::Initializing).await;
        torrent
            .command(ControlledTorrent::PAUSE, ControlledTorrent::PAUSED)
            .await;
        torrent.disk.set_stalled(false);
        // Watch across several polls: it must never go live.
        for _ in 0..250 {
            assert_ne!(torrent.stats().await.phase, EnginePhase::Live);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(torrent.stats().await.phase, EnginePhase::Paused);

        torrent
            .command(ControlledTorrent::START, ControlledTorrent::STARTED)
            .await;
        torrent.wait_until_finished().await;
        torrent.stop().await;
    }

    #[tokio::test]
    async fn raw_route_commits_descriptor_before_managed_add_and_deduplicates() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let body = metainfo(b"payload.bin");

        let response = router(service.clone())
            .oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/x-bittorrent")
                    .body(axum::body::Body::from(body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let first: serde_json::Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        let persisted = nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        let torrent = persisted.jobs[0].torrent.as_ref().unwrap();
        assert!(tmp
            .path()
            .join("state")
            .join(&torrent.metadata_file)
            .exists());
        assert!(persisted.pending_admissions.is_empty());

        let response = router(service)
            .oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/x-bittorrent")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let duplicate: serde_json::Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(duplicate["id"], first["id"]);
        assert_eq!(duplicate["created"], false);
        assert_eq!(engine.snapshot().jobs.len(), 1);
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn managed_add_failure_observes_descriptor_and_queue_already_durable() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut service, engine) = service(&tmp).await;
        let state = tmp.path().join("state");
        let observed_state = state.clone();
        service.before_managed_add = Some(Arc::new(move || {
            let persisted = nzbd_state::SnapshotStore::open(&observed_state)?
                .load()?
                .expect("queue commit must precede managed add");
            let torrent = persisted.jobs[0]
                .torrent
                .as_ref()
                .expect("torrent row must precede managed add");
            assert!(observed_state.join(&torrent.metadata_file).exists());
            Err(AdmissionError::MissingPending)
        }));

        let error = service
            .admit_raw(metainfo(b"ordered.bin"), AddOpts::default())
            .await
            .unwrap_err();
        assert!(matches!(error, AdmissionError::MissingPending));
        assert_eq!(engine.snapshot().jobs.len(), 1);
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn invalid_input_is_422_without_a_live_or_pending_job() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let response = router(service)
            .oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/x-bittorrent")
                    .body(axum::body::Body::from("not bencode"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(engine.snapshot().jobs.is_empty());
        assert!(nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap_or_default()
            .pending_admissions
            .is_empty());
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn trackerless_magnet_without_dht_is_rejected_before_reservation() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let request = serde_json::json!({
            "source": {
                "type": "magnet",
                "uri": "magnet:?xt=urn:btih:0000000000000000000000000000000000000000&dn=offline"
            }
        });
        let response = router(service)
            .oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("no usable peer source while DHT is disabled"));
        let persisted = nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap_or_default();
        assert!(persisted.pending_admissions.is_empty());
        assert!(PendingSourceStore::open(&tmp.path().join("state"))
            .unwrap()
            .inventory()
            .unwrap()
            .is_empty());
        engine.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pending_public_magnet_recovers_through_dht_and_transfers() {
        let tmp = tempfile::tempdir().unwrap();
        let payload = (0..64 * 1024)
            .map(|index| ((index * 29 + 11) % 251) as u8)
            .collect::<Vec<_>>();
        let (torrent, info_hash) = swarm_metainfo(&payload, false);

        let seed_root = tmp.path().join("seed");
        std::fs::create_dir_all(&seed_root).unwrap();
        std::fs::write(seed_root.join(DHT_SWARM_FILE), &payload).unwrap();
        let seeder = TorrentSession::start_with_dht_bootstrap_for_test(
            seed_root,
            TorrentSessionConfig {
                listen_port_range: Some(30_000..60_000),
                ..Default::default()
            },
            Vec::new(),
        )
        .await
        .unwrap();
        let seed_port = seeder.tcp_listen_port().unwrap();
        let seed = seeder
            .add_metainfo(
                torrent,
                TorrentAddConfig {
                    overwrite: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            seed.wait_until_completed(),
        )
        .await
        .expect("loopback seeder hash check timed out")
        .unwrap();

        let dht_socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let dht_address = dht_socket.local_addr().unwrap();
        let get_peers_count = Arc::new(AtomicUsize::new(0));
        let dht_task = tokio::spawn(dht_swarm_node(
            dht_socket,
            info_hash,
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, seed_port)),
            get_peers_count.clone(),
        ));

        let state = tmp.path().join("state");
        let payload_root = tmp.path().join("payload");
        let engine = Engine::spawn(EngineConfig::single_node(
            vec![],
            state.clone(),
            tmp.path().join("dest"),
            Tuning::default(),
            None,
        ))
        .await
        .unwrap();
        let session = TorrentSession::start_with_dht_bootstrap_for_test(
            payload_root.clone(),
            TorrentSessionConfig {
                dht: true,
                ..Default::default()
            },
            vec![dht_address],
        )
        .await
        .unwrap();
        let service =
            TorrentAdmissionService::new(engine.clone(), session, state.clone(), false, true);
        let executor = service.spawn_backend_executor().unwrap();
        let magnet = format!(
            "magnet:?xt=urn:btih:{}&dn=production",
            info_hash
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        let pending = engine
            .reserve_torrent_admission(
                TorrentSource::Magnet,
                magnet.into_bytes(),
                AddOpts::default(),
            )
            .await
            .unwrap();
        let recovered = service.recover().await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].id, pending);
        assert!(recovered[0].created);

        let downloaded = payload_root.join(DHT_SWARM_FILE);
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                if std::fs::read(&downloaded).is_ok_and(|bytes| bytes == payload) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("production DHT magnet transfer timed out");
        assert!(
            get_peers_count.load(Ordering::SeqCst) >= 2,
            "production admission must rediscover a peer after metadata-only resolution"
        );
        let persisted = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert!(persisted.pending_admissions.is_empty());
        assert_eq!(persisted.jobs.len(), 1);

        service.shutdown().await;
        seeder.stop().await;
        dht_task.abort();
        engine.shutdown().await;
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), executor).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dht_resolved_private_magnet_is_rejected_and_cleans_pending_state() {
        let tmp = tempfile::tempdir().unwrap();
        let payload = b"private-over-public-discovery".to_vec();
        let (info, info_hash) = swarm_info(&payload, true);
        let peer_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let peer_address = peer_listener.local_addr().unwrap();
        let peer_task = tokio::spawn(metadata_peer(peer_listener, info, info_hash));

        let dht_socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let dht_address = dht_socket.local_addr().unwrap();
        let get_peers_count = Arc::new(AtomicUsize::new(0));
        let dht_task = tokio::spawn(dht_swarm_node(
            dht_socket,
            info_hash,
            peer_address,
            get_peers_count.clone(),
        ));

        let state = tmp.path().join("private-state");
        let payload_root = tmp.path().join("private-payload");
        let engine = Engine::spawn(EngineConfig::single_node(
            vec![],
            state.clone(),
            tmp.path().join("private-dest"),
            Tuning::default(),
            None,
        ))
        .await
        .unwrap();
        let session = TorrentSession::start_with_dht_bootstrap_for_test(
            payload_root.clone(),
            TorrentSessionConfig {
                dht: true,
                ..Default::default()
            },
            vec![dht_address],
        )
        .await
        .unwrap();
        let service =
            TorrentAdmissionService::new(engine.clone(), session, state.clone(), false, true);
        let magnet = format!(
            "magnet:?xt=urn:btih:{}",
            info_hash
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            router(service.clone()).oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(
                        json!({"source":{"type":"magnet","uri":magnet}}).to_string(),
                    ))
                    .unwrap(),
            ),
        )
        .await
        .expect("private DHT magnet admission timed out")
        .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["error"]
            .as_str()
            .unwrap()
            .contains("private and cannot be added while DHT is enabled"));
        assert!(get_peers_count.load(Ordering::SeqCst) >= 1);
        let persisted = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert!(persisted.pending_admissions.is_empty());
        assert!(persisted.jobs.is_empty());
        assert!(PendingSourceStore::open(&state)
            .unwrap()
            .inventory()
            .unwrap()
            .is_empty());
        assert_eq!(std::fs::read_dir(&payload_root).unwrap().count(), 0);
        tokio::time::timeout(std::time::Duration::from_secs(5), peer_task)
            .await
            .expect("private metadata peer did not finish")
            .unwrap();

        service.shutdown().await;
        dht_task.abort();
        engine.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dht_timeout_stops_lookup_cleans_explicit_admission_and_keeps_recovery_pending() {
        let tmp = tempfile::tempdir().unwrap();
        let dht_socket = tokio::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let dht_address = dht_socket.local_addr().unwrap();
        let get_peers_count = Arc::new(AtomicUsize::new(0));
        let (first_query_sent, first_query_received) = tokio::sync::oneshot::channel();
        let timeout_gate = Arc::new(tokio::sync::Notify::new());
        let dht_task = tokio::spawn(empty_dht_node(
            dht_socket,
            get_peers_count.clone(),
            Some(first_query_sent),
        ));

        let state = tmp.path().join("timeout-state");
        let engine = Engine::spawn(EngineConfig::single_node(
            vec![],
            state.clone(),
            tmp.path().join("timeout-dest"),
            Tuning::default(),
            None,
        ))
        .await
        .unwrap();
        let session = TorrentSession::start_with_dht_bootstrap_for_test(
            tmp.path().join("timeout-payload"),
            TorrentSessionConfig {
                dht: true,
                ..Default::default()
            },
            vec![dht_address],
        )
        .await
        .unwrap()
        .with_magnet_metadata_timeout_for_test(std::time::Duration::from_millis(300))
        .with_magnet_metadata_timeout_gate_for_test(timeout_gate.clone());
        let service =
            TorrentAdmissionService::new(engine.clone(), session, state.clone(), false, true);
        let magnet = "magnet:?xt=urn:btih:1111111111111111111111111111111111111111";
        let request = axum::http::Request::post("/api/v1/jobs")
            .header(CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from(
                json!({"source":{"type":"magnet","uri":magnet}}).to_string(),
            ))
            .unwrap();
        let request_task = tokio::spawn(router(service.clone()).oneshot(request));
        tokio::time::timeout(std::time::Duration::from_secs(5), first_query_received)
            .await
            .expect("timed out before DHT issued its first get_peers request")
            .expect("DHT node stopped before reporting its first get_peers request");
        timeout_gate.notify_one();
        let response = tokio::time::timeout(std::time::Duration::from_secs(5), request_task)
            .await
            .expect("metadata resolution did not time out after the DHT request")
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
        let snapshot = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert!(snapshot.pending_admissions.is_empty());
        assert!(PendingSourceStore::open(&state)
            .unwrap()
            .inventory()
            .unwrap()
            .is_empty());
        let queries_after_timeout = get_peers_count.load(Ordering::SeqCst);
        assert!(queries_after_timeout >= 1);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            get_peers_count.load(Ordering::SeqCst),
            queries_after_timeout,
            "dropping the timed-out resolution must stop its DHT request stream"
        );

        let pending = engine
            .reserve_torrent_admission(
                TorrentSource::Magnet,
                magnet.as_bytes().to_vec(),
                AddOpts::default(),
            )
            .await
            .unwrap();
        assert!(service.recover().await.unwrap().is_empty());
        let snapshot = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.pending_admissions.len(), 1);
        assert_eq!(snapshot.pending_admissions[0].job_id, pending);
        assert_eq!(
            PendingSourceStore::open(&state)
                .unwrap()
                .inventory()
                .unwrap(),
            vec![pending]
        );

        service.shutdown().await;
        dht_task.abort();
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn typed_http_source_uses_the_same_durable_admission_path() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let tmp = tempfile::tempdir().unwrap();
        let body = metainfo(b"fetched.bin");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(&body).await.unwrap();
        });
        let (service, engine) = service(&tmp).await;
        let request = serde_json::json!({
            "source": {"type": "torrent_url", "uri": format!("http://{address}/source?passkey=secret")},
            "category": "test"
        });
        let response = router(service)
            .oneshot(
                axum::http::Request::post("/api/v1/jobs")
                    .header(CONTENT_TYPE, "application/json")
                    .body(axum::body::Body::from(request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        server.await.unwrap();
        let persisted = nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert_eq!(persisted.jobs.len(), 1);
        assert_eq!(persisted.jobs[0].category.as_deref(), Some("test"));
        assert!(persisted.pending_admissions.is_empty());
        let serialized = serde_json::to_string(&persisted).unwrap();
        assert!(!serialized.contains("passkey"));
        assert!(
            nzbd_state::torrent_sources::PendingSourceStore::open(&tmp.path().join("state"))
                .unwrap()
                .inventory()
                .unwrap()
                .is_empty()
        );
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn category_root_is_validated_instead_of_the_unused_default_root() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let category_root = tmp.path().join("category-payload");
        std::fs::create_dir_all(&category_root).unwrap();
        std::fs::create_dir_all(tmp.path().join("payload/category.bin")).unwrap();
        let service = service.with_category_payload_roots(HashMap::from([(
            "Movies".to_string(),
            category_root.clone(),
        )]));

        let result = service
            .admit_raw(
                metainfo(b"category.bin"),
                AddOpts {
                    category: Some("movies".into()),
                    ..Default::default()
                },
            )
            .await
            .expect("unused default-root collision must not reject category admission");
        assert!(result.created);
        let persisted = nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert_eq!(persisted.jobs.len(), 1);
        assert_eq!(persisted.jobs[0].category.as_deref(), Some("Movies"));
        assert_eq!(
            persisted.jobs[0].torrent.as_ref().unwrap().payload_root,
            category_root
        );

        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn category_root_collision_is_rejected_before_durable_commit() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let category_root = tmp.path().join("category-payload");
        std::fs::create_dir_all(category_root.join("collision.bin")).unwrap();
        let service = service
            .with_category_payload_roots(HashMap::from([("Movies".to_string(), category_root)]));

        let error = service
            .admit_raw(
                metainfo(b"collision.bin"),
                AddOpts {
                    category: Some("movies".into()),
                    ..Default::default()
                },
            )
            .await
            .expect_err("category-root type collision must be rejected");
        assert!(matches!(
            error,
            AdmissionError::Torrent(nzbd_torrent::TorrentError::ExistingPathType(_))
        ));
        let persisted = nzbd_state::SnapshotStore::open(&tmp.path().join("state"))
            .unwrap()
            .load()
            .unwrap()
            .unwrap_or_default();
        assert!(persisted.jobs.is_empty());
        assert!(persisted.pending_admissions.is_empty());

        service.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn recover_resumes_a_durable_http_intent_and_reaps_orphans() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let tmp = tempfile::tempdir().unwrap();
        let body = metainfo(b"recovered.bin");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            let _ = stream.read(&mut request).await.unwrap();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(&body).await.unwrap();
        });
        let (service, engine) = service(&tmp).await;
        let state = tmp.path().join("state");
        let secret = format!("http://{address}/source?passkey=restart-secret");
        let job = engine
            .reserve_torrent_admission(TorrentSource::Url, secret.into_bytes(), AddOpts::default())
            .await
            .unwrap();
        let store = PendingSourceStore::open(&state).unwrap();
        store.write(JobId(999), b"orphan-secret").unwrap();

        let raw: serde_json::Value =
            serde_json::from_slice(&std::fs::read(state.join("queue.json")).unwrap()).unwrap();
        assert_eq!(raw["schema_version"], nzbd_state::QUEUE_SCHEMA_VERSION);
        assert_eq!(raw["pending_admissions"][0]["job_id"], job.0);
        assert_eq!(raw["pending_admissions"][0]["source"], "url");
        assert_eq!(
            raw["pending_admissions"][0]["secret_ref"],
            format!("torrents/pending/{}.source", job.0)
        );
        assert!(!raw.to_string().contains("restart-secret"));

        // Boot restores local state first; remote source fetches can wait
        // until after the API has started accepting health probes.
        tokio::time::timeout(std::time::Duration::from_secs(1), service.recover_active())
            .await
            .expect("local recovery stalled on a network source")
            .unwrap();
        assert_eq!(store.inventory().unwrap(), vec![job]);
        assert_eq!(
            nzbd_state::SnapshotStore::open(&state)
                .unwrap()
                .load()
                .unwrap()
                .unwrap()
                .pending_admissions
                .len(),
            1
        );
        let recovered = service.recover_pending().await.unwrap();
        server.await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].id, job);
        assert!(store.inventory().unwrap().is_empty());
        let persisted = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert!(persisted.pending_admissions.is_empty());
        assert_eq!(persisted.jobs[0].id, job);
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn stale_recovery_plan_cannot_remove_a_newly_linked_pending_source() {
        let tmp = tempfile::tempdir().unwrap();
        let (_service, engine) = service(&tmp).await;
        let stale = engine.recovery_document().await.unwrap();
        assert!(stale.pending_admissions.is_empty());
        let job = engine
            .reserve_torrent_admission(
                TorrentSource::Url,
                b"http://127.0.0.1/source".to_vec(),
                AddOpts::default(),
            )
            .await
            .unwrap();
        let store = PendingSourceStore::open(&tmp.path().join("state")).unwrap();
        // This ID appears unlinked in the old owner plan, but cleanup must
        // recheck the current pending reservation in the owner's FIFO.
        assert!(!engine.remove_orphan_torrent_source(job).await.unwrap());
        assert_eq!(store.read(job).unwrap(), b"http://127.0.0.1/source");
        let orphan = JobId(999);
        store.write(orphan, b"unlinked").unwrap();
        assert!(engine.remove_orphan_torrent_source(orphan).await.unwrap());
        assert_eq!(store.inventory().unwrap(), vec![job]);
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn recover_removes_a_deterministically_unusable_pending_magnet() {
        let tmp = tempfile::tempdir().unwrap();
        let (service, engine) = service(&tmp).await;
        let state = tmp.path().join("state");
        let job = engine
            .reserve_torrent_admission(
                TorrentSource::Magnet,
                b"magnet:?xt=urn:btih:0000000000000000000000000000000000000000".to_vec(),
                AddOpts::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            PendingSourceStore::open(&state)
                .unwrap()
                .inventory()
                .unwrap(),
            vec![job]
        );

        assert!(service.recover().await.unwrap().is_empty());
        let persisted = nzbd_state::SnapshotStore::open(&state)
            .unwrap()
            .load()
            .unwrap()
            .unwrap();
        assert!(persisted.pending_admissions.is_empty());
        assert!(PendingSourceStore::open(&state)
            .unwrap()
            .inventory()
            .unwrap()
            .is_empty());
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn watch_rejects_a_bad_entry_and_continues_to_the_next() {
        let tmp = tempfile::tempdir().unwrap();
        let watch = tmp.path().join("watch");
        std::fs::create_dir(&watch).unwrap();
        std::fs::write(watch.join("a.torrent"), b"bad").unwrap();
        std::fs::write(watch.join("b.torrent"), metainfo(b"watch.bin")).unwrap();
        let (service, engine) = service(&tmp).await;

        let results = service.scan_watch_once(&watch).await.unwrap();
        assert_eq!(results.len(), 1);
        assert!(watch.join("a.torrent.rejected").exists());
        assert!(watch.join("b.torrent.processed").exists());
        assert!(service.scan_watch_once(&watch).await.unwrap().is_empty());
        assert_eq!(engine.snapshot().jobs.len(), 1);
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn watch_leaves_valid_input_in_place_after_an_internal_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let watch = tmp.path().join("watch");
        std::fs::create_dir(&watch).unwrap();
        let source = watch.join("retry.torrent");
        std::fs::write(&source, metainfo(b"retry.bin")).unwrap();
        let (service, engine) = service(&tmp).await;
        engine.shutdown().await;

        let error = service.scan_watch_once(&watch).await.unwrap_err();
        assert!(matches!(error, AdmissionError::Engine(_)));
        assert!(source.exists());
        assert!(!watch.join("retry.torrent.rejected").exists());
    }

    #[test]
    fn internal_errors_are_opaque_server_failures() {
        assert!(!AdmissionError::MissingPending.is_input_error());
        assert!(!AdmissionError::Torrent(nzbd_torrent::TorrentError::Engine(
            "magnet:?xt=secret".into()
        ))
        .is_input_error());
        assert!(AdmissionError::Encoding.is_input_error());
    }
}
