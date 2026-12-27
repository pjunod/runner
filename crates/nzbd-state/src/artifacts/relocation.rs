use super::*;
use sha2::{Digest, Sha256};
use std::io::{Read, Seek};

#[derive(Serialize, Deserialize)]
pub(super) struct Relocation {
    pub(super) source: Artifact,
    pub(super) destination: PathBuf,
    #[serde(default)]
    pub(super) requested_destination: Option<PathBuf>,
    pub(super) destination_root: Identity,
    pub(super) scratch: Option<Artifact>,
    #[serde(default)]
    pub(super) registry: bool, // legacy journals only
    #[serde(default)]
    pub(super) publication: Option<super::publication::PublishedDirectory>,
    #[serde(default)]
    pub(super) publication_key: Option<String>,
    #[serde(default)]
    pub(super) cleanup_done: bool,
    #[serde(default)]
    pub(super) cleanup: CleanupSchedule,
    #[serde(default)]
    pub(super) defer_source_retirement: bool,
    /// When present, publish only this verified subset (per file, under the
    /// journaled `intent`); the rest of the source stays Runner's.
    #[serde(default)]
    pub(super) publication_files: Option<Vec<FileEntry>>,
    #[serde(default)]
    pub(super) file_outcomes: Vec<DeliveryFileOutcome>,
    #[serde(default)]
    pub(super) source_cleanup_removed: Vec<String>,
    #[serde(default)]
    pub(super) source_cleanup_current: Option<String>,
    /// Contract §2.5: the `relocation_intents` generation journaling this
    /// selected publication's per-file move. Set for every selected
    /// publication since M3; legacy journals have none.
    #[serde(default)]
    pub(super) intent: Option<String>,
    /// Contract §2.6: the destination root could not be created. The move
    /// has not started; this journal only carries the failure's retry ladder
    /// (visible with the artifact) until the same request succeeds.
    #[serde(default)]
    pub(super) root_pending: bool,
}

/// How long a missing directory must stay missing before a failed job's
/// generation is settled gone (`settle_vanished_failed_source`).
pub const VANISHED_CONFIRM_SECONDS: i64 = 600;
const VANISHED_REASON: &str = "missing from its verified root";

/// Timed re-verifications a blocked relocation cleanup gets before its
/// retained source is parked (`exit_blocked_relocation_cleanups`).
pub(super) const BLOCKED_CLEANUP_ROUNDS: u32 = 6;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct CleanupSchedule {
    #[serde(default)]
    state: CleanupState,
    #[serde(default)]
    attempts: u32,
    #[serde(default)]
    next_retry: i64,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    wake_revision: u64,
    #[serde(default)]
    retry_on_release: bool,
    /// When the cleanup last became `Blocked` (0: before 0.9.1).
    #[serde(default)]
    blocked_at: i64,
    /// How many timed re-verifications a blocked cleanup has had.
    #[serde(default)]
    blocked_rounds: u32,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum CleanupState {
    #[default]
    Pending,
    Running,
    Retry,
    Blocked,
    Succeeded,
}

/// A pre-publication source a failed job's disposition superseded, and
/// what became of it (`Inventory::retire_superseded_publication_sources`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SupersededSource {
    pub path: PathBuf,
    pub outcome: SupersededOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SupersededOutcome {
    /// Removed by closed scope.
    Retired,
    /// Parked where it is with the failed TTL (a Park disposition, or a
    /// blocked retirement): its retention deletion is its exit.
    Parked(String),
    /// Still on the relocation's cleanup ladder.
    Pending(String),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RelocationResult {
    pub operation_id: String,
    pub artifact_id: String,
    pub generation: String,
    pub published_path: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectedPublication {
    pub path: PathBuf,
    pub generation: String,
    pub files: Vec<super::DeliveryFile>,
}

#[cfg(test)]
thread_local! { pub(super) static FAULTS: std::cell::RefCell<std::collections::HashMap<&'static str, i32>> = Default::default(); }
#[cfg(test)]
thread_local! { pub(super) static FAIL_SOURCE_UNLINK_REFRESH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }
#[cfg(test)]
type RefreshHook = Box<dyn FnMut(&str)>;
#[cfg(test)]
thread_local! {
    pub(super) static COPY_CHUNK_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static CLEANUP_SETTLE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static DELIVERY_SETTLE_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static REFRESH_FILE_HOOK: std::cell::RefCell<Option<RefreshHook>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
type CopyGate = (
    Identity,
    std::sync::Arc<(std::sync::Barrier, std::sync::Barrier)>,
);
#[cfg(test)]
pub(super) static COPY_GATE: std::sync::Mutex<Vec<CopyGate>> = std::sync::Mutex::new(Vec::new());
#[cfg(feature = "test-support")]
static SHARED_TEST_FAULTS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(String, String), i32>>,
> = std::sync::LazyLock::new(Default::default);
#[cfg(feature = "test-support")]
pub struct RelocationTestFault {
    key: (String, String),
}
#[cfg(feature = "test-support")]
impl Drop for RelocationTestFault {
    fn drop(&mut self) {
        SHARED_TEST_FAULTS.lock().unwrap().remove(&self.key);
    }
}
#[cfg(feature = "test-support")]
impl Inventory {
    pub fn inject_relocation_test_fault(
        &self,
        job: u32,
        stage: &str,
        errno: i32,
    ) -> Result<RelocationTestFault> {
        if !matches!(
            stage,
            "copy_chunk"
                | "before_commit"
                | "after_first_rename"
                | "after_rename_before_journal"
                | "after_last_rename"
                | "after_manifest"
                | "after_delivery"
                | "move_file"
        ) {
            return Err(Error::Conflict(
                "unsupported relocation test boundary".into(),
            ));
        }
        let source = self.for_job(job)?.ok_or(Error::NotFound)?;
        let identity = source.identity.ok_or(Error::NotFound)?;
        let key = (serde_json::to_string(&identity)?, stage.into());
        SHARED_TEST_FAULTS
            .lock()
            .unwrap()
            .insert(key.clone(), errno);
        Ok(RelocationTestFault { key })
    }
}
pub(super) fn boundary(stage: &'static str, scope: Option<&Identity>) -> Result<()> {
    #[cfg(test)]
    if stage == "copy_chunk" {
        if let Some(hook) = COPY_CHUNK_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }
    #[cfg(feature = "test-support")]
    if let Some(identity) = scope {
        if let Some(errno) = SHARED_TEST_FAULTS
            .lock()
            .unwrap()
            .remove(&(serde_json::to_string(identity)?, stage.into()))
        {
            return Err(std::io::Error::from_raw_os_error(errno).into());
        }
    }

    #[cfg(test)]
    if let Some(code) = FAULTS.with(|f| f.borrow_mut().remove(stage)) {
        return Err(std::io::Error::from_raw_os_error(code).into());
    }
    #[cfg(test)]
    if matches!(
        stage,
        "copy_chunk" | "move_file" | "before_source_cleanup" | "refresh_file"
    ) {
        let gate = {
            let mut configured = COPY_GATE.lock().unwrap();
            configured
                .iter()
                .position(|(expected, _)| {
                    scope.is_some_and(|scope| {
                        if stage == "refresh_file" {
                            scope.same_object(expected)
                        } else {
                            scope == expected
                        }
                    })
                })
                .map(|index| configured.swap_remove(index).1)
        };
        if let Some(gate) = gate {
            gate.0.wait();
            gate.1.wait();
        }
    }
    let _ = stage;
    let _ = scope;
    Ok(())
}
pub(super) struct RelocationLease<'a> {
    pub(super) inventory: &'a Inventory,
    pub(super) id: String,
}
impl Drop for RelocationLease<'_> {
    fn drop(&mut self) {
        self.inventory
            .relocation_active
            .lock()
            .unwrap()
            .remove(&self.id);
    }
}
/// Committed deletions whose artifact row or relocation journal has not caught
/// up. The unary `+` keeps both subqueries on `operations_artifact`: the planner
/// otherwise takes `operations_kind` and parses every relocation ever made once
/// per deletion, under the database lock, for every root at startup.
pub(super) const DELETED_RECONCILIATION_QUERY: &str = "SELECT DISTINCT a.data,d.data FROM artifacts a
    JOIN operations d ON d.artifact=a.id
    WHERE d.state='succeeded' AND json_extract(d.data,'$.kind')='delete'
    AND (
        json_extract(json_extract(d.data,'$.request'),'$[4]')=json_extract(a.data,'$.generation')
        OR (json_array_length(json_extract(d.data,'$.request'))=4 AND EXISTS (
            SELECT 1 FROM operations proof WHERE proof.artifact=a.id
            AND proof.state IN ('running','review')
            AND COALESCE(json_extract(proof.data,'$.error'),'') NOT LIKE 'unsupported publication requires review:%'
            AND +json_extract(proof.data,'$.kind')='relocate'
            AND json_extract(proof.data,'$.created_at') < json_extract(d.data,'$.created_at')
            AND json_extract(json_extract(proof.data,'$.request'),'$.source.generation')=json_extract(a.data,'$.generation')
        ))
    )
    AND (a.state!='deleted' OR EXISTS (
        SELECT 1 FROM operations m WHERE m.artifact=a.id
        AND m.state NOT IN ('succeeded','cancelled')
        AND +json_extract(m.data,'$.kind')='relocate'
    ))";

impl Inventory {
    /// Metadata-only proof of a committed path transition in this storage
    /// inventory. Callers must match their storage instance to `installation`;
    /// this does not authorize filesystem reads, adoption, or deletion.
    pub fn has_succeeded_relocation(
        &self,
        source: &SourceGeneration,
        from: &Path,
        to: &Path,
    ) -> Result<bool> {
        let _guard = self.mutation_guard()?;
        let current = match self.get(&source.artifact) {
            Ok(current) => current,
            Err(Error::NotFound) => return Ok(false),
            Err(error) => return Err(error),
        };
        if !current.owned
            || current.generation != source.generation
            || current.path != to
            || matches!(current.state.as_str(), "deleted" | "source_gone")
        {
            return Ok(false);
        }
        let (Some(from), Some(to)) = (from.to_str(), to.to_str()) else {
            return Ok(false);
        };
        // Extract only the immutable scalar proof, never a publication manifest.
        // Legacy registry-only journals cannot prove owned relocation custody.
        Ok(self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state='succeeded'
             AND json_extract(data,'$.kind')='relocate'
             AND json_extract(json_extract(data,'$.request'),'$.source.id')=?1
             AND json_extract(json_extract(data,'$.request'),'$.source.generation')=?2
             AND json_extract(json_extract(data,'$.request'),'$.source.owned')=1
             AND json_extract(json_extract(data,'$.request'),'$.source.path')=?3
             AND json_extract(json_extract(data,'$.request'),'$.destination')=?4
             AND COALESCE(json_extract(json_extract(data,'$.request'),'$.registry'),0)=0)",
            params![source.artifact, source.generation, from, to],
            |row| row.get(0),
        )?)
    }

    pub(super) fn resume_post_relocation_checked(
        &self,
        job: u32,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        retire_sources: bool,
    ) -> Result<()> {
        checkpoint()?;
        let (artifact, key) = {
            let _guard = self.mutation_guard()?;
            let Some(source) = self.for_job(job)? else {
                return Ok(());
            };
            let mut pending = self.pending_relocations(&source.id)?;
            // A root-pending journal moved nothing; the retried move itself
            // supersedes it.
            pending.retain(|op| {
                serde_json::from_str::<Relocation>(&op.request)
                    .map(|movement| !movement.root_pending)
                    .unwrap_or(true)
            });
            if pending.is_empty() {
                return Ok(());
            }
            let deletion:bool=self.db.lock().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state IN ('queued','running','review','retry') AND json_extract(data,'$.kind')='delete')",[&source.id],|row|row.get(0))?;
            if deletion
                || !source.owned
                || pending.len() != 1
                || pending[0].state != "retry"
                || !self.recoverable_post_relocation(&source)?
                || source
                    .hold
                    .as_ref()
                    .is_some_and(|hold| hold != "review: interrupted move")
                || self.source_in_use(&SourceGeneration {
                    artifact: source.id.clone(),
                    generation: source.generation.clone(),
                })
            {
                return Err(Error::Conflict(
                    "resolve pending relocation or deletion before retrying post-processing".into(),
                ));
            }
            let mut operation = pending.into_iter().next().unwrap();
            checkpoint()?;
            operation.next_retry = 0;
            save_operation(&self.db.lock().unwrap(), &operation)?;
            (source.id, operation.id)
        };
        self.reconcile_relocations_filtered_checked(
            false,
            Some(&artifact),
            checkpoint,
            retire_sources,
        )?;
        checkpoint()?;
        let current = self.operation(&key)?;
        if current.state != "succeeded" {
            return Err(Error::Conflict(current.error.unwrap_or_else(|| {
                "the exact relocation is still pending; source retained".into()
            })));
        }
        Ok(())
    }
    pub(super) fn recoverable_post_relocation(&self, source: &Artifact) -> Result<bool> {
        let rows = {
            let db = self.db.lock().unwrap();
            let mut statement=db.prepare("SELECT data FROM operations WHERE artifact=?1 AND state='retry' AND json_extract(data,'$.kind')='relocate'")?;
            let rows = statement.query_map([&source.id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in rows {
            let op: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&op.request)?;
            if !movement.registry
                && movement.source.id == source.id
                && movement.source.generation == source.generation
                && movement.source.path == source.path
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Return the durable target of a successful selected-file publication
    /// for this job, if one has already committed. Used when finalization
    /// restarts after the publication journal completed but before History.
    pub fn selected_publication_for_job(&self, job: u32) -> Result<Option<PathBuf>> {
        let Some(artifact) = self.for_job(job)? else {
            return Ok(None);
        };
        let db = self.db.lock().unwrap();
        let mut statement = db.prepare(
            "SELECT data FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate' ORDER BY json_extract(data,'$.created_at') DESC",
        )?;
        let rows = statement.query_map([&artifact.id], |row| row.get::<_, String>(0))?;
        for raw in rows {
            let raw = raw?;
            let operation: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&operation.request)?;
            if movement.publication_files.is_some() && movement.destination == artifact.path {
                return Ok(Some(artifact.path));
            }
        }
        Ok(None)
    }

    /// Return the immutable selected-file snapshot only when it belongs to
    /// this exact private processing source generation. Cluster Post workers
    /// use this to seal payloads after the source directory has been moved.
    pub fn selected_publication_for_source(
        &self,
        job: u32,
        source_path: &Path,
    ) -> Result<Option<SelectedPublication>> {
        let Some(artifact) = self.for_job(job)? else {
            return Ok(None);
        };
        self.selected_publication_for_generation(
            &SourceGeneration {
                artifact: artifact.id,
                generation: artifact.generation,
            },
            source_path,
        )
    }

    pub fn selected_publication_for_generation(
        &self,
        source: &SourceGeneration,
        source_path: &Path,
    ) -> Result<Option<SelectedPublication>> {
        let artifact = self.get(&source.artifact)?;
        if artifact.generation != source.generation {
            return Err(Error::Conflict(
                "selected publication source generation changed".into(),
            ));
        }
        let raw_operations = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT data FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate' ORDER BY json_extract(data,'$.created_at') DESC",
            )?;
            let rows = statement.query_map([&artifact.id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raw_operations {
            let operation: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&operation.request)?;
            if movement.publication_files.is_none()
                || movement.destination != artifact.path
                || movement.source.path != source_path
                || movement.source.generation != artifact.generation
            {
                continue;
            }
            let files = match (&movement.intent, movement.publication_key.as_deref()) {
                (Some(generation), _) => self.intent_delivery_files(generation)?,
                (None, Some(publication_key)) => {
                    self.selected_publication_file_digests(publication_key)?
                }
                (None, None) => {
                    return Err(Error::Conflict(
                        "selected publication has no operation key".into(),
                    ))
                }
            };
            return Ok(Some(SelectedPublication {
                path: artifact.path,
                generation: artifact.generation,
                files,
            }));
        }
        Ok(None)
    }

    pub(super) fn deferred_retirement_ready(&self, relocation_id: &str) -> Result<Option<bool>> {
        let Ok(op) = self.operation(relocation_id) else {
            return Ok(None);
        };
        if op.kind != "relocate" {
            return Ok(None);
        }
        let movement: Relocation = serde_json::from_str(&op.request)?;
        if !movement.defer_source_retirement {
            return Ok(None);
        }
        let ready = self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2)",
            params![movement.source.id, movement.source.generation],
            |row| row.get(0),
        )?;
        Ok(Some(
            ready
                || self.cluster_retirement_accepted(
                    &movement.source.id,
                    &movement.source.generation,
                )?,
        ))
    }

    /// Called inside the transaction transferring authority to deletion.
    /// Scratch has its own inventory identity and remains available for review.
    pub(super) fn cancel_relocations(
        db: &Connection,
        artifact: &str,
        generation: &str,
        reason: &str,
    ) -> Result<()> {
        Self::cancel_relocations_snapshot(db, artifact, generation, reason, None)
    }
    fn cancel_relocations_snapshot(
        db: &Connection,
        artifact: &str,
        generation: &str,
        reason: &str,
        snapshot: Option<&StartupReconciliation>,
    ) -> Result<()> {
        let raws = {
            let mut stmt = db.prepare("SELECT data FROM operations WHERE artifact=?1 AND state NOT IN ('succeeded','cancelled') AND json_extract(data,'$.kind')='relocate' AND json_extract(json_extract(data,'$.request'),'$.source.generation')=?2")?;
            let rows = stmt.query_map([artifact, generation], |r| r.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raws {
            let mut op: Operation = serde_json::from_str(&raw)?;
            if let Some(snapshot) = snapshot {
                if !snapshot.contains_operation(&op)? {
                    continue;
                }
            }
            op.state = "cancelled".into();
            op.error = Some(reason.into());
            save_operation(db, &op)?;
            event(db, artifact, "relocation_cancelled", &op.id)?;
        }
        Ok(())
    }

    /// A successful delete is terminal for its generation. Older reconcilers
    /// could overwrite its tombstone with a stale move's review state. Restore
    /// the journal's result before interpreting any unfinished operations;
    /// never inspect or delete the bytes now occupying the old pathname.
    pub(super) fn reconcile_deleted_artifacts_snapshot(
        &self,
        snapshot: Option<&StartupReconciliation>,
    ) -> Result<()> {
        let _guard = self.mutation_guard()?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        let raws = {
            // For legacy journals require a still-uncommitted move that names
            // this generation and predates even the deletion REQUEST. This is
            // stricter than comparing with success time (old operations do not
            // store that timestamp). Equal-second ordering is left for review.
            // A permanently unsupported move never executed publication;
            // changing it from retry to review must not turn it into legacy
            // generation evidence for an unrelated four-field delete journal.
            let mut stmt = tx.prepare(DELETED_RECONCILIATION_QUERY)?;
            let rows =
                stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut seen = std::collections::HashSet::new();
        for (raw, deletion_raw) in raws {
            let mut a: Artifact = serde_json::from_str(&raw)?;
            let deletion: Operation = serde_json::from_str(&deletion_raw)?;
            if let Some(snapshot) = snapshot {
                if !snapshot.allows_artifact_db(&tx, &a)?
                    || !snapshot.contains_operation(&deletion)?
                {
                    continue;
                }
            }
            if !seen.insert(a.id.clone()) {
                continue;
            }
            Self::cancel_relocations_snapshot(
                &tx,
                &a.id,
                &a.generation,
                "source deletion already committed",
                snapshot,
            )?;
            if a.state != "deleted" {
                a.state = "deleted".into();
                a.hold = None;
                a.error = None;
                a.updated_at = now();
                a.revision += 1;
                save_artifact(&tx, &a)?;
                event(
                    &tx,
                    &a.id,
                    "deletion_reconciled",
                    "restored committed deletion",
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Revisions may advance during PP/review, but an operation only owns its
    /// original generation and location while that generation remains live.
    /// Both commit and error handling must obey the same authority check.
    pub(super) fn relocation_source(
        &self,
        op: &Operation,
        movement: &Relocation,
    ) -> Result<Option<Artifact>> {
        let persisted = self.operation(&op.id)?;
        let current = self.get(&op.artifact)?;
        let source = &movement.source;
        let same_identity = match (&current.identity, &source.identity) {
            (Some(a), Some(b)) => a.same_object(b),
            _ => false,
        };
        Ok(
            (matches!(persisted.state.as_str(), "running" | "review" | "retry")
                && matches!(
                    current.state.as_str(),
                    "active" | "transitioning" | "retained"
                )
                && current.id == source.id
                && current.generation == source.generation
                && current.path == source.path
                && current.root == source.root
                && current.owned == source.owned
                && same_identity)
                .then_some(current),
        )
    }

    fn cancel_obsolete_relocation(&self, op: &mut Operation) -> Result<()> {
        // A concurrent deletion may have already cancelled this operation.
        // Keep its recorded reason instead of overwriting that transition.
        let saved = self.operation(&op.id)?;
        if matches!(saved.state.as_str(), "succeeded" | "cancelled") {
            *op = saved;
            return Ok(());
        }
        op.state = "cancelled".into();
        op.error = Some("relocation no longer owns the source generation".into());
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_operation(&tx, op)?;
        event(&tx, &op.artifact, "relocation_cancelled", &op.id)?;
        tx.commit()?;
        Ok(())
    }

    fn save_relocation_progress(&self, op: &Operation, movement: &Relocation) -> Result<()> {
        let _guard = self.mutation_guard()?;
        self.relocation_source(op, movement)?
            .ok_or_else(|| Error::Conflict("relocation authority revoked".into()))?;
        save_operation(&self.db.lock().unwrap(), op)
    }

    /// Journal before moving. A cross-volume move publishes a verified copy,
    /// then retires only the exact source entries captured by this operation.
    pub fn relocate(&self, job: u32, destination: &Path) -> Result<RelocationResult> {
        self.relocate_checked(job, destination, &|| Ok(()))
    }
    pub fn relocate_checked(
        &self,
        job: u32,
        destination: &Path,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<RelocationResult> {
        self.relocate_checked_mode(job, destination, checkpoint, false)
    }

    /// Publish a completed generation while retaining Runner's source until a
    /// durable Delivery manifest has been recorded by the caller.
    pub fn relocate_for_delivery_checked(
        &self,
        job: u32,
        destination: &Path,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<RelocationResult> {
        self.relocate_checked_mode(job, destination, checkpoint, true)
    }

    /// Publish only a verified selected manifest. What is left of the source
    /// (unselected siblings) retires once the durable Delivery record exists.
    pub fn publish_selected_for_delivery_checked(
        &self,
        job: u32,
        destination: &Path,
        selected_files: Vec<FileEntry>,
        file_outcomes: Vec<DeliveryFileOutcome>,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<RelocationResult> {
        self.publish_selected_with_transfer(
            job,
            destination,
            selected_files,
            file_outcomes,
            None,
            true,
            checkpoint,
        )
    }

    /// Publish selected verified payload for ordinary new Runner work. The
    /// relocation journal owns source retirement, so no Curator receipt is
    /// required to finish this publication safely.
    pub fn publish_selected_checked(
        &self,
        job: u32,
        destination: &Path,
        selected_files: Vec<FileEntry>,
        file_outcomes: Vec<DeliveryFileOutcome>,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<RelocationResult> {
        self.publish_selected_with_transfer(
            job,
            destination,
            selected_files,
            file_outcomes,
            None,
            false,
            checkpoint,
        )
    }

    /// Contract §2.5: publish the selected files one by one under a journaled
    /// intent, manifest last. `transfer` (curator's token) is written into
    /// `.runner-manifest.json`; `defer_source_retirement` keeps the rest of
    /// the source until the delivery row exists.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_selected_with_transfer(
        &self,
        job: u32,
        destination: &Path,
        selected_files: Vec<FileEntry>,
        file_outcomes: Vec<DeliveryFileOutcome>,
        transfer: Option<&str>,
        defer_source_retirement: bool,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<RelocationResult> {
        self.relocate_selected_checked_mode(
            job,
            destination,
            checkpoint,
            selected_files,
            file_outcomes,
            defer_source_retirement,
            transfer,
        )
    }

    fn relocate_checked_mode(
        &self,
        job: u32,
        destination: &Path,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        defer_source_retirement: bool,
    ) -> Result<RelocationResult> {
        self.relocate_checked_mode_inner(
            job,
            destination,
            checkpoint,
            defer_source_retirement,
            None,
            Vec::new(),
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn relocate_selected_checked_mode(
        &self,
        job: u32,
        destination: &Path,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        selected_files: Vec<FileEntry>,
        file_outcomes: Vec<DeliveryFileOutcome>,
        defer_source_retirement: bool,
        transfer: Option<&str>,
    ) -> Result<RelocationResult> {
        if selected_files.is_empty() || selected_files.iter().any(|entry| entry.identity.directory)
        {
            return Err(Error::Conflict(
                "selected publication has no payload files".into(),
            ));
        }
        self.relocate_checked_mode_inner(
            job,
            destination,
            checkpoint,
            defer_source_retirement,
            Some(selected_files),
            file_outcomes,
            transfer,
        )
    }

    /// Populate the operation-owned private tree. Existing files are accepted
    /// only after matching the immutable source generation byte-for-byte, so an
    /// interrupted copy can resume without treating a partial tree as complete.
    fn populate_relocation_scratch(
        &self,
        source: &Artifact,
        scratch: &mut Artifact,
        copy_files: &[FileEntry],
        checkpoint: &dyn Fn() -> std::io::Result<()>,
    ) -> Result<()> {
        let source_root = self.verify(source)?;
        self.verify_root(scratch)?;
        let scratch_root = fs::open_dir(&scratch.path)?;
        let observed_root = fs::identity_for_file(&scratch_root)?;
        if !scratch
            .identity
            .as_ref()
            .is_some_and(|identity| identity.same_object(&observed_root))
        {
            return Err(Error::Conflict("relocation scratch root changed".into()));
        }
        let mut directories = std::collections::BTreeSet::new();
        let mut copy_digests = std::collections::BTreeMap::new();
        for entry in copy_files {
            if !source.files.iter().any(|known| known == entry) {
                return Err(Error::Conflict("relocation source manifest changed".into()));
            }
            let mut parent = Path::new(&entry.path).parent();
            while let Some(path) = parent {
                if path.as_os_str().is_empty() {
                    break;
                }
                directories.insert(path.to_path_buf());
                parent = path.parent();
            }
        }
        for directory in &directories {
            checkpoint()?;
            crate::fileops::parents(&scratch.path, directory)?;
            fs::open_relative(
                &scratch_root,
                directory.to_str().ok_or_else(|| {
                    Error::Conflict("relocation scratch directory is not UTF-8".into())
                })?,
            )?;
        }
        for entry in copy_files.iter().filter(|entry| !entry.identity.directory) {
            checkpoint()?;
            let source_file = fs::open_relative(&source_root, &entry.path)?;
            if fs::identity_for_file(&source_file)? != entry.identity {
                return Err(Error::Conflict("source changed during relocation".into()));
            }
            let target_file = match fs::open_relative(&scratch_root, &entry.path) {
                Ok(file) => Some(file),
                Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            if let Some(target_file) = target_file {
                let target_identity = fs::identity_for_file(&target_file)?;
                if target_identity.directory {
                    return Err(Error::Conflict(
                        "relocation scratch file became a directory".into(),
                    ));
                }
                let digest = |file: &File| -> Result<Vec<u8>> {
                    let mut file = file.try_clone()?;
                    file.rewind()?;
                    let mut hasher = Sha256::new();
                    let mut buffer = [0u8; 64 * 1024];
                    loop {
                        checkpoint()?;
                        let count = file.read(&mut buffer)?;
                        crate::fileops::payload_read(count);
                        if count == 0 {
                            break;
                        }
                        hasher.update(&buffer[..count]);
                    }
                    Ok(hasher.finalize().to_vec())
                };
                let source_hash = digest(&source_file)?;
                let target_hash = digest(&target_file)?;
                let equal = target_identity.bytes == entry.identity.bytes
                    && source_hash == target_hash
                    && fs::identity_for_file(&source_file)? == entry.identity
                    && fs::identity_for_file(&target_file)? == target_identity;
                if equal {
                    target_file.sync_all()?;
                    // Replay may retain the conservative double validation;
                    // the fresh path below never rereads its source.
                    copy_digests.insert(
                        entry.path.clone(),
                        target_hash
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect::<String>(),
                    );
                    continue;
                }
                // The final pathname is never replaced based on a path-only
                // observation. It may be unrelated or externally modified;
                // leave it in place and require review.
                return Err(Error::Conflict(
                    "completed relocation scratch file differs from source".into(),
                ));
            }
            let mut input = fs::open_relative(&source_root, &entry.path)?;
            let relative = Path::new(&entry.path);
            let parent = relative
                .parent()
                .filter(|path| !path.as_os_str().is_empty());
            let target_parent = match parent {
                Some(parent) => fs::open_relative(
                    &scratch_root,
                    parent.to_str().ok_or_else(|| {
                        Error::Conflict("relocation scratch parent is not UTF-8".into())
                    })?,
                )?,
                None => scratch_root.try_clone()?,
            };
            let temp_suffix = Sha256::digest(format!("{}\n{}", scratch.id, entry.path).as_bytes())
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
            let temp_name = format!(".runner-copy-{temp_suffix}");
            let temp_path = Path::new(&temp_name);
            if let Ok(temp_file) = fs::open_relative(&scratch_root, &temp_name) {
                let temp_identity = fs::identity_for_file(&temp_file)?;
                if temp_identity.directory {
                    return Err(Error::Conflict(
                        "relocation temporary copy became a directory".into(),
                    ));
                }
                let temp_entry = fs::manifest(&scratch_root, 100_000)?
                    .into_iter()
                    .find(|observed| observed.path == temp_name)
                    .ok_or_else(|| Error::Conflict("temporary copy disappeared".into()))?;
                checkpoint()?;
                fs::remove_entry(&scratch_root, &temp_entry)?;
            }
            checkpoint()?;
            let mut output = fs::create_file_exclusive_at(&scratch_root, temp_path)?;
            let created_identity = fs::identity_for_file(&output)?;
            let mut bytes = 0u64;
            let mut source_digest = Sha256::new();
            let mut buffer = [0u8; 65_536];
            loop {
                checkpoint()?;
                let count = input.read(&mut buffer)?;
                crate::fileops::payload_read(count);
                if count == 0 {
                    break;
                }
                checkpoint()?;
                output.write_all(&buffer[..count])?;
                source_digest.update(&buffer[..count]);
                boundary("copy_chunk", source.identity.as_ref())?;
                bytes += count as u64;
            }
            output.sync_all()?;
            drop(output);
            // create_file_exclusive_at intentionally returns a write-only
            // descriptor. Reopen the private temporary file read-only before
            // verifying its bytes, and bind that read to the object just
            // written so an intervening replacement cannot be adopted.
            let output = fs::open_relative(&scratch_root, &temp_name)?;
            let reopened_identity = fs::identity_for_file(&output)?;
            if !created_identity.same_object(&reopened_identity)
                || bytes != entry.identity.bytes
                || fs::identity_for_file(&input)? != entry.identity
                || fs::identity_for_file(&output)? != reopened_identity
            {
                return Err(Error::Conflict(
                    "relocation copy verification failed".into(),
                ));
            }
            drop(output);
            checkpoint()?;
            fs::rename_exclusive(&scratch.path.join(&temp_name), &scratch.path.join(relative))?;
            fs::sync_directory(&target_parent)?;
            copy_digests.insert(
                entry.path.clone(),
                format!("{:x}", source_digest.finalize()),
            );
        }
        for directory in directories.iter().rev() {
            let relative = directory.to_str().ok_or_else(|| {
                Error::Conflict("selected publication directory is not UTF-8".into())
            })?;
            fs::sync_directory(&fs::open_relative(&scratch_root, relative)?)?;
        }
        fs::sync_directory(&scratch_root)?;
        scratch.files = fs::manifest(&scratch_root, 100_000)?;
        for file in &mut scratch.files {
            file.digest = copy_digests.remove(&file.path);
        }
        let mut expected_paths: std::collections::BTreeSet<String> = copy_files
            .iter()
            .filter(|entry| !entry.identity.directory)
            .map(|entry| entry.path.clone())
            .collect();
        for entry in copy_files.iter().filter(|entry| !entry.identity.directory) {
            let mut parent = Path::new(&entry.path).parent();
            while let Some(path) = parent {
                if path.as_os_str().is_empty() {
                    break;
                }
                expected_paths.insert(path.to_string_lossy().into_owned());
                parent = path.parent();
            }
        }
        let actual_paths: std::collections::BTreeSet<_> = scratch
            .files
            .iter()
            .map(|entry| entry.path.clone())
            .collect();
        if actual_paths != expected_paths {
            return Err(Error::Conflict(
                "selected publication tree differs from durable selection".into(),
            ));
        }
        Ok(())
    }

    /// Record a destination root that could not be created as a `relocate`
    /// operation in `retry` (or `review` for an unsupported error) with the
    /// ladder and the error, and note it on the source artifact.
    #[allow(clippy::too_many_arguments)]
    fn journal_root_failure(
        &self,
        key: &str,
        source: &Artifact,
        destination: &Path,
        defer_source_retirement: bool,
        publication_files: &Option<Vec<FileEntry>>,
        file_outcomes: &[DeliveryFileOutcome],
        prior_attempts: u32,
        error: &std::io::Error,
    ) -> Result<()> {
        let unsupported = matches!(
            error.raw_os_error(),
            Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)
        );
        let attempts = prior_attempts.saturating_add(1);
        let movement = Relocation {
            source: source.clone(),
            destination: destination.into(),
            requested_destination: Some(destination.into()),
            // Never read for a root-pending journal: the root does not exist.
            destination_root: source.root_identity.clone(),
            scratch: None,
            registry: false,
            publication: None,
            publication_key: None,
            cleanup_done: false,
            cleanup: CleanupSchedule::default(),
            defer_source_retirement,
            publication_files: publication_files.clone(),
            file_outcomes: file_outcomes.to_vec(),
            source_cleanup_removed: Vec::new(),
            source_cleanup_current: None,
            intent: None,
            root_pending: true,
        };
        let message = format!(
            "destination root {} could not be created: {error}",
            destination.parent().unwrap_or(destination).display()
        );
        let op = Operation {
            id: key.into(),
            artifact: source.id.clone(),
            kind: "relocate".into(),
            state: if unsupported { "review" } else { "retry" }.into(),
            request: serde_json::to_string(&movement)?,
            created_at: now(),
            not_before: 0,
            attempts,
            next_retry: if unsupported {
                0
            } else {
                now().saturating_add(retry_delay(attempts))
            },
            error: Some(message.clone()),
        };
        let _guard = self.mutation_guard()?;
        let mut current = self.get(&source.id)?;
        current.error = Some(message);
        current.updated_at = now();
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_operation(&tx, &op)?;
        save_artifact(&tx, &current)?;
        event(&tx, &source.id, "relocation_root_unavailable", key)?;
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn relocate_checked_mode_inner(
        &self,
        job: u32,
        destination: &Path,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        defer_source_retirement: bool,
        publication_files: Option<Vec<FileEntry>>,
        file_outcomes: Vec<DeliveryFileOutcome>,
        transfer: Option<&str>,
    ) -> Result<RelocationResult> {
        // An explicit same-attempt publication retry may bypass its old I/O
        // deadline. Verify the immutable request before admitting that replay.
        {
            let _guard = self.mutation_guard()?;
            if let Some(source) = self.for_job(job)? {
                let raws = {
                    let db = self.db.lock().unwrap();
                    let mut statement = db.prepare("SELECT data FROM operations WHERE artifact=?1 AND state='retry' AND json_extract(data,'$.kind')='relocate'")?;
                    let rows = statement.query_map([&source.id], |row| row.get::<_, String>(0))?;
                    rows.collect::<std::result::Result<Vec<_>, _>>()?
                };
                for raw in raws {
                    let mut operation: Operation = serde_json::from_str(&raw)?;
                    let movement: Relocation = serde_json::from_str(&operation.request)?;
                    if movement
                        .requested_destination
                        .as_deref()
                        .unwrap_or(&movement.destination)
                        == destination
                        && movement.defer_source_retirement == defer_source_retirement
                        && movement.publication_files == publication_files
                        && movement.file_outcomes == file_outcomes
                        && self.relocation_source(&operation, &movement)?.is_some()
                    {
                        operation.next_retry = 0;
                        save_operation(&self.db.lock().unwrap(), &operation)?;
                    }
                }
            }
        }
        let requested_artifact = self.for_job(job)?.map(|source| source.id);
        self.reconcile_relocations_filtered(true, requested_artifact.as_deref())?;
        checkpoint()?;
        let mut source = self.for_job(job)?.ok_or(Error::NotFound)?;
        if publication_files.is_some() {
            if let Some(unwound) = self.unwound_intent(&source.id, &source.generation)? {
                // Contract §2.5: reconciliation unwound this generation's
                // move because the source was no longer complete. That is an
                // I/O failure of runner's own storage (`failed/io`, parked).
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "publication unwound: {}",
                        unwound.evidence.unwrap_or_default()
                    ),
                )));
            }
        }
        let baseline = source.clone();
        let mut lease = self
            .reserve_processing_mutation(std::slice::from_ref(&source))?
            .ok_or_else(|| Error::Conflict("source namespace custody has not quiesced".into()))?;
        self.invalidate_writer_naming(job);
        // A committed generation is stable even when its physical path differs
        // from the caller's ordinary destination. Revalidate before reuse.
        let completed = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare("SELECT data FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate'")?;
            let rows = statement.query_map([&source.id], |r| r.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in completed {
            let op: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&op.request)?;
            if movement
                .requested_destination
                .as_deref()
                .unwrap_or(&movement.destination)
                == destination
                && movement.destination == source.path
                && movement.defer_source_retirement == defer_source_retirement
                && movement.publication_files == publication_files
                && movement.file_outcomes == file_outcomes
            {
                let dir = self.verify(&source)?;
                if fs::manifest(&dir, 100_000)? != source.files {
                    return Err(Error::Conflict("committed generation changed".into()));
                }
                return Ok(RelocationResult {
                    operation_id: op.id,
                    artifact_id: source.id,
                    generation: source.generation,
                    published_path: source.path,
                });
            }
        }
        if source.path == destination {
            if publication_files.is_some() {
                return Err(Error::Conflict(
                    "selected publication requires a unique target".into(),
                ));
            }
            self.verify(&source)?;
            return Ok(RelocationResult {
                operation_id: format!("move-{}-{}", source.id, source.generation),
                artifact_id: source.id,
                generation: source.generation,
                published_path: source.path,
            });
        }
        // A previous attempt of this same request that could not create its
        // destination root is superseded by this one, which inherits its
        // attempt count so the ladder keeps climbing.
        let root_key = format!(
            "move-root-{}-{}-{:x}",
            source.id,
            source.generation,
            Sha256::digest(destination.as_os_str().as_encoded_bytes())
        );
        let prior_root_attempts = match self.operation(&root_key) {
            Ok(mut prior) if !matches!(prior.state.as_str(), "succeeded" | "cancelled") => {
                let attempts = prior.attempts;
                prior.state = "cancelled".into();
                prior.error = Some("superseded by a retry of the same move".into());
                let _guard = self.mutation_guard()?;
                let mut current = self.get(&source.id)?;
                let mut db = self.db.lock().unwrap();
                let tx = db.transaction()?;
                save_operation(&tx, &prior)?;
                if current
                    .error
                    .as_deref()
                    .is_some_and(|error| error.starts_with("destination root "))
                {
                    current.error = None;
                    save_artifact(&tx, &current)?;
                }
                tx.commit()?;
                drop(db);
                source.error = current.error;
                attempts
            }
            Ok(prior) => prior.attempts,
            Err(Error::NotFound) => 0,
            Err(error) => return Err(error),
        };
        // The exact-generation namespace lease serializes claims. Revisions are not generations:
        // a review outcome cannot authorize a fresh scratch copy.
        let unresolved: i64 = self.db.lock().unwrap().query_row(
            "SELECT COUNT(*) FROM operations WHERE artifact=?1 AND state NOT IN ('succeeded','cancelled') AND json_extract(data,'$.kind')='relocate'",
            [&source.id], |row| row.get(0))?;
        if unresolved > 0 {
            return Err(Error::Conflict(format!(
                "{unresolved} unresolved relocation attempts require reconciliation"
            )));
        }
        if source.state != "active" || source.hold.as_deref().is_some_and(|h| h != "review") {
            return Err(Error::Conflict(
                "payload is not quiescent for relocation".into(),
            ));
        }
        let dir = self.verify(&source)?;
        source.files = fs::manifest(&dir, 100_000)?;
        if let Some(selected) = &publication_files {
            if selected
                .iter()
                .any(|entry| !source.files.iter().any(|observed| observed == entry))
            {
                return Err(Error::Conflict(
                    "selected publication source identity changed".into(),
                ));
            }
        }
        fs::absolute(destination)?;
        let root = destination
            .parent()
            .ok_or_else(|| Error::Conflict("missing destination root".into()))?;
        if let Err(error) = std::fs::create_dir_all(root) {
            // Contract §2.6: root creation is the move's first filesystem
            // step, so its failure is journaled like any later one — on the
            // operation's own retry ladder, visible with the artifact —
            // instead of vanishing before an operation exists.
            self.journal_root_failure(
                &root_key,
                &source,
                destination,
                defer_source_retirement,
                &publication_files,
                &file_outcomes,
                prior_root_attempts,
                &error,
            )?;
            return Err(error.into());
        }
        let root_dir = fs::open_dir(root)?;
        if destination.try_exists()? {
            return Err(Error::Conflict("move destination already exists".into()));
        }
        let key = format!(
            "move-{}-{}-{}-{:x}",
            source.id,
            source.generation,
            source.revision,
            Sha256::digest(destination.as_os_str().as_encoded_bytes())
        );
        let mut relocation = Relocation {
            source: source.clone(),
            destination: destination.into(),
            requested_destination: Some(destination.into()),
            destination_root: fs::identity_for_file(&root_dir)?,
            scratch: None,
            registry: false,
            publication: None,
            publication_key: None,
            cleanup_done: false,
            cleanup: CleanupSchedule::default(),
            defer_source_retirement,
            publication_files: publication_files.clone(),
            file_outcomes,
            source_cleanup_removed: Vec::new(),
            source_cleanup_current: None,
            intent: None,
            root_pending: false,
        };
        // Contract §2.5: a selected publication moves file by file under a
        // journaled intent, inserted with the operation, before any rename.
        // Review #283-5: a cross-volume move's capacity reservation is held
        // until the move returns, not dropped once granted.
        let mut _capacity = None;
        let intent = match &publication_files {
            Some(selected) => {
                let intent = self.new_relocation_intent(
                    &key,
                    &source,
                    selected,
                    &relocation.file_outcomes,
                    destination,
                    &relocation.destination_root,
                    transfer,
                )?;
                relocation.intent = Some(intent.generation.clone());
                if intent.cross_volume {
                    let bytes = intent.files.iter().map(|file| file.bytes).sum();
                    _capacity = Some(crate::capacity::reserve(root, bytes)?);
                }
                Some(intent)
            }
            None => None,
        };
        let mut op = Operation {
            id: key.clone(),
            artifact: source.id.clone(),
            kind: "relocate".into(),
            state: "running".into(),
            request: serde_json::to_string(&relocation)?,
            created_at: now(),
            not_before: 0,
            attempts: 1,
            next_retry: 0,
            error: None,
        };
        self.relocation_active.lock().unwrap().insert(key.clone());
        let _flight = RelocationLease {
            inventory: self,
            id: key.clone(),
        };
        source.state = "transitioning".into();
        source.revision += 1;
        {
            let _coordinator = self.mutation_guard()?;
            let current = self.get(&baseline.id)?;
            if current.generation != baseline.generation
                || current.path != baseline.path
                || current.root != baseline.root
                || current.revision != baseline.revision
            {
                return Err(Error::Conflict(
                    "relocation source changed during payload capture".into(),
                ));
            }
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction()?;
            save_artifact(&tx, &source)?;
            save_operation(&tx, &op)?;
            if let Some(intent) = &intent {
                super::intents::insert_intent(&tx, intent)?;
            }
            tx.commit()?;
        }
        let result = (|| {
            let root = relocation.destination.parent().unwrap();
            let root_dir = fs::open_dir(root)?;
            let destination = relocation.destination.clone();
            boundary("before_move", source.identity.as_ref())?;
            checkpoint()?;
            if let Some(intent) = intent.clone() {
                // Only the selected files move; the processing directory,
                // now holding only unselected siblings, stays runner's.
                std::fs::create_dir(&destination)?;
                fs::sync_directory(&root_dir)?;
                self.finish_intent(intent, checkpoint, source.identity.as_ref())?;
                return Ok(());
            }
            let direct_key = format!("{key}-direct");
            let initial = {
                let mut guard = None;
                self.relocation_source(&op, &relocation)?
                    .ok_or_else(|| Error::Conflict("relocation authority revoked".into()))?;
                self.verify(&relocation.source)?;
                checkpoint()?;
                if defer_source_retirement
                    || source.identity.as_ref().is_some_and(|identity| {
                        identity.device != relocation.destination_root.device
                    })
                {
                    // A whole-directory delivery handoff leaves the complete
                    // processing source intact; so does a cross-volume move.
                    Err(Error::Io(std::io::Error::from(
                        std::io::ErrorKind::CrossesDevices,
                    )))
                } else {
                    self.publish_directory_unlocked_checked(
                        &mut guard,
                        &source.path,
                        &destination,
                        &source.id,
                        &direct_key,
                        checkpoint,
                    )
                }
            };
            match initial {
                Ok(published) => {
                    relocation.publication = Some(published);
                    relocation.publication_key = Some(direct_key);
                    op.request = serde_json::to_string(&relocation)?;
                    self.save_relocation_progress(&op, &relocation)?;
                }
                Err(Error::Io(e))
                    if e.kind() == std::io::ErrorKind::CrossesDevices
                        || e.raw_os_error() == Some(18) =>
                {
                    let bytes = publication_files
                        .as_ref()
                        .unwrap_or(&source.files)
                        .iter()
                        .filter(|entry| !entry.identity.directory)
                        .map(|entry| entry.identity.bytes)
                        .sum();
                    let _capacity = crate::capacity::reserve(root, bytes)?;
                    let scratch_path = root.join(format!(".runner-{key}"));
                    // An existing name is never authority, even after a crash.
                    std::fs::create_dir(&scratch_path)?;
                    fs::sync_directory(&root_dir)?;
                    let scratch_dir = fs::open_dir(&scratch_path)?;
                    let mut scratch = source.clone();
                    scratch.id = format!("scratch-{key}");
                    scratch.job = None;
                    scratch.generation = id(&self.db.lock().unwrap())?;
                    scratch.path = scratch_path.clone();
                    scratch.root = root.into();
                    scratch.root_identity = relocation.destination_root.clone();
                    scratch.identity = Some(fs::identity_for_file(&scratch_dir)?);
                    scratch.files.clear();
                    scratch.state = "active".into();
                    scratch.owned = true;
                    scratch.keep = true;
                    scratch.hold = Some("review: relocation staging".into());
                    self.sidecar(&scratch)?;
                    {
                        let coordinator = self.mutation_guard()?;
                        save_artifact(&self.db.lock().unwrap(), &scratch)?;
                        lease.extend_locked(&scratch, &coordinator)?;
                    }
                    relocation.scratch = Some(scratch.clone());
                    op.request = serde_json::to_string(&relocation)?;
                    self.save_relocation_progress(&op, &relocation)?;
                    let copy_files = publication_files.as_ref().unwrap_or(&source.files);
                    self.populate_relocation_scratch(
                        &source,
                        &mut scratch,
                        copy_files,
                        checkpoint,
                    )?;
                    relocation.scratch = Some(scratch.clone());
                    op.request = serde_json::to_string(&relocation)?;
                    {
                        let _coordinator = self.mutation_guard()?;
                        save_artifact(&self.db.lock().unwrap(), &scratch)?;
                    }
                    self.save_relocation_progress(&op, &relocation)?;
                    let copy_key = format!("{key}-copy");
                    let published = {
                        let mut guard = None;
                        self.relocation_source(&op, &relocation)?.ok_or_else(|| {
                            Error::Conflict("relocation authority revoked".into())
                        })?;
                        self.verify(&scratch)?;
                        checkpoint()?;
                        self.publish_directory_with_copy_digests_checked(
                            &mut guard,
                            &scratch_path,
                            &destination,
                            &source.id,
                            &copy_key,
                            checkpoint,
                            Some(&scratch.files),
                        )?
                    };
                    relocation.publication = Some(published);
                    relocation.publication_key = Some(copy_key);
                    op.request = serde_json::to_string(&relocation)?;
                    self.save_relocation_progress(&op, &relocation)?;
                }
                Err(e) => return Err(e),
            }
            boundary("before_commit", source.identity.as_ref())?;
            self.commit_relocation_mode(&mut op, &mut relocation, true)
        })();
        let result = match result {
            // Test support: the process "died" at an injected crash point;
            // the journal stays exactly as a crash would leave it.
            Err(error) if super::intents::take_injected_crash() => return Err(error),
            other => other,
        };
        // Validate the old location without the coordinator even on errors.
        let source_available = result.is_err() && self.verify(&relocation.source).is_ok();
        let guard = self.mutation_guard()?;
        if let Err(e) = result {
            if self.relocation_source(&op, &relocation)?.is_none() {
                self.cancel_obsolete_relocation(&mut op)?;
                return Err(e);
            }
            let unsupported = matches!(&e, Error::Io(error) if matches!(error.raw_os_error(), Some(libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP)));
            if matches!(e, Error::Io(_)) && !unsupported {
                let delay = retry_delay(op.attempts);
                op.state = "retry".into();
                op.next_retry = now().saturating_add(delay);
            } else {
                op.state = "review".into();
            }
            op.error = Some(if unsupported {
                format!("unsupported publication requires review: {e}")
            } else {
                e.to_string()
            });
            save_operation(&self.db.lock().unwrap(), &op)?;
            if let Some(scratch) = &relocation.scratch {
                let mut row = self.get(&scratch.id)?;
                row.state = "retained".into();
                save_artifact(&self.db.lock().unwrap(), &row)?;
            }
            // Keep the source identity at its known location when publication
            // did not happen, allowing PP to report retained files accurately.
            // An open per-file intent keeps the source `transitioning`: some
            // files may already be in the target, and only reconciliation
            // (finish or unwind) may hand it back.
            if source_available && intent.is_none() {
                let mut retained = self.get(&relocation.source.id)?;
                retained.state = "active".into();
                retained.error = Some(e.to_string());
                save_artifact(&self.db.lock().unwrap(), &retained)?;
            }
            return Err(e);
        }
        drop(guard);
        drop(lease);
        if !defer_source_retirement {
            if let Err(e) = self.retire_relocation_source(&op.id) {
                tracing::warn!(operation=%op.id, error=%e, "relocation committed; source retirement pending");
            }
        }
        let published = self.get(&source.id)?;
        Ok(RelocationResult {
            operation_id: op.id,
            artifact_id: published.id,
            generation: published.generation,
            published_path: published.path,
        })
    }
    fn commit_relocation_mode(
        &self,
        op: &mut Operation,
        movement: &mut Relocation,
        reserved: bool,
    ) -> Result<()> {
        self.relocation_source(op, movement)?.ok_or_else(|| {
            Error::Conflict("relocation no longer owns the source generation".into())
        })?;
        let root = movement.destination.parent().unwrap();
        let root_dir = fs::open_dir(root)?;
        if !movement
            .destination_root
            .same_object(&fs::identity_for_file(&root_dir)?)
        {
            return Err(Error::Conflict("move destination root changed".into()));
        }
        if movement.scratch.is_some() {
            let source = self.verify(&movement.source)?;
            if fs::manifest(&source, 100_000)? != movement.source.files {
                return Err(Error::Conflict(
                    "source changed before relocation commit".into(),
                ));
            }
        }
        boundary("registry_commit", None)?;
        let target = fs::open_dir(&movement.destination)?;
        let expected = movement.scratch.as_ref().unwrap_or(&movement.source);
        let observed = fs::identity_for_file(&target)?;
        let expected_identity = movement
            .publication
            .as_ref()
            .map(|p| &p.identity)
            .or(expected.identity.as_ref());
        if !expected_identity.is_some_and(|i| i.same_object(&observed)) {
            return Err(Error::Conflict("move publication identity changed".into()));
        }
        let files = fs::manifest(&target, 100_000)?;
        let expected_files = movement
            .publication
            .as_ref()
            .map(|p| &p.files)
            .unwrap_or(&expected.files);
        if &files != expected_files {
            return Err(Error::Conflict("move publication contents changed".into()));
        }
        // A verified hard-link publication changes ctime on the shared source
        // inode. Carry forward only that controlled transition: the original,
        // source, and published entries must remain the same object with the
        // same size/mtime, and the target must exactly match its durable
        // post-link publication snapshot. This lets the later source-delete
        // journal authorize the duplicate without weakening external-change
        // checks.
        let rebound_source_files = if movement
            .publication
            .as_ref()
            .is_some_and(|publication| publication.source_retained)
            && movement.scratch.is_none()
        {
            let source_root = fs::open_dir(&movement.source.path)?;
            let source_files = fs::manifest(&source_root, 100_000)?;
            if source_files.len() != movement.source.files.len()
                || source_files.len() != files.len()
            {
                return Err(Error::Conflict(
                    "hard-link source manifest changed during publication".into(),
                ));
            }
            for ((original, observed), published) in
                movement.source.files.iter().zip(&source_files).zip(&files)
            {
                if original.path != observed.path
                    || observed.path != published.path
                    || original.identity.directory != observed.identity.directory
                    || observed.identity.directory != published.identity.directory
                {
                    return Err(Error::Conflict(
                        "hard-link source manifest paths changed during publication".into(),
                    ));
                }
                if original.identity.directory {
                    // Directory entries in the link fallback are created
                    // privately under the target; they are intentionally not
                    // the same directory object as their source parents.
                    if !original.identity.same_object(&observed.identity) {
                        return Err(Error::Conflict(
                            "hard-link source directory changed during publication".into(),
                        ));
                    }
                } else if !original.identity.same_object(&observed.identity)
                    || original.identity.bytes != observed.identity.bytes
                    || original.identity.modified != observed.identity.modified
                    || observed.identity != published.identity
                {
                    return Err(Error::Conflict(format!(
                        "hard-link source file changed during publication: {}",
                        original.path
                    )));
                }
            }
            Some(source_files)
        } else {
            None
        };
        if let Some(files) = &rebound_source_files {
            movement.source.files = files.clone();
        }
        let target_identity = fs::identity_for_file(&target)?;
        let _commit = if reserved {
            Some(self.mutation_guard()?)
        } else {
            None
        };
        // Policy edits can advance while payload verification runs. Preserve
        // them and recheck that this journal still owns the exact namespace.
        let mut current = self.relocation_source(op, movement)?.ok_or_else(|| {
            Error::Conflict("relocation authority changed before registry commit".into())
        })?;
        if op.state == "retry" && current.hold.as_deref() == Some("review: interrupted move") {
            // Recover the exact operation-generated hold persisted by older
            // releases. Explicit user holds and Keep remain authoritative.
            current.hold = None;
        }
        current.path = movement.destination.clone();
        current.root = root.into();
        current.root_identity = movement.destination_root.clone();
        current.identity = Some(target_identity);
        current.files = files;
        current.state = "active".into();
        // An earlier attempt's failure (a full volume, a refused rename) is
        // history once the move commits; the row must not keep showing it.
        current.error = None;
        current.revision += 2;
        self.sidecar(&current)?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        if let Some(scratch) = &movement.scratch {
            let mut obsolete = scratch.clone();
            obsolete.state = "source_gone".into();
            obsolete.updated_at = now();
            save_artifact(&tx, &obsolete)?;
        }
        if movement.scratch.is_some()
            || movement
                .publication
                .as_ref()
                .is_some_and(|p| p.source_retained)
        {
            let mut old = movement.source.clone();
            old.id = format!("source-{}", op.id);
            old.job = None;
            old.state = "retained".into();
            // Verified, synced destination and custody commit authorize
            // retiring this duplicate source through the existing delete journal.
            old.hold = None;
            old.keep = false;
            old.retention_seconds = 0;
            old.deadline = None;
            self.sidecar(&old)?;
            save_artifact(&tx, &old)?;
            if old.owned
                && old.automatic_cleanup_eligible
                && !old.keep
                && old.hold.is_none()
                && !movement.defer_source_retirement
                && movement.publication_files.is_none()
            {
                // Publication and retirement admission share one transaction.
                save_operation(
                    &tx,
                    &Operation {
                        id: format!("retire-{}", op.id),
                        artifact: old.id.clone(),
                        kind: "delete".into(),
                        state: "queued".into(),
                        request: serde_json::to_string(&(
                            &old.id,
                            old.revision,
                            0u64,
                            false,
                            &old.generation,
                        ))?,
                        created_at: now(),
                        not_before: now(),
                        attempts: 0,
                        next_retry: 0,
                        error: None,
                    },
                )?;
            }
        }
        save_artifact(&tx, &current)?;
        op.state = "succeeded".into();
        op.error = None;
        op.request = serde_json::to_string(movement)?;
        save_operation(&tx, op)?;
        event(
            &tx,
            &current.id,
            "relocated",
            &current.path.to_string_lossy(),
        )?;
        tx.commit()?;
        Ok(())
    }
    /// Retry committed publication retirement after the actual processing
    /// attempt has released its generation custody. The journal's immutable
    /// source identity, rather than a reusable job ID, bounds this cleanup.
    pub fn retire_completed_relocations(&self, source: &SourceGeneration) -> Result<()> {
        {
            let _coordinator = self.mutation_guard()?;
            if self.source_in_use(source) {
                return Err(Error::Conflict(
                    "processing source workers have not quiesced".into(),
                ));
            }
        }
        self.invalidate_source_writer_naming(&source.artifact, &source.generation);
        let ids = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(operation_queries::COMPLETED_RELOCATIONS)?;
            let rows = statement.query_map(params![source.artifact, source.generation], |row| {
                row.get::<_, String>(0)
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        // No database or global mutation guard spans payload retirement.
        for id in ids {
            let operation = self.operation(&id)?;
            let movement: Relocation = serde_json::from_str(&operation.request)?;
            if operation.kind != "relocate"
                || operation.state != "succeeded"
                || movement.cleanup_done
                || movement.source.id != source.artifact
                || movement.source.generation != source.generation
            {
                continue;
            }
            if movement.cleanup.state == CleanupState::Retry && movement.cleanup.retry_on_release {
                let _guard = self.mutation_guard()?;
                let mut operation = self.operation(&id)?;
                let mut movement: Relocation = serde_json::from_str(&operation.request)?;
                if movement.cleanup.state == CleanupState::Retry
                    && movement.cleanup.retry_on_release
                {
                    movement.cleanup.state = CleanupState::Pending;
                    movement.cleanup.next_retry = 0;
                    movement.cleanup.retry_on_release = false;
                    operation.request = serde_json::to_string(&movement)?;
                    let mut db = self.db.lock().unwrap();
                    let tx = db.transaction()?;
                    save_operation(&tx, &operation)?;
                    tx.execute("INSERT INTO meta(key,value) VALUES(?1,'1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1", [format!("cleanup-wake:{id}")])?;
                    tx.execute("UPDATE deliveries SET cleanup_next_retry_at=0 WHERE artifact=?1 AND generation=?2 AND cleanup_status='retry'", params![source.artifact, source.generation])?;
                    tx.commit()?;
                }
            }
            self.retire_relocation_source(&id)?;
        }
        Ok(())
    }

    /// The durable failure a deferred publication move (source retained
    /// "until the delivery row exists") ended in instead of a delivery — a
    /// `publish` failure after the bytes were copied out — when its
    /// remainder may follow the failure's disposition: terminal emitted,
    /// salvage settled, no open intent, and neither the job, the move's
    /// source nor the current row keeps its failure.
    fn failed_publication_remainder(&self, movement: &Relocation) -> Result<Option<Artifact>> {
        if !movement.defer_source_retirement
            || movement.cleanup_done
            || movement.source.keep
            || movement.source.keep_on_failure
        {
            return Ok(None);
        }
        let Some(job) = movement.source.job else {
            return Ok(None);
        };
        let Some(terminal) = self.terminal(job)? else {
            return Ok(None);
        };
        if terminal.outcome != nzbd_types::TerminalOutcome::Failed
            || terminal.keep_on_failure
            || !terminal.emitted
            || terminal.salvage == SalvageState::Pending
            || self.open_intent_for_job(job)?
        {
            return Ok(None);
        }
        let current = match self.get(&movement.source.id) {
            Ok(current) => current,
            Err(Error::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        if current.keep
            || current.keep_on_failure
            || current.hold.is_some()
            || current.generation != movement.source.generation
            || current.path == movement.source.path
        {
            return Ok(None);
        }
        Ok(Some(current))
    }

    /// Closed scope (W4) for a failed publication's remainder is granted
    /// only by a **Delete** disposition: the published generation itself
    /// was deleted (`deleted`, by a succeeded delete operation of this
    /// artifact). A Park disposition keeps payload for recovery — PAR
    /// volumes, unextracted archives — so it never grants it
    /// (`park_superseded_publication_sources` parks the remainder instead).
    /// A merely terminal row (`source_gone`) is not proof of a deletion.
    pub(super) fn publication_superseded_by_failure(&self, movement: &Relocation) -> Result<bool> {
        let Some(current) = self.failed_publication_remainder(movement)? else {
            return Ok(false);
        };
        if current.state != "deleted" {
            return Ok(false);
        }
        Ok(self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='delete')",
            [&current.id],
            |row| row.get(0),
        )?)
    }

    /// The published generation was relocated onward from the move's
    /// destination by a committed relocation (a Park disposition).
    fn publication_relocated_onward(
        &self,
        movement: &Relocation,
        current: &Artifact,
    ) -> Result<bool> {
        if current.path == movement.destination || current.terminal() {
            return Ok(false);
        }
        let raws = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT data FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate'",
            )?;
            let rows = statement.query_map([&movement.source.id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raws {
            let op: Operation = serde_json::from_str(&raw)?;
            let Ok(onward) = serde_json::from_str::<Relocation>(&op.request) else {
                continue;
            };
            if onward.source.path == movement.destination && onward.destination == current.path {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The job's deferred publication moves that have not retired their
    /// source, oldest first.
    fn deferred_publication_moves(&self, job: u32) -> Result<Vec<(String, Relocation)>> {
        let raws = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT o.id FROM operations o JOIN artifacts a ON a.id=o.artifact WHERE a.job=?1 AND o.state='succeeded' AND json_extract(o.data,'$.kind')='relocate' ORDER BY o.rowid",
            )?;
            let rows = statement.query_map([job], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut moves = Vec::new();
        for key in raws {
            let movement: Relocation = serde_json::from_str(&self.operation(&key)?.request)?;
            if movement.defer_source_retirement && !movement.cleanup_done {
                moves.push((key, movement));
            }
        }
        Ok(moves)
    }

    /// Delete disposition: retire every pre-publication source of `job`
    /// that the deletion superseded (`publication_superseded_by_failure`),
    /// by closed scope on its relocation's own cleanup ladder. A retirement
    /// the cleanup blocks is parked in place with the failed TTL — its
    /// retention deletion re-snapshots the closed scope — so it never waits
    /// on a person.
    pub fn retire_superseded_publication_sources(&self, job: u32) -> Result<Vec<SupersededSource>> {
        let mut sources = Vec::new();
        for (key, movement) in self.deferred_publication_moves(job)? {
            if !self.publication_superseded_by_failure(&movement)? {
                continue;
            }
            let path = movement.source.path.clone();
            let attempt = self.retire_relocation_source(&key);
            let after: Relocation = serde_json::from_str(&self.operation(&key)?.request)?;
            let outcome = if after.cleanup_done {
                SupersededOutcome::Retired
            } else if after.cleanup.state == CleanupState::Blocked {
                let reason = after.cleanup.error.unwrap_or_default();
                self.park_publication_remainder(&key, &reason)?;
                SupersededOutcome::Parked(format!("retirement blocked ({reason})"))
            } else {
                SupersededOutcome::Pending(match attempt {
                    Err(error) => error.to_string(),
                    Ok(()) => after
                        .cleanup
                        .error
                        .unwrap_or_else(|| "source cleanup is pending".into()),
                })
            };
            sources.push(SupersededSource { path, outcome });
        }
        Ok(sources)
    }

    /// Park disposition: the published generation was parked onward, and the
    /// pre-publication remainder (PAR volumes, archives, anything the
    /// publication did not take) is parked where it is with the failed TTL,
    /// under Runner's custody, instead of retiring by closed scope. Its
    /// retention TTL is its exit; nothing is deleted now.
    pub fn park_superseded_publication_sources(&self, job: u32) -> Result<Vec<SupersededSource>> {
        let mut sources = Vec::new();
        for (key, movement) in self.deferred_publication_moves(job)? {
            let Some(current) = self.failed_publication_remainder(&movement)? else {
                continue;
            };
            if !self.publication_relocated_onward(&movement, &current)? {
                continue;
            }
            let path = movement.source.path.clone();
            let outcome = match self
                .park_publication_remainder(&key, "the publication was parked")?
            {
                Some(_) => SupersededOutcome::Parked("parked in place with the failed TTL".into()),
                None => SupersededOutcome::Retired,
            };
            sources.push(SupersededSource { path, outcome });
        }
        Ok(sources)
    }

    /// A failed (or cancelled) job's current generation whose directory is
    /// missing from its verified root (nuc4 job 2710: parked, then removed
    /// outside Runner) can never be moved or deleted; every disposal attempt
    /// failed ENOENT. Absence is proven, not assumed: under the mutation
    /// coordinator the root verifies, the root directory can be listed, and
    /// `fstatat` relative to the root descriptor finds no entry — on two
    /// passes at least [`VANISHED_CONFIRM_SECONDS`] apart (the first records
    /// `first_missing_at`; an entry that reappears clears it). Nothing may
    /// be in flight: no queued/running operation of any kind on the
    /// artifact, no open intent for the job, and a `transitioning` row only
    /// once its transforms have ended. Then, in one transaction, the row is
    /// settled `source_gone` (its inventory kept, `gone_reason`: gone, not
    /// removed by Runner) and each pre-publication remainder of the job —
    /// the job's original download, nothing else depends on it — is parked
    /// in place with the failed TTL. A row already settled this way with a
    /// remainder still unparked (a crash between) resumes. Returns the
    /// disposal note when settled.
    pub fn settle_vanished_failed_source(&self, job: u32) -> Result<Option<String>> {
        let Some(terminal) = self.terminal(job)? else {
            return Ok(None);
        };
        if !matches!(
            terminal.outcome,
            nzbd_types::TerminalOutcome::Failed | nzbd_types::TerminalOutcome::Cancelled
        ) || !terminal.emitted
            || terminal.salvage == SalvageState::Pending
        {
            return Ok(None);
        }
        let ttl = i64::from(self.settings()?.failed_retention_days) * 86400;
        let _guard = self.mutation_guard()?;
        let Some(current) = self.for_job(job)? else {
            return Ok(None);
        };
        let resuming = current.state == "source_gone"
            && current.gone_reason.as_deref() == Some(VANISHED_REASON);
        if !resuming {
            if !current.owned
                || !matches!(
                    current.state.as_str(),
                    "active" | "transitioning" | "retained" | "parked_failed"
                )
                || self.artifact_in_use(&current)?
                || self.open_intent_for_job(job)?
            {
                return Ok(None);
            }
            let db = self.db.lock().unwrap();
            let in_flight: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state IN ('queued','running'))",
                [&current.id],
                |row| row.get(0),
            )?;
            let transforms_open: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state NOT IN ('succeeded','cancelled','failed','transferred') AND json_extract(data,'$.kind') IN ('par_restore','par_repair','extract'))",
                [&current.id],
                |row| row.get(0),
            )?;
            drop(db);
            if in_flight || (current.state == "transitioning" && transforms_open) {
                return Ok(None);
            }
            // Proven absence: the root verifies and can be listed, and the
            // name is absent relative to the root descriptor.
            let Ok(root) = self.verify_root(&current) else {
                return Ok(None);
            };
            let Some(name) = current
                .path
                .strip_prefix(&current.root)
                .ok()
                .filter(|relative| relative.components().count() == 1)
                .map(|relative| relative.as_os_str().to_owned())
            else {
                return Ok(None);
            };
            if fs::names(&root).is_err() {
                return Ok(None);
            }
            let key = format!("vanished:{}:{}", current.id, current.generation);
            let missing = match fs::entry_missing_at(&root, &name) {
                Ok(missing) => missing,
                Err(_) => return Ok(None),
            };
            let db = self.db.lock().unwrap();
            if !missing {
                db.execute("DELETE FROM meta WHERE key=?1", [&key])?;
                return Ok(None);
            }
            let first: Option<i64> = db
                .query_row(
                    "SELECT CAST(value AS INTEGER) FROM meta WHERE key=?1",
                    [&key],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(first) = first else {
                db.execute(
                    "INSERT INTO meta(key,value) VALUES(?1,?2) ON CONFLICT(key) DO NOTHING",
                    params![key, now().to_string()],
                )?;
                return Ok(None);
            };
            if now() < first.saturating_add(VANISHED_CONFIRM_SECONDS) {
                return Ok(None);
            }
        }
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        if !resuming {
            let mut gone = current.clone();
            gone.state = "source_gone".into();
            gone.hold = None;
            gone.gone_reason = Some(VANISHED_REASON.into());
            gone.revision += 1;
            gone.updated_at = now();
            save_artifact(&tx, &gone)?;
            event(
                &tx,
                &gone.id,
                "source_gone",
                "directory missing from its verified root on two passes; not removed by Runner",
            )?;
            tx.execute(
                "DELETE FROM meta WHERE key=?1",
                [format!("vanished:{}:{}", current.id, current.generation)],
            )?;
        }
        let keys = {
            let mut statement = tx.prepare(
                "SELECT o.id FROM operations o WHERE o.artifact=?1 AND o.state='succeeded' AND json_extract(o.data,'$.kind')='relocate' ORDER BY o.rowid",
            )?;
            let rows = statement.query_map([&current.id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut parked = Vec::new();
        for key in keys {
            let raw: String =
                tx.query_row("SELECT data FROM operations WHERE id=?1", [&key], |row| {
                    row.get(0)
                })?;
            let op: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&op.request)?;
            if !movement.defer_source_retirement || movement.cleanup_done {
                continue;
            }
            let row: Option<String> = tx
                .query_row(
                    "SELECT data FROM artifacts WHERE id=?1",
                    [format!("source-{key}")],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(row) = row else {
                continue;
            };
            let mut row: Artifact = serde_json::from_str(&row)?;
            if row.terminal() || row.state == "parked_failed" || row.keep || row.keep_on_failure {
                continue;
            }
            row.hold = None;
            row.owned = true;
            row.state = "parked_failed".into();
            row.automatic_cleanup_eligible = true;
            row.retention_seconds = ttl.max(1) as u64;
            row.deadline = Some(now().saturating_add(ttl.max(0)));
            row.revision += 1;
            row.updated_at = now();
            save_artifact(&tx, &row)?;
            event(
                &tx,
                &row.id,
                "publication_remainder_parked",
                "the job's original download, parked with the failed TTL: its published copy is gone",
            )?;
            parked.push(row.path.display().to_string());
        }
        tx.commit()?;
        for path in &parked {
            tracing::info!(job, path = %path, "failed job's original download parked with the failed TTL (its published copy is gone)");
        }
        let gone = format!(
            "gone: {} (missing from its verified root; not removed by Runner)",
            current.path.display()
        );
        Ok(Some(if parked.is_empty() {
            gone
        } else {
            format!(
                "{gone}; original download parked with the failed TTL at {}",
                parked.join(", ")
            )
        }))
    }

    /// Park a relocation's retained source row (`source-<op>`) in place with
    /// the failed TTL. `None` when it is already gone; idempotent.
    fn park_publication_remainder(&self, key: &str, why: &str) -> Result<Option<Artifact>> {
        let ttl = i64::from(self.settings()?.failed_retention_days) * 86400;
        let _guard = self.mutation_guard()?;
        let mut row = match self.get(&format!("source-{key}")) {
            Ok(row) => row,
            Err(Error::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        if row.terminal() {
            return Ok(None);
        }
        if row.state == "parked_failed" {
            return Ok(Some(row));
        }
        row.hold = None;
        row.owned = true;
        row.state = "parked_failed".into();
        row.automatic_cleanup_eligible = true;
        row.retention_seconds = ttl.max(1) as u64;
        row.deadline = Some(now().saturating_add(ttl.max(0)));
        row.revision += 1;
        row.updated_at = now();
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_artifact(&tx, &row)?;
        event(
            &tx,
            &row.id,
            "publication_remainder_parked",
            &format!("failed publication's remainder parked with the failed TTL: {why}"),
        )?;
        tx.commit()?;
        Ok(Some(row))
    }

    /// Timed exit of a blocked relocation cleanup (no-wedge rule: nothing
    /// waits on a person). A blocked cleanup older than `cutoff` is
    /// re-verified on a backoff — its cleanup goes back to `retry` (a
    /// delivery's cleanup with it) so the normal drivers re-snapshot and
    /// retry it; identities that only moved with a remount rebind
    /// (`Identity::same_object`). After `BLOCKED_CLEANUP_ROUNDS` the
    /// retained source row is parked: for a delivered success, or a failure
    /// whose publication a Delete removed, with an immediate deadline
    /// (closed-scope removal by retention); otherwise with the failed TTL.
    /// Once that row is gone the cleanup is closed. Returns how many
    /// cleanups moved.
    pub(super) fn exit_blocked_relocation_cleanups(&self, cutoff: i64) -> Result<usize> {
        let raws = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT data FROM operations WHERE state='succeeded' AND json_extract(data,'$.kind')='relocate' AND json_extract(json_extract(data,'$.request'),'$.cleanup.state')='blocked' AND COALESCE(json_extract(json_extract(data,'$.request'),'$.cleanup.blocked_at'),0)<=?1 ORDER BY rowid LIMIT 200",
            )?;
            let rows = statement.query_map([cutoff], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let ttl = i64::from(self.settings()?.failed_retention_days) * 86400;
        let mut moved = 0;
        for raw in raws {
            let snapshot: Operation = serde_json::from_str(&raw)?;
            let _guard = self.mutation_guard()?;
            let mut op = self.operation(&snapshot.id)?;
            if op.request != snapshot.request {
                continue;
            }
            let mut movement: Relocation = serde_json::from_str(&op.request)?;
            let source_row = match self.get(&format!("source-{}", op.id)) {
                Ok(row) => Some(row),
                Err(Error::NotFound) => None,
                Err(error) => return Err(error),
            };
            let delivered_success: bool = self.db.lock().unwrap().query_row(
                "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2 AND json_extract(data,'$.terminalOutcome')='SUCCESS')",
                params![movement.source.id, movement.source.generation],
                |row| row.get(0),
            )?;
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction()?;
            if movement.cleanup.blocked_rounds < BLOCKED_CLEANUP_ROUNDS {
                movement.cleanup.blocked_rounds += 1;
                movement.cleanup.state = CleanupState::Retry;
                // Round 1 retries now (the block already aged past the
                // grace); later rounds back off 1 h, 2 h, … capped at a day.
                let backoff = super::exits::HOLD_EXIT_SECONDS
                    .saturating_mul((1i64 << (movement.cleanup.blocked_rounds - 1).min(6)) - 1)
                    .min(86400);
                movement.cleanup.next_retry = now().saturating_add(backoff);
                tx.execute(
                    "UPDATE deliveries SET cleanup_status='retry',cleanup_next_retry_at=?3 WHERE artifact=?1 AND generation=?2 AND cleanup_status='blocked'",
                    params![movement.source.id, movement.source.generation, movement.cleanup.next_retry],
                )?;
            } else if let Some(mut row) = source_row.filter(|row| !row.terminal()) {
                // Out of rounds: the retained source gets its timed exit.
                if row.keep || row.keep_on_failure || !row.owned {
                    // A person's or the job's Keep is the policy exit; the
                    // cleanup stops asking.
                    movement.cleanup.state = CleanupState::Retry;
                    movement.cleanup.next_retry = i64::MAX / 2;
                } else if row.state != "parked_failed" {
                    let immediate =
                        delivered_success || self.publication_superseded_by_failure(&movement)?;
                    let wait = if immediate { 0 } else { ttl.max(0) };
                    row.hold = None;
                    row.state = "parked_failed".into();
                    row.automatic_cleanup_eligible = true;
                    row.retention_seconds = wait.max(1) as u64;
                    row.deadline = Some(now().saturating_add(wait));
                    row.revision += 1;
                    row.updated_at = now();
                    save_artifact(&tx, &row)?;
                    event(
                        &tx,
                        &row.id,
                        "automatic_exit",
                        &format!(
                            "source cleanup stayed blocked ({}); parked for retention",
                            movement.cleanup.error.as_deref().unwrap_or("blocked")
                        ),
                    )?;
                    movement.cleanup.state = CleanupState::Retry;
                    movement.cleanup.next_retry =
                        row.deadline.unwrap_or_default().saturating_add(60);
                } else {
                    movement.cleanup.state = CleanupState::Retry;
                    movement.cleanup.next_retry =
                        row.deadline.unwrap_or_default().saturating_add(60);
                }
            } else {
                // The retained source is gone (retention removed it, or it
                // never existed): nothing is left to retire.
                movement.cleanup_done = true;
                movement.cleanup.state = CleanupState::Succeeded;
                movement.cleanup.error = None;
                tx.execute(
                    "UPDATE deliveries SET cleanup_status='succeeded',cleanup_error=NULL,cleanup_next_retry_at=NULL,cleanup_blocked_since=NULL WHERE artifact=?1 AND generation=?2",
                    params![movement.source.id, movement.source.generation],
                )?;
            }
            op.request = serde_json::to_string(&movement)?;
            save_operation(&tx, &op)?;
            tx.commit()?;
            moved += 1;
        }
        Ok(moved)
    }

    fn retire_relocation_source(&self, key: &str) -> Result<()> {
        let op = self.operation(key)?;
        let movement: Relocation = serde_json::from_str(&op.request)?;
        let delivery: Option<String> = self.db.lock().unwrap().query_row(
            "SELECT id FROM deliveries WHERE artifact=?1 AND generation=?2 ORDER BY sequence DESC LIMIT 1",
            params![movement.source.id, movement.source.generation], |r| r.get(0)
        ).optional()?;
        if let Some(id) = delivery {
            self.retire_delivery_source(&id)?;
            return Ok(());
        }
        match self.run_relocation_cleanup(key) {
            Err(Error::CleanupBlocked(_)) => Ok(()),
            result => result,
        }
    }

    /// One durable claim governs sweeps, completion and explicit retries.
    fn run_relocation_cleanup(&self, key: &str) -> Result<()> {
        {
            let _guard = self.mutation_guard()?;
            let mut op = self.operation(key)?;
            let mut movement: Relocation = serde_json::from_str(&op.request)?;
            if op.state != "succeeded" || movement.cleanup_done {
                return Ok(());
            }
            if movement.cleanup.state == CleanupState::Blocked {
                return Err(Error::CleanupBlocked(
                    movement.cleanup.error.unwrap_or_default(),
                ));
            }
            if movement.cleanup.state == CleanupState::Running
                || movement.cleanup.next_retry > now()
            {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
            }
            if movement.defer_source_retirement {
                let ready: bool = self.db.lock().unwrap().query_row(
                    "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2)",
                    params![movement.source.id, movement.source.generation],
                    |r| r.get(0),
                )?;
                if !ready
                    && !self.cluster_retirement_accepted(
                        &movement.source.id,
                        &movement.source.generation,
                    )?
                    && !self.publication_superseded_by_failure(&movement)?
                {
                    return Ok(());
                }
            }
            movement.cleanup.state = CleanupState::Running;
            movement.cleanup.retry_on_release = false;
            movement.cleanup.attempts = movement.cleanup.attempts.saturating_add(1);
            movement.cleanup.wake_revision =
                Self::cleanup_wake_revision(&self.db.lock().unwrap(), key)?;
            op.request = serde_json::to_string(&movement)?;
            save_operation(&self.db.lock().unwrap(), &op)?;
        }
        let result = self.retire_relocation_source_inner(key);
        #[cfg(test)]
        if let Some(hook) = CLEANUP_SETTLE_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let _guard = self.mutation_guard()?;
        let mut op = self.operation(key)?;
        let mut movement: Relocation = serde_json::from_str(&op.request)?;
        let wake_revision = Self::cleanup_wake_revision(&self.db.lock().unwrap(), key)?;
        let result = if result.is_err() && wake_revision != movement.cleanup.wake_revision {
            // Policy can change while the worker unwinds. Its independently
            // persisted wake counter cannot be overwritten by copy checkpoints.
            Err(Error::CleanupRetry {
                next_retry: now(),
                reason: "cleanup eligibility changed during the attempt".into(),
            })
        } else {
            result
        };
        let result = match result {
            Ok(()) => {
                movement.cleanup.state = if movement.cleanup_done {
                    CleanupState::Succeeded
                } else {
                    CleanupState::Pending
                };
                Ok(())
            }
            Err(error @ Error::CleanupRetry { .. }) => {
                if let Error::CleanupRetry { next_retry, reason } = &error {
                    movement.cleanup.state = CleanupState::Retry;
                    movement.cleanup.next_retry = *next_retry;
                    movement.cleanup.error = Some(reason.clone());
                }
                Err(error)
            }
            Err(error @ (Error::Io(_) | Error::Sql(_))) => {
                movement.cleanup.state = CleanupState::Retry;
                movement.cleanup.retry_on_release =
                    matches!(&error,Error::Io(e) if e.kind()==std::io::ErrorKind::WouldBlock);
                let delay = retry_delay(movement.cleanup.attempts);
                movement.cleanup.next_retry = now().saturating_add(delay);
                movement.cleanup.error = Some(error.to_string());
                Err(error)
            }
            Err(error) => {
                let message = error.to_string();
                movement.cleanup.state = CleanupState::Blocked;
                movement.cleanup.error = Some(message.clone());
                movement.cleanup.blocked_at = now();
                tracing::warn!(operation=%key, error=%message, "source cleanup blocked; waiting for policy change or explicit retry");
                Err(Error::CleanupBlocked(message))
            }
        };
        op.request = serde_json::to_string(&movement)?;
        save_operation(&self.db.lock().unwrap(), &op)?;
        result
    }

    fn cleanup_wake_revision(db: &Connection, key: &str) -> Result<u64> {
        Ok(db
            .query_row(
                "SELECT CAST(value AS INTEGER) FROM meta WHERE key=?1",
                [format!("cleanup-wake:{key}")],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
            .max(0) as u64)
    }

    /// Wake permits re-evaluation, never new byte-deletion authority. The
    /// caller holds its policy transaction and exact generation guard.
    pub(super) fn wake_relocation_cleanup(
        db: &Connection,
        artifact: &str,
        generation: &str,
    ) -> Result<()> {
        let raws = {
            let mut statement = db.prepare(operation_queries::WAKE_RELOCATION_CLEANUP)?;
            let rows = statement.query_map([generation], |r| r.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raws {
            let mut op: Operation = serde_json::from_str(&raw)?;
            let mut movement: Relocation = serde_json::from_str(&op.request)?;
            if !movement.cleanup_done
                && (movement.source.id == artifact || format!("source-{}", op.id) == artifact)
            {
                db.execute("INSERT INTO meta(key,value) VALUES(?1,'1') ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1",[format!("cleanup-wake:{}",op.id)])?;
                if movement.cleanup.state != CleanupState::Running {
                    movement.cleanup.state = CleanupState::Pending;
                    movement.cleanup.next_retry = 0;
                    movement.cleanup.error = None;
                    op.request = serde_json::to_string(&movement)?;
                    save_operation(db, &op)?;
                }
                db.execute("UPDATE deliveries SET cleanup_status='retry',cleanup_next_retry_at=0 WHERE artifact=?1 AND generation=?2 AND cleanup_status IN ('blocked','retry')", params![movement.source.id,movement.source.generation])?;
            }
        }
        Ok(())
    }

    fn retire_relocation_source_inner(&self, key: &str) -> Result<()> {
        let mut op = self.operation(key)?;
        let mut movement: Relocation = serde_json::from_str(&op.request)?;
        if op.state != "succeeded" || movement.cleanup_done {
            return Ok(());
        }
        if !movement.source.automatic_cleanup_eligible {
            // Keep the old source physically in place without recording
            // cleanup_done or a successful Delivery cleanup outcome.
            return Ok(());
        }
        if movement.defer_source_retirement {
            let ready: bool = self.db.lock().unwrap().query_row(
                "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2)",
                params![movement.source.id, movement.source.generation],
                |row| row.get(0),
            )?;
            let ready = ready
                || self.cluster_retirement_accepted(
                    &movement.source.id,
                    &movement.source.generation,
                )?
                || self.publication_superseded_by_failure(&movement)?;
            if !ready || !movement.source.delivery_lifecycle {
                return Err(Error::Conflict(
                    "deferred relocation source cannot retire before durable delivery".into(),
                ));
            }
        }
        // A per-file publication's processing directory is the same source
        // generation a post-processing attempt may still hold: retire it only
        // once that custody is released.
        let _intent_lease = match movement.intent {
            Some(_) => Some(
                self.reserve_reconciliation(&[self.get(&op.artifact)?])?
                    .ok_or_else(|| {
                        Error::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock))
                    })?,
            ),
            None => None,
        };
        if let Some(scratch) = &movement.scratch {
            if let Some(publication_key) = &movement.publication_key {
                let participants = [self.get(&op.artifact)?, self.get(&scratch.id)?];
                let _lease = self.reserve_reconciliation(&participants)?.ok_or_else(|| {
                    Error::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock))
                })?;
                self.retire_publication_source_unlocked(&mut None, publication_key)?;
                if movement
                    .publication
                    .as_ref()
                    .is_some_and(|p| p.source_retained)
                {
                    self.refresh_hardlink_publication_after_source_unlink(&movement)?;
                }
            }
        }
        let expected_source_record = movement.scratch.is_some()
            || movement.intent.is_some()
            || movement
                .publication
                .as_ref()
                .is_some_and(|published| published.source_retained);
        match self.get(&format!("source-{key}")) {
            Ok(old) => {
                if !old.terminal() {
                    if !old.owned || old.keep || old.hold.is_some() {
                        return Err(Error::Conflict(format!(
                            "source retirement is blocked by ownership/hold state ({})",
                            old.state
                        )));
                    }
                    if movement.publication_files.is_some() {
                        if !self.retire_selected_source_entries(&mut op, &mut movement, old)? {
                            let retained = movement
                                .file_outcomes
                                .iter()
                                .filter(|outcome| {
                                    matches!(
                                        outcome.source_cleanup_status.as_str(),
                                        "retained" | "retained_repair_dependency"
                                    )
                                })
                                .map(|outcome| outcome.source_path.as_str())
                                .collect::<Vec<_>>()
                                .join(", ");
                            return Err(Error::Conflict(format!(
                                "blocked: retained source files [{retained}]; extract or classify them, or explicitly remove them from Runner storage"
                            )));
                        }
                    } else {
                        let delete_key = format!("retire-{key}");
                        let deletion = match self.operation(&delete_key) {
                            Ok(op) => op,
                            Err(Error::NotFound) => self.request_delete(
                                &old.id,
                                old.revision,
                                &format!("retire-{:x}", Sha256::digest(key.as_bytes())),
                                0,
                            )?,
                            Err(e) => return Err(e),
                        };
                        let result = self.execute_delete(&deletion.id)?;
                        if result.state != "succeeded" {
                            if matches!(result.state.as_str(), "retry" | "queued" | "running") {
                                return Err(Error::CleanupRetry {
                                    next_retry: result.next_retry.max(now()),
                                    reason: result
                                        .error
                                        .unwrap_or_else(|| "source deletion is pending".into()),
                                });
                            }
                            return Err(Error::Conflict(format!(
                                "source retirement {}: {}",
                                result.state,
                                result.error.unwrap_or_default()
                            )));
                        }
                    }
                }
            }
            Err(Error::NotFound) if expected_source_record => {
                return Err(Error::Conflict(
                    "expected source artifact record is missing; retirement outcome is unresolved"
                        .into(),
                ));
            }
            Err(Error::NotFound) => {}
            Err(error) => return Err(error),
        }
        // Source deletion and this manifest refresh are separate durable
        // writes. Re-run the digest-bound refresh even when the source row is
        // already terminal, covering a crash immediately after unlink.
        if movement
            .publication
            .as_ref()
            .is_some_and(|publication| publication.source_retained)
        {
            self.refresh_hardlink_publication_after_source_unlink(&movement)?;
        }
        movement.cleanup_done = true;
        op.request = serde_json::to_string(&movement)?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_operation(&tx, &op)?;
        tx.execute(
            "UPDATE deliveries SET cleanup_status='succeeded',cleanup_error=NULL,cleanup_next_retry_at=NULL,cleanup_blocked_since=NULL WHERE artifact=?1 AND generation=?2",
            params![movement.source.id, movement.source.generation],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Unlinking the verified source hardlink changes ctime on the still-live
    /// published inode. Refresh that exact published generation after the
    /// authorized source-delete journal succeeds, accepting only the same
    /// inode/path/size/mtime set; all later operations use the resulting exact
    /// identity snapshot.
    fn refresh_hardlink_publication_after_source_unlink(
        &self,
        movement: &Relocation,
    ) -> Result<()> {
        #[cfg(test)]
        if FAIL_SOURCE_UNLINK_REFRESH.with(|fail| fail.replace(false)) {
            return Err(std::io::Error::from_raw_os_error(libc::EIO).into());
        }
        let published = self.get(&movement.source.id)?;
        // A failed job's disposition already took the publication (parked it
        // onward, which re-snapshotted it, or deleted it): there is no
        // hard-linked publication at the destination left to refresh.
        // The publication no longer exists as this generation (deleted, or
        // gone since), or the failed job's disposition parked it onward
        // (which re-snapshotted it): there is no hard-linked publication at
        // the destination left to refresh.
        if published.generation == movement.source.generation
            && ((published.terminal() && published.path != movement.source.path)
                || self.publication_relocated_onward(movement, &published)?)
        {
            return Ok(());
        }
        if published.generation != movement.source.generation
            || published.path != movement.destination
            || !matches!(
                published.state.as_str(),
                "active" | "completed" | "retained" | "transferred"
            )
        {
            return Err(Error::Conflict(
                "published generation changed during source unlink".into(),
            ));
        }
        let root = self.verify(&published)?;
        let observed = fs::manifest(&root, 100_000)?;
        if observed == published.files {
            return Ok(());
        }
        if observed.len() != published.files.len() {
            return Err(Error::Conflict(
                "published manifest changed during source unlink".into(),
            ));
        }
        let publication_key = movement
            .publication_key
            .as_deref()
            .ok_or_else(|| Error::Conflict("hard-link publication has no durable key".into()))?;
        let publication = self.operation(&format!("publish-{publication_key}"))?;
        if publication.state != "succeeded" {
            return Err(Error::Conflict(
                "hard-link publication digest proof is not durable".into(),
            ));
        }
        let request: serde_json::Value = serde_json::from_str(&publication.request)?;
        let mut digests = std::collections::HashMap::new();
        for entry in request["files"].as_array().ok_or_else(|| {
            Error::Conflict("hard-link publication manifest is unavailable".into())
        })? {
            let path = entry["path"]
                .as_str()
                .ok_or_else(|| Error::Conflict("hard-link publication path is invalid".into()))?;
            if entry["identity"]["directory"] == true {
                continue;
            }
            let digest = entry["digest"].as_str().ok_or_else(|| {
                Error::Conflict(format!("hard-link publication digest is missing: {path}"))
            })?;
            digests.insert(path.to_owned(), digest.to_owned());
        }
        for (expected, actual) in published.files.iter().zip(&observed) {
            if expected.path != actual.path
                || expected.identity.directory != actual.identity.directory
                || !expected.identity.same_object(&actual.identity)
                || (!actual.identity.directory
                    && (expected.identity.bytes != actual.identity.bytes
                        || expected.identity.modified != actual.identity.modified))
            {
                return Err(Error::Conflict(format!(
                    "published file changed during source unlink: {}",
                    expected.path
                )));
            }
            if !actual.identity.directory {
                let expected_digest = digests.get(&actual.path).ok_or_else(|| {
                    Error::Conflict(format!(
                        "hard-link publication digest is missing: {}",
                        actual.path
                    ))
                })?;
                let mut file = fs::open_relative(&root, &actual.path)?;
                let before = fs::identity_for_file(&file)?;
                if before != actual.identity {
                    return Err(Error::Conflict(format!(
                        "published file changed before source-unlink verification: {}",
                        actual.path
                    )));
                }
                let mut hasher = Sha256::new();
                let mut buffer = [0u8; 64 * 1024];
                #[cfg(test)]
                REFRESH_FILE_HOOK.with(|hook| {
                    if let Some(hook) = hook.borrow_mut().as_mut() {
                        hook(&actual.path);
                    }
                });
                boundary("refresh_file", Some(&actual.identity))?;
                loop {
                    let read = file.read(&mut buffer)?;
                    crate::fileops::payload_read(read);
                    if read == 0 {
                        break;
                    }
                    hasher.update(&buffer[..read]);
                }
                if fs::identity_for_file(&file)? != before
                    || format!("{:x}", hasher.finalize()) != *expected_digest
                {
                    return Err(Error::Conflict(format!(
                        "published file digest changed during source unlink: {}",
                        actual.path
                    )));
                }
            }
        }
        let _guard = self.mutation_guard()?;
        let rebound = fs::open_dir(&movement.destination)?;
        if !fs::identity_for_file(&root)?.same_object(&fs::identity_for_file(&rebound)?)
            || fs::manifest(&rebound, 100_000)? != observed
        {
            return Err(Error::Conflict(
                "published manifest changed during cleanup verification".into(),
            ));
        }
        let mut current = self.get(&movement.source.id)?;
        if current.generation != published.generation
            || current.path != published.path
            || current.state != published.state
        {
            return Err(Error::Conflict(
                "published generation changed while refreshing source-unlink identity".into(),
            ));
        }
        if current.files == observed {
            return Ok(());
        }
        if current.revision != published.revision || current.files != published.files {
            return Err(Error::Conflict(
                "published artifact changed while refreshing source-unlink identity".into(),
            ));
        }
        current.files = observed;
        current.revision += 1;
        save_artifact(&self.db.lock().unwrap(), &current)
    }

    /// Remove everything under a closed-scope source root, deepest first,
    /// by raw name under the verified root descriptor: no per-file identity or
    /// classification (a PAR repair may have rewritten a part; NFS may have
    /// moved a ctime), and nothing is retained for review. Records every
    /// outcome `removed` on the operation and the delivery row.
    fn remove_closed_scope_tree(
        &self,
        op: &mut Operation,
        movement: &mut Relocation,
        source: &mut Artifact,
        root: &File,
    ) -> Result<()> {
        // Raw names, never followed, bottom-up, on the root's device only:
        // a name a manifest refuses (symlink, special file, non-UTF-8,
        // depth, count) must not block closed-scope cleanup forever.
        let removal = fs::remove_tree_contents(root)?;
        if removal.foreign_mounts > 0 {
            tracing::warn!(
                artifact = %source.id,
                mounts = removal.foreign_mounts,
                "closed-scope cleanup left mounted directories inside the source tree"
            );
        }
        fs::sync_directory(root)?;
        for outcome in &mut movement.file_outcomes {
            outcome.source_cleanup_status = "removed".into();
            if !movement
                .source_cleanup_removed
                .contains(&outcome.source_path)
                && outcome.publication_path.is_none()
            {
                movement
                    .source_cleanup_removed
                    .push(outcome.source_path.clone());
            }
        }
        movement.source_cleanup_current = None;
        source.files.clear();
        op.request = serde_json::to_string(movement)?;
        let _coordinator = self.mutation_guard()?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_operation(&tx, op)?;
        save_artifact(&tx, source)?;
        if let Some(raw) = tx
            .query_row(
                "SELECT data FROM deliveries WHERE artifact=?1 AND generation=?2",
                params![movement.source.id, movement.source.generation],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            let mut delivery: crate::artifacts::Delivery = serde_json::from_str(&raw)?;
            for row in &mut delivery.file_outcomes {
                row.source_cleanup_status = "removed".into();
            }
            tx.execute(
                "UPDATE deliveries SET data=?3 WHERE artifact=?1 AND generation=?2",
                params![
                    movement.source.id,
                    movement.source.generation,
                    super::delivery::delivery_row_json(&delivery)?
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    fn retire_selected_source_entries(
        &self,
        op: &mut Operation,
        movement: &mut Relocation,
        mut source: Artifact,
    ) -> Result<bool> {
        boundary("before_source_cleanup", source.identity.as_ref())?;
        let coordinator = self.mutation_guard()?;
        // Keep may change after the caller reads the retained source. Re-read
        // exact-generation authority under the same lock used for unlink.
        let current = self.get(&source.id)?;
        if current.generation != source.generation
            || current.path != source.path
            || !current.owned
            || current.keep
            || current.hold.is_some()
        {
            return Err(Error::Conflict(
                "source retirement authority changed".into(),
            ));
        }
        let _lease = self
            .reserve_reconciliation_locked(std::slice::from_ref(&current), None, &coordinator)?
            .ok_or_else(|| Error::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock)))?;
        source = current;
        let successful: bool = self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2 AND json_extract(data,'$.terminalOutcome')='SUCCESS')",
            params![movement.source.id, movement.source.generation], |row| row.get(0))?;
        let successful = successful
            || self.cluster_retirement_success(&movement.source.id, &movement.source.generation)?;
        drop(coordinator);
        let root_is_missing = matches!(
            std::fs::symlink_metadata(&source.path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        );
        if movement.source_cleanup_current.as_deref() == Some("@root") && root_is_missing {
            source.state = "deleted".into();
            source.files.clear();
            source.updated_at = now();
            source.revision += 1;
            movement.source_cleanup_current = None;
            op.request = serde_json::to_string(movement)?;
            let _coordinator = self.mutation_guard()?;
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction()?;
            save_artifact(&tx, &source)?;
            save_operation(&tx, op)?;
            tx.commit()?;
            return Ok(true);
        }
        let root = self.verify(&source)?;
        // Closed scope (W4, Paul): every file of a job's source came from its
        // own download. Once the delivery is a success — or a failure the job
        // does not keep — whatever the publication did not take is garbage:
        // the tree is removed by root identity, not classified file by file.
        let delivered: bool = self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2)",
            params![movement.source.id, movement.source.generation],
            |row| row.get(0),
        )?;
        // A publication the failed job's own disposition superseded never
        // becomes a delivery; that durable failure stands in for it.
        let delivered = delivered || self.publication_superseded_by_failure(movement)?;
        let closed_scope = (delivered || successful) && (successful || !source.keep_on_failure);
        if closed_scope {
            self.remove_closed_scope_tree(op, movement, &mut source, &root)?;
        }
        let observed = if closed_scope {
            Vec::new()
        } else {
            fs::manifest(&root, 100_000)?
        };
        for entry in &observed {
            if !movement.source.files.iter().any(|expected| {
                expected.path == entry.path
                    && expected.identity.same_object(&entry.identity)
                    && (entry.identity.directory || expected.identity == entry.identity)
            }) {
                return Err(Error::Conflict(format!(
                    "source changed outside selected publication cleanup: {}",
                    entry.path
                )));
            }
        }
        for expected in movement
            .source
            .files
            .iter()
            .filter(|entry| !closed_scope && !entry.identity.directory)
        {
            let Some(outcome_index) = movement
                .file_outcomes
                .iter()
                .position(|outcome| outcome.source_path == expected.path)
            else {
                return Err(Error::Conflict(format!(
                    "selected publication has no source outcome for {}",
                    expected.path
                )));
            };
            let outcome = movement.file_outcomes[outcome_index].outcome.as_str();
            let resolved = matches!(outcome, "published" | "consumed");
            let present = observed.iter().find(|entry| entry.path == expected.path);
            let moved_away = present.is_none()
                && movement
                    .intent
                    .as_deref()
                    .map(|generation| self.intent_moved_away(generation, &expected.path))
                    .transpose()?
                    .unwrap_or(false);
            let recoverable = matches!(
                outcome,
                "retained_processing"
                    | "unverified_review"
                    | "archive_review"
                    | "unsupported_review"
                    | "assessment_retry"
            );
            let repair_dependency = movement.file_outcomes[outcome_index].repair_dependency;
            if !moved_away
                && (repair_dependency
                    || recoverable
                    || (source.keep_on_failure && !successful && !resolved))
            {
                movement.file_outcomes[outcome_index].source_cleanup_status = if repair_dependency {
                    "retained_repair_dependency".into()
                } else if recoverable {
                    "retained".into()
                } else {
                    "retained_keep".into()
                };
                op.request = serde_json::to_string(movement)?;
                {
                    let _coordinator = self.mutation_guard()?;
                    save_operation(&self.db.lock().unwrap(), op)?;
                }
                continue;
            }
            if movement.file_outcomes[outcome_index].source_cleanup_status == "removed" {
                continue;
            }
            if moved_away {
                // Renamed into the publication (contract §2.5): the source
                // no longer holds it, so there is nothing to unlink.
            } else if let Some(actual) = present {
                if actual != expected {
                    return Err(Error::Conflict(format!(
                        "source file identity changed: {}",
                        expected.path
                    )));
                }
                movement.source_cleanup_current = Some(expected.path.clone());
                op.request = serde_json::to_string(movement)?;
                {
                    let _coordinator = self.mutation_guard()?;
                    save_operation(&self.db.lock().unwrap(), op)?;
                }
                fs::remove_entry(&root, expected)?;
                let parent = Path::new(&expected.path).parent().unwrap_or(Path::new(""));
                let parent_dir = if parent.as_os_str().is_empty() {
                    root.try_clone()?
                } else {
                    fs::open_relative(
                        &root,
                        parent
                            .to_str()
                            .ok_or_else(|| Error::Conflict("non-UTF-8 source path".into()))?,
                    )?
                };
                fs::sync_directory(&parent_dir)?;
            } else if movement.source_cleanup_current.as_deref() != Some(expected.path.as_str()) {
                return Err(Error::Conflict(format!(
                    "source file disappeared before cleanup authority: {}",
                    expected.path
                )));
            }
            movement.file_outcomes[outcome_index].source_cleanup_status = "removed".into();
            if !movement.source_cleanup_removed.contains(&expected.path) {
                movement.source_cleanup_removed.push(expected.path.clone());
            }
            movement.source_cleanup_current = None;
            source.files = fs::manifest(&root, 100_000)?;
            movement.source_cleanup_current = None;
            op.request = serde_json::to_string(movement)?;
            let _coordinator = self.mutation_guard()?;
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction()?;
            save_operation(&tx, op)?;
            save_artifact(&tx, &source)?;
            if let Some(raw) = tx
                .query_row(
                    "SELECT data FROM deliveries WHERE artifact=?1 AND generation=?2",
                    params![movement.source.id, movement.source.generation],
                    |row| row.get::<_, String>(0),
                )
                .optional()?
            {
                let mut delivery: crate::artifacts::Delivery = serde_json::from_str(&raw)?;
                if let Some(row) = delivery
                    .file_outcomes
                    .iter_mut()
                    .find(|row| row.source_path == expected.path)
                {
                    row.source_cleanup_status = "removed".into();
                }
                tx.execute(
                    "UPDATE deliveries SET data=?3 WHERE artifact=?1 AND generation=?2",
                    params![
                        movement.source.id,
                        movement.source.generation,
                        super::delivery::delivery_row_json(&delivery)?
                    ],
                )?;
            }
            tx.commit()?;
        }
        let mut remaining = if closed_scope {
            Vec::new()
        } else {
            fs::manifest(&root, 100_000)?
        };
        remaining.sort_by_key(|entry| std::cmp::Reverse(entry.path.matches('/').count()));
        for directory in remaining.iter().filter(|entry| entry.identity.directory) {
            if movement.file_outcomes.iter().any(|outcome| {
                (outcome.repair_dependency
                    || matches!(
                        outcome.outcome.as_str(),
                        "retained_processing"
                            | "unverified_review"
                            | "archive_review"
                            | "unsupported_review"
                            | "assessment_retry"
                    )
                    || (source.keep_on_failure
                        && !matches!(outcome.outcome.as_str(), "published" | "consumed")))
                    && (outcome.source_path == directory.path
                        || outcome
                            .source_path
                            .starts_with(&format!("{}/", directory.path)))
            }) {
                continue;
            }
            let child = fs::open_relative(&root, &directory.path)?;
            if fs::names(&child)?.is_empty() {
                fs::remove_entry(&root, directory)?;
                let parent = Path::new(&directory.path).parent().unwrap_or(Path::new(""));
                let parent_dir = if parent.as_os_str().is_empty() {
                    root.try_clone()?
                } else {
                    fs::open_relative(
                        &root,
                        parent
                            .to_str()
                            .ok_or_else(|| Error::Conflict("non-UTF-8 source path".into()))?,
                    )?
                };
                fs::sync_directory(&parent_dir)?;
            }
        }
        source.files = fs::manifest(&root, 100_000)?;
        let retained_paths: Vec<_> = movement
            .file_outcomes
            .iter()
            .filter(|outcome| {
                matches!(
                    outcome.source_cleanup_status.as_str(),
                    "retained" | "retained_keep" | "retained_repair_dependency"
                )
            })
            .map(|outcome| outcome.source_path.clone())
            .collect();
        if !retained_paths.is_empty() {
            source.state = "retained".into();
            source.updated_at = now();
            source.revision += 1;
            self.sidecar(&source)?;
            let _coordinator = self.mutation_guard()?;
            let mut db = self.db.lock().unwrap();
            let tx = db.transaction()?;
            save_artifact(&tx, &source)?;
            op.request = serde_json::to_string(movement)?;
            save_operation(&tx, op)?;
            tx.commit()?;
            return Ok(false);
        }
        if !fs::names(&root)?.is_empty() {
            return Err(Error::Conflict(
                "unresolved entries remain after per-file cleanup".into(),
            ));
        }
        let parent = fs::open_dir(
            source
                .path
                .parent()
                .ok_or_else(|| Error::Conflict("source has no parent".into()))?,
        )?;
        let current = fs::open_at(&parent, Path::new(source.path.file_name().unwrap()), true)?;
        let current_identity = fs::identity_for_file(&current)?;
        if !source
            .identity
            .as_ref()
            .is_some_and(|identity| identity.same_object(&current_identity))
        {
            return Err(Error::Conflict(
                "source directory identity changed before cleanup".into(),
            ));
        }
        movement.source_cleanup_current = Some("@root".into());
        op.request = serde_json::to_string(movement)?;
        {
            let _coordinator = self.mutation_guard()?;
            save_operation(&self.db.lock().unwrap(), op)?;
        }
        fs::unlink(&parent, Path::new(source.path.file_name().unwrap()), true)?;
        fs::sync_directory(&parent)?;
        source.state = "deleted".into();
        source.files.clear();
        source.updated_at = now();
        source.revision += 1;
        self.sidecar(&source)?;
        movement.source_cleanup_current = None;
        op.request = serde_json::to_string(movement)?;
        let _coordinator = self.mutation_guard()?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        save_artifact(&tx, &source)?;
        save_operation(&tx, op)?;
        tx.commit()?;
        Ok(true)
    }

    /// Retire only a deferred relocation source whose exact publication
    /// generation already has a durable Delivery obligation.
    pub(super) fn retire_source_for_delivery(
        &self,
        artifact_id: &str,
        generation: &str,
        publication_path: &Path,
    ) -> Result<bool> {
        let published = self.get(artifact_id)?;
        if published.generation != generation || !published.delivery_lifecycle {
            return Err(Error::Conflict(
                "source retirement is not authorized for this delivery cohort".into(),
            ));
        }
        self.invalidate_source_writer_naming(artifact_id, generation);
        let ids = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT id FROM operations WHERE artifact=?1 AND json_extract(data,'$.kind')='relocate' ORDER BY rowid DESC",
            )?;
            let rows = statement.query_map([artifact_id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut source_relocation_seen = false;
        for id in ids {
            let op = self.operation(&id)?;
            let movement: Relocation = serde_json::from_str(&op.request)?;
            if movement.source.generation != generation {
                continue;
            }
            source_relocation_seen = true;
            if op.state == "succeeded"
                && movement.defer_source_retirement
                && movement.destination == publication_path
            {
                self.run_relocation_cleanup(&id)?;
                let finished: Relocation = serde_json::from_str(&self.operation(&id)?.request)?;
                return Ok(finished.cleanup_done);
            }
        }
        if !source_relocation_seen && published.origin_path == publication_path {
            // The exact artifact generation was published in place and has
            // no relocation journal, so there is no duplicate source copy.
            return Ok(true);
        }
        Err(Error::Conflict(
            "durable delivery has no matching source-retirement operation".into(),
        ))
    }

    pub fn delivery_file_outcomes(
        &self,
        artifact_id: &str,
        generation: &str,
    ) -> Result<Vec<DeliveryFileOutcome>> {
        let raw_rows = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT data FROM operations WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate' ORDER BY rowid DESC",
            )?;
            let rows = statement.query_map([artifact_id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raw_rows {
            let operation: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&operation.request)?;
            if movement.source.generation == generation
                && movement.defer_source_retirement
                && movement.publication_files.is_some()
            {
                return Ok(movement.file_outcomes);
            }
        }
        Ok(Vec::new())
    }

    pub(super) fn delivery_source_ref(
        &self,
        artifact_id: &str,
        generation: &str,
        publication_path: &str,
    ) -> Result<(String, String)> {
        let raws = {
            let db = self.db.lock().unwrap();
            let mut statement = db.prepare(
                "SELECT data FROM operations WHERE artifact=?1 AND json_extract(data,'$.kind')='relocate' ORDER BY rowid DESC",
            )?;
            let rows = statement.query_map([artifact_id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in raws {
            let operation: Operation = serde_json::from_str(&raw)?;
            let movement: Relocation = serde_json::from_str(&operation.request)?;
            if movement.source.generation == generation
                && movement.destination.to_string_lossy() == publication_path
                && movement.defer_source_retirement
            {
                return Ok((format!("source-{}", operation.id), generation.to_string()));
            }
        }
        // In-place publication has no duplicate processing artifact.
        Ok((artifact_id.to_string(), generation.to_string()))
    }

    pub fn retire_delivery_source(&self, delivery_id: &str) -> Result<crate::artifacts::Delivery> {
        let delivery = self.delivery(delivery_id)?;
        let _guard = self.mutation_guard()?;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        let claimed = tx.execute(
            "UPDATE deliveries SET cleanup_attempts=cleanup_attempts+1,cleanup_status='running',cleanup_error=NULL,cleanup_next_retry_at=NULL,cleanup_started_at=COALESCE(cleanup_started_at,?2),cleanup_last_attempt_at=?2,cleanup_completed_at=NULL WHERE id=?1 AND cleanup_status IN ('pending','retry') AND COALESCE(cleanup_next_retry_at,0)<=?2",
            params![delivery_id, now()],
        )?;
        let attempt: Option<u32> = if claimed > 0 {
            let attempt: u32 = tx.query_row(
                "SELECT cleanup_attempts FROM deliveries WHERE id=?1",
                [delivery_id],
                |row| row.get(0),
            )?;
            let started_at_ms = now_millis();
            let previous_end: Option<i64> = tx.query_row(
                "SELECT MAX(ended_at) FROM delivery_cleanup_attempts WHERE delivery_id=?1",
                [delivery_id],
                |row| row.get(0),
            )?;
            let wait_ms = previous_end.map_or(0, |end| started_at_ms.saturating_sub(end).max(0));
            tx.execute("INSERT INTO delivery_cleanup_attempts(delivery_id,attempt,started_at,wait_ms,outcome) VALUES(?1,?2,?3,?4,'running')", params![delivery_id, attempt, started_at_ms, wait_ms])?;
            Some(attempt)
        } else {
            None
        };
        tx.commit()?;
        drop(db);
        drop(_guard);
        let Some(attempt) = attempt else {
            return self.delivery(delivery_id);
        };
        let result = self.retire_source_for_delivery(
            &delivery.artifact_id,
            &delivery.publication_generation,
            Path::new(&delivery.publication_path),
        );
        #[cfg(test)]
        if let Some(hook) = DELIVERY_SETTLE_HOOK.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        // Both durable ledgers settle under the policy writer's guard. A wake
        // after inner settlement must not be overwritten by this stale result.
        let _guard = self.mutation_guard()?;
        let woke: bool = self.db.lock().unwrap().query_row(
            "SELECT EXISTS(SELECT 1 FROM operations o WHERE artifact=?1 AND state='succeeded' AND json_extract(data,'$.kind')='relocate' AND json_extract(json_extract(data,'$.request'),'$.source.generation')=?2 AND COALESCE(json_extract(json_extract(data,'$.request'),'$.cleanup_done'),0)=0 AND COALESCE((SELECT CAST(value AS INTEGER) FROM meta WHERE key='cleanup-wake:'||o.id),0)<>COALESCE(json_extract(json_extract(data,'$.request'),'$.cleanup.wake_revision'),0))",
            params![delivery.artifact_id,delivery.publication_generation], |r|r.get(0))?;
        let result = if woke {
            Err(Error::CleanupRetry {
                next_retry: now(),
                reason: "cleanup eligibility changed before delivery settlement".into(),
            })
        } else {
            result
        };
        match result {
            Ok(true) => {
                self.finish_cleanup_attempt(delivery_id, attempt, "succeeded", None)?;
                self.db.lock().unwrap().execute(
                    "UPDATE deliveries SET cleanup_status='succeeded',cleanup_error=NULL,cleanup_next_retry_at=NULL,cleanup_blocked_since=NULL,cleanup_completed_at=?2 WHERE id=?1",
                    params![delivery_id, now()],
                )?;
                self.delivery(delivery_id)
            }
            Ok(false) => {
                let attempts: u32 = self.db.lock().unwrap().query_row(
                    "SELECT cleanup_attempts FROM deliveries WHERE id=?1",
                    [delivery_id],
                    |row| row.get(0),
                )?;
                let delay = match attempts {
                    0 | 1 => 30,
                    2 => 60,
                    3 => 120,
                    _ => 300,
                };
                let message = "source retirement could not prove disposal or preserved ownership";
                self.finish_cleanup_attempt(delivery_id, attempt, "retry", Some(message))?;
                self.db.lock().unwrap().execute(
                    "UPDATE deliveries SET cleanup_status='retry',cleanup_error=?2,cleanup_next_retry_at=?3,cleanup_blocked_since=COALESCE(cleanup_blocked_since,?4) WHERE id=?1",
                    params![delivery_id, message, now().saturating_add(delay), now()],
                )?;
                self.delivery(delivery_id)
            }
            Err(error) => {
                let message = error.to_string();
                if matches!(error, Error::CleanupBlocked(_)) {
                    self.finish_cleanup_attempt(delivery_id, attempt, "blocked", Some(&message))?;
                    self.db.lock().unwrap().execute(
                        "UPDATE deliveries SET cleanup_status='blocked',cleanup_error=?2,cleanup_next_retry_at=NULL,cleanup_blocked_since=COALESCE(cleanup_blocked_since,?3) WHERE id=?1",
                        params![delivery_id, message, now()],
                    )?;
                    return self.delivery(delivery_id);
                }
                let attempts: u32 = self.db.lock().unwrap().query_row(
                    "SELECT cleanup_attempts FROM deliveries WHERE id=?1",
                    [delivery_id],
                    |row| row.get(0),
                )?;
                let delay = match attempts {
                    0 | 1 => 30,
                    2 => 60,
                    3 => 120,
                    _ => 300,
                };
                let next_retry = if let Error::CleanupRetry { next_retry, .. } = error {
                    next_retry
                } else {
                    now().saturating_add(delay)
                };
                self.finish_cleanup_attempt(delivery_id, attempt, "retry", Some(&message))?;
                self.db.lock().unwrap().execute(
                    "UPDATE deliveries SET cleanup_status='retry',cleanup_error=?2,cleanup_next_retry_at=?3,cleanup_blocked_since=COALESCE(cleanup_blocked_since,?4) WHERE id=?1",
                    params![delivery_id, message, next_retry, now()],
                )?;
                self.delivery(delivery_id)
            }
        }
    }

    fn finish_cleanup_attempt(
        &self,
        delivery_id: &str,
        attempt: u32,
        outcome: &str,
        error: Option<&str>,
    ) -> Result<()> {
        self.db.lock().unwrap().execute(
            "UPDATE delivery_cleanup_attempts SET ended_at=?3,outcome=?4,error=?5 WHERE delivery_id=?1 AND attempt=?2 AND ended_at IS NULL",
            params![delivery_id, attempt, now_millis(), outcome, error],
        )?;
        Ok(())
    }

    /// User-triggered reconciliation after the source became available or an
    /// operator resolved a blocking condition. This retries only Runner's
    /// separately identified source; the transferred publication is untouched.
    pub fn retry_delivery_source_cleanup(
        &self,
        delivery_id: &str,
    ) -> Result<crate::artifacts::Delivery> {
        let delivery = self.delivery(delivery_id)?;
        let changed = {
            let _guard = self.mutation_guard()?;
            let db = self.db.lock().unwrap();
            Self::wake_relocation_cleanup(
                &db,
                &delivery.artifact_id,
                &delivery.publication_generation,
            )?;
            db.execute("UPDATE deliveries SET cleanup_status='retry',cleanup_error=NULL,cleanup_next_retry_at=0 WHERE id=?1 AND cleanup_status IN ('blocked','retry')",[delivery_id])?
        };
        if changed == 0 {
            return self.delivery(delivery_id);
        }
        self.retire_delivery_source(delivery_id)
    }
    pub fn reconcile_relocations(&self) -> Result<()> {
        for root in self.startup_reconciliation_roots()? {
            self.reconcile_relocations_root(&root)?;
        }
        Ok(())
    }
    pub(super) fn reconcile_due_relocations(&self) -> Result<()> {
        self.reconcile_relocations_filtered(false, None)
    }
    fn reconcile_relocations_filtered(
        &self,
        include_review: bool,
        artifact: Option<&str>,
    ) -> Result<()> {
        self.reconcile_relocations_filtered_checked(include_review, artifact, &|| Ok(()), true)
    }
    fn reconcile_relocations_filtered_checked(
        &self,
        include_review: bool,
        artifact: Option<&str>,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        retire_sources: bool,
    ) -> Result<()> {
        let roots = if let Some(artifact) = artifact {
            vec![self.get(artifact)?.root]
        } else {
            self.startup_reconciliation_roots()?
        };
        for root in roots {
            self.reconcile_relocations_root_filtered(
                &root,
                None,
                include_review,
                artifact,
                checkpoint,
                retire_sources,
            )?;
        }
        Ok(())
    }
    pub(super) fn reconcile_relocations_root(&self, root: &Path) -> Result<()> {
        self.reconcile_relocations_root_snapshot(root, None)
    }
    pub(super) fn reconcile_relocations_root_snapshot(
        &self,
        root: &Path,
        snapshot: Option<&StartupReconciliation>,
    ) -> Result<()> {
        self.reconcile_relocations_root_filtered(root, snapshot, true, None, &|| Ok(()), true)
    }
    fn reconcile_relocations_root_filtered(
        &self,
        root: &Path,
        snapshot: Option<&StartupReconciliation>,
        include_review: bool,
        artifact: Option<&str>,
        checkpoint: &dyn Fn() -> std::io::Result<()>,
        retire_sources: bool,
    ) -> Result<()> {
        checkpoint()?;
        // Contract §2.5: per-file publication intents are finished or unwound
        // first, from their own journal; their operations are skipped below.
        self.reconcile_open_intents(Some(root), artifact, snapshot, checkpoint)?;
        // Root/generation custody leases replace the global payload mutex.
        let mut guard = None;
        let raws = {
            let db = self.db.lock().unwrap();
            let mut stmt = db.prepare("SELECT data FROM operations WHERE (state='running' OR (?2 AND state='review') OR (state='retry' AND COALESCE(json_extract(data,'$.next_retry'),0)<=?1)) AND json_extract(data,'$.kind')='relocate' AND json_extract(json_extract(data,'$.request'),'$.source.root')=?3 AND (?4 IS NULL OR artifact=?4) ORDER BY CASE state WHEN 'review' THEN 1 ELSE 0 END,COALESCE(json_extract(data,'$.next_retry'),0),json_extract(data,'$.created_at'),id LIMIT 25")?;
            let rows = stmt.query_map(
                params![
                    now(),
                    include_review,
                    root.to_string_lossy().as_ref(),
                    artifact
                ],
                |r| r.get::<_, String>(0),
            )?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        let mut retired = Vec::new();
        for raw in raws {
            checkpoint()?;
            let mut op: Operation = serde_json::from_str(&raw)?;
            if op.state == "review"
                && op.error.as_deref().is_some_and(|error| {
                    error.starts_with("unsupported publication requires review:")
                })
            {
                continue;
            }
            if !self.relocation_active.lock().unwrap().insert(op.id.clone()) {
                continue;
            }
            let _flight = RelocationLease {
                inventory: self,
                id: op.id.clone(),
            };
            if let Some(snapshot) = snapshot {
                if !snapshot.contains_operation(&op)?
                    || !snapshot.allows_artifact(self, &self.get(&op.artifact)?)?
                {
                    continue;
                }
            }
            let mut movement: Relocation = serde_json::from_str(&op.request)?;
            if movement.intent.is_some() || movement.root_pending {
                // Intents reconcile from their own journal; a root-pending
                // journal holds no moved bytes and is retried by its request.
                continue;
            }
            let source = {
                let _coordinator = self.mutation_guard()?;
                let Some(source) = self.relocation_source(&op, &movement)? else {
                    self.cancel_obsolete_relocation(&mut op)?;
                    continue;
                };
                source
            };
            let mut participants = vec![source];
            if let Some(scratch) = &movement.scratch {
                participants.push(self.get(&scratch.id)?);
            }
            let Some(mut lease) = self.reserve_reconciliation(&participants)? else {
                continue;
            };
            if let Some(snapshot) = snapshot {
                let mut allowed = true;
                for participant in &participants {
                    allowed &= snapshot.allows_artifact(self, participant)?;
                }
                if !allowed {
                    continue;
                }
            }
            let baseline = self.operation(&op.id)?;
            if baseline.request != op.request || baseline.state != op.state {
                continue;
            }
            // Preserve an admitted deletion's revision/hold through its undo
            // window. Once it starts, execute_delete transfers authority;
            // cancelling it leaves ordinary relocation recovery available.
            let deletion_pending: bool = self.db.lock().unwrap().query_row(
                "SELECT EXISTS(SELECT 1 FROM operations WHERE artifact=?1 AND state='queued' AND json_extract(data,'$.kind')='delete')",
                [&op.artifact], |r| r.get(0),
            )?;
            if deletion_pending {
                continue;
            }
            let recovered = (|| {
                checkpoint()?;
                if movement.publication.is_none() && !movement.registry {
                    let (source_path, suffix) = match &movement.scratch {
                        Some(scratch) => (scratch.path.clone(), "copy"),
                        None => (movement.source.path.clone(), "direct"),
                    };
                    let publication_key = format!("{}-{suffix}", op.id);
                    // Only a journaled publication can resume; legacy moves
                    // still use their captured identities in commit_relocation.
                    if self
                        .operation(&format!("publish-{publication_key}"))
                        .is_ok()
                    {
                        movement.publication = Some(self.publish_directory_unlocked_checked(
                            &mut guard,
                            &source_path,
                            &movement.destination,
                            &op.artifact,
                            &publication_key,
                            checkpoint,
                        )?);
                        let current_op = self.operation(&op.id)?;
                        if current_op.request != op.request
                            || !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                            || self.relocation_source(&current_op, &movement)?.is_none()
                        {
                            return Err(Error::Conflict(
                                "relocation authority changed during publication replay".into(),
                            ));
                        }
                        movement.publication_key = Some(publication_key);
                        op.request = serde_json::to_string(&movement)?;
                        self.save_reconciliation_operation(&op)?;
                    } else if let Some(scratch_snapshot) = movement.scratch.as_ref() {
                        // A crash or retryable I/O failure may leave a partial
                        // private copy before publication was journaled. Resume
                        // only after each existing file is matched against the
                        // exact source generation; never expose this tree yet.
                        let mut scratch = self.get(&scratch_snapshot.id)?;
                        let copy_files = movement
                            .publication_files
                            .as_ref()
                            .unwrap_or(&movement.source.files);
                        drop(guard.take());
                        let checkpoints = std::sync::atomic::AtomicUsize::new(0);
                        let copy_checkpoint = || {
                            checkpoint()?;
                            use std::sync::atomic::Ordering;
                            if checkpoints
                                .fetch_add(1, Ordering::Relaxed)
                                .is_multiple_of(16)
                            {
                                let current_op = self.operation(&op.id).map_err(|error| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        error.to_string(),
                                    )
                                })?;
                                let current_source = self.get(&op.artifact).map_err(|error| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        error.to_string(),
                                    )
                                })?;
                                if !matches!(
                                    current_op.state.as_str(),
                                    "running" | "review" | "retry"
                                ) || current_source.generation != movement.source.generation
                                    || current_source.path != movement.source.path
                                {
                                    return Err(std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        "relocation authority changed during resumed copy",
                                    ));
                                }
                            }
                            Ok(())
                        };
                        self.populate_relocation_scratch(
                            &movement.source,
                            &mut scratch,
                            copy_files,
                            &copy_checkpoint,
                        )?;
                        checkpoint()?;
                        let current_op = self.operation(&op.id)?;
                        if current_op.request != op.request
                            || !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                        {
                            return Err(Error::Conflict(
                                "relocation journal changed during resumed copy".into(),
                            ));
                        }
                        self.relocation_source(&current_op, &movement)?
                            .ok_or_else(|| {
                                Error::Conflict(
                                    "relocation authority changed during resumed copy".into(),
                                )
                            })?;
                        let current_scratch = self.get(&scratch.id)?;
                        if current_scratch.generation != scratch.generation
                            || current_scratch.path != scratch.path
                        {
                            return Err(Error::Conflict(
                                "relocation scratch generation changed during resumed copy".into(),
                            ));
                        }
                        self.verify(&scratch)?;
                        scratch.state = "active".into();
                        scratch.hold = Some("review: relocation staging".into());
                        movement.scratch = Some(scratch.clone());
                        op.request = serde_json::to_string(&movement)?;
                        let coordinator = self.mutation_guard()?;
                        let mut db = self.db.lock().unwrap();
                        let tx = db.transaction()?;
                        save_artifact(&tx, &scratch)?;
                        save_operation(&tx, &op)?;
                        tx.commit()?;
                        drop(db);
                        lease.extend_locked(&scratch, &coordinator)?;
                        drop(coordinator);
                        let published = self.publish_directory_with_copy_digests_checked(
                            &mut guard,
                            &scratch.path,
                            &movement.destination,
                            &op.artifact,
                            &publication_key,
                            checkpoint,
                            Some(&scratch.files),
                        )?;
                        let current_op = self.operation(&op.id)?;
                        if current_op.request != op.request
                            || !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                            || self.relocation_source(&current_op, &movement)?.is_none()
                        {
                            return Err(Error::Conflict(
                                "relocation authority changed during publication".into(),
                            ));
                        }
                        movement.publication = Some(published);
                        movement.publication_key = Some(publication_key);
                        op.request = serde_json::to_string(&movement)?;
                        self.save_reconciliation_operation(&op)?;
                    } else {
                        let copy_files = movement
                            .publication_files
                            .as_ref()
                            .unwrap_or(&movement.source.files);
                        // Capacity or directory creation may fail before the
                        // first scratch row is durable. Recreate that private
                        // staging phase from the immutable relocation record.
                        let root = movement.destination.parent().ok_or_else(|| {
                            Error::Conflict("move destination has no parent".into())
                        })?;
                        let root_dir = fs::open_dir(root)?;
                        if !movement
                            .destination_root
                            .same_object(&fs::identity_for_file(&root_dir)?)
                        {
                            return Err(Error::Conflict(
                                "move destination root changed before staging retry".into(),
                            ));
                        }
                        let bytes = copy_files
                            .iter()
                            .filter(|entry| !entry.identity.directory)
                            .map(|entry| entry.identity.bytes)
                            .sum();
                        drop(guard.take());
                        let _capacity = crate::capacity::reserve(root, bytes)?;
                        checkpoint()?;
                        let current_op = self.operation(&op.id)?;
                        if !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                            || current_op.request != op.request
                            || self.relocation_source(&current_op, &movement)?.is_none()
                        {
                            return Err(Error::Conflict(
                                "relocation authority changed before staging retry".into(),
                            ));
                        }
                        checkpoint()?;
                        let scratch_path = root.join(format!(".runner-{}", op.id));
                        match fs::open_dir(&scratch_path) {
                            Ok(existing) if fs::names(&existing)?.is_empty() => {}
                            Ok(_) => {
                                return Err(Error::Conflict(
                                    "unregistered relocation staging path is not empty".into(),
                                ));
                            }
                            Err(Error::Io(error))
                                if error.kind() == std::io::ErrorKind::NotFound =>
                            {
                                checkpoint()?;
                                std::fs::create_dir(&scratch_path)?;
                                fs::sync_directory(&root_dir)?;
                            }
                            Err(error) => return Err(error),
                        }
                        let scratch_dir = fs::open_dir(&scratch_path)?;
                        let mut scratch = movement.source.clone();
                        scratch.id = format!("scratch-{}", op.id);
                        scratch.job = None;
                        scratch.generation = id(&self.db.lock().unwrap())?;
                        scratch.path = scratch_path.clone();
                        scratch.root = root.into();
                        scratch.root_identity = movement.destination_root.clone();
                        scratch.identity = Some(fs::identity_for_file(&scratch_dir)?);
                        scratch.files.clear();
                        scratch.state = "active".into();
                        scratch.owned = true;
                        scratch.keep = true;
                        scratch.hold = Some("review: relocation staging".into());
                        checkpoint()?;
                        self.sidecar(&scratch)?;
                        movement.scratch = Some(scratch.clone());
                        op.request = serde_json::to_string(&movement)?;
                        let coordinator = self.mutation_guard()?;
                        let mut db = self.db.lock().unwrap();
                        let tx = db.transaction()?;
                        save_artifact(&tx, &scratch)?;
                        save_operation(&tx, &op)?;
                        tx.commit()?;
                        drop(db);
                        lease.extend_locked(&scratch, &coordinator)?;
                        drop(coordinator);
                        drop(guard.take());

                        let checkpoints = std::sync::atomic::AtomicUsize::new(0);
                        let copy_checkpoint = || {
                            checkpoint()?;
                            use std::sync::atomic::Ordering;
                            if checkpoints
                                .fetch_add(1, Ordering::Relaxed)
                                .is_multiple_of(16)
                            {
                                let current_op = self.operation(&op.id).map_err(|error| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        error.to_string(),
                                    )
                                })?;
                                let current_source = self.get(&op.artifact).map_err(|error| {
                                    std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        error.to_string(),
                                    )
                                })?;
                                if !matches!(
                                    current_op.state.as_str(),
                                    "running" | "review" | "retry"
                                ) || current_source.generation != movement.source.generation
                                    || current_source.path != movement.source.path
                                {
                                    return Err(std::io::Error::new(
                                        std::io::ErrorKind::Interrupted,
                                        "relocation authority changed during resumed copy",
                                    ));
                                }
                            }
                            Ok(())
                        };
                        self.populate_relocation_scratch(
                            &movement.source,
                            &mut scratch,
                            copy_files,
                            &copy_checkpoint,
                        )?;
                        checkpoint()?;
                        let current_op = self.operation(&op.id)?;
                        if current_op.request != op.request
                            || !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                        {
                            return Err(Error::Conflict(
                                "relocation journal changed during resumed copy".into(),
                            ));
                        }
                        self.relocation_source(&current_op, &movement)?
                            .ok_or_else(|| {
                                Error::Conflict(
                                    "relocation authority changed during resumed copy".into(),
                                )
                            })?;
                        scratch.state = "active".into();
                        scratch.hold = Some("review: relocation staging".into());
                        movement.scratch = Some(scratch.clone());
                        op.request = serde_json::to_string(&movement)?;
                        let coordinator = self.mutation_guard()?;
                        let mut db = self.db.lock().unwrap();
                        let tx = db.transaction()?;
                        save_artifact(&tx, &scratch)?;
                        save_operation(&tx, &op)?;
                        tx.commit()?;
                        drop(db);
                        lease.extend_locked(&scratch, &coordinator)?;
                        drop(coordinator);
                        let publication_key = format!("{}-copy", op.id);
                        movement.publication =
                            Some(self.publish_directory_with_copy_digests_checked(
                                &mut guard,
                                &scratch.path,
                                &movement.destination,
                                &op.artifact,
                                &publication_key,
                                checkpoint,
                                Some(&scratch.files),
                            )?);
                        let current_op = self.operation(&op.id)?;
                        if current_op.request != op.request
                            || !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                            || self.relocation_source(&current_op, &movement)?.is_none()
                        {
                            return Err(Error::Conflict(
                                "relocation authority changed during publication".into(),
                            ));
                        }
                        movement.publication_key = Some(publication_key);
                        op.request = serde_json::to_string(&movement)?;
                        self.save_reconciliation_operation(&op)?;
                    }
                }
                checkpoint()?;
                self.commit_relocation_mode(&mut op, &mut movement, true)
            })();
            if let Err(e) = recovered {
                let _coordinator = self.mutation_guard()?;
                let current_op = self.operation(&op.id)?;
                let still_owns_source =
                    matches!(self.relocation_source(&current_op, &movement), Ok(Some(_)));
                if !matches!(current_op.state.as_str(), "running" | "review" | "retry")
                    || current_op.artifact != op.artifact
                    || current_op.kind != op.kind
                    || current_op.request != op.request
                    || !still_owns_source
                {
                    // A concurrent delete, newer generation, or successful
                    // reconciler already owns the durable state. Never revive
                    // it with this stale worker's retry/review snapshot.
                    continue;
                }
                if matches!(e, Error::Io(_)) {
                    op.attempts = op.attempts.saturating_add(1);
                    let delay = retry_delay(op.attempts);
                    op.state = "retry".into();
                    op.next_retry = now().saturating_add(delay);
                } else {
                    op.state = "review".into();
                }
                op.error = Some(format!("interrupted move: {e}"));
                if let Some(scratch) = &movement.scratch {
                    if let Ok(mut row) = self.get(&scratch.id) {
                        row.state = "retained".into();
                        save_artifact(&self.db.lock().unwrap(), &row)?;
                    }
                }
                save_operation(&self.db.lock().unwrap(), &op)?;
                let mut a = self.get(&op.artifact)?;
                if matches!(e, Error::Io(_)) {
                    // A recoverable storage error must not invent a permanent
                    // review hold that poisons a later successful READY commit.
                    a.state = "active".into();
                    a.error = Some(e.to_string());
                } else {
                    a.hold = Some("review: interrupted move".into());
                    a.state = "retained".into();
                }
                a.revision += 1;
                save_artifact(&self.db.lock().unwrap(), &a)?;
            } else if movement.source.automatic_cleanup_eligible
                && (!movement.defer_source_retirement || movement.publication_files.is_some())
                || self.db.lock().unwrap().query_row(
                    "SELECT EXISTS(SELECT 1 FROM deliveries WHERE artifact=?1 AND generation=?2)",
                    params![op.artifact, movement.source.generation],
                    |row| row.get::<_, bool>(0),
                )?
            {
                retired.push(op.id);
            }
        }
        if !retire_sources {
            return Ok(());
        }
        let cleanup = {
            let db = self.db.lock().unwrap();
            let mut stmt = db.prepare(operation_queries::RELOCATION_CLEANUP_CANDIDATES)?;
            let rows =
                stmt.query_map([root.to_string_lossy().as_ref()], |r| r.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for raw in cleanup {
            let operation: Operation = serde_json::from_str(&raw)?;
            if let Some(snapshot) = snapshot {
                if !snapshot.contains_operation(&operation)? {
                    continue;
                }
                let movement: Relocation = serde_json::from_str(&operation.request)?;
                let mut participants = vec![self.get(&operation.artifact)?];
                if let Some(scratch) = movement.scratch {
                    participants.push(self.get(&scratch.id)?);
                }
                if let Ok(source) = self.get(&format!("source-{}", operation.id)) {
                    participants.push(source);
                }
                let mut allowed = true;
                for participant in &participants {
                    allowed &= snapshot.allows_artifact(self, participant)?;
                }
                if !allowed {
                    continue;
                }
            }
            retired.push(operation.id);
        }
        drop(guard.take());
        retired.sort();
        retired.dedup();
        for key in retired {
            if let Err(e) = self.retire_relocation_source(&key) {
                tracing::warn!(operation=%key, error=%e, "publication committed; source retirement remains pending");
            }
        }
        Ok(())
    }
}

impl Inventory {
    pub fn pending_relocations(&self, artifact: &str) -> Result<Vec<Operation>> {
        let db = self.db.lock().unwrap();
        let mut stmt = db.prepare("SELECT data FROM operations WHERE artifact=?1 AND state IN ('running','review','retry') AND json_extract(data,'$.kind')='relocate'")?;
        let rows = stmt.query_map([artifact], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }

    /// Explicitly relinquish one failed move. The original directory must still
    /// match its snapshot. Published/changed identities require reconciliation,
    /// never force-release. Residual scratch and partial targets remain visible
    /// in inventory for an explicit disposition.
    pub fn abandon_relocation(
        &self,
        key: &str,
        revision: u64,
        generation: &str,
    ) -> Result<Artifact> {
        let _lease;
        let guard = self.mutation_guard()?;
        let mut op = self.operation(key)?;
        if op.kind != "relocate" || !matches!(op.state.as_str(), "running" | "review" | "retry") {
            return Err(Error::Conflict("relocation is not pending".into()));
        }
        let movement: Relocation = serde_json::from_str(&op.request)?;
        let mut source = self.get(&op.artifact)?;
        if self.reconciliation_in_use(&source) {
            return Err(Error::Conflict(
                "source reconciliation has not quiesced".into(),
            ));
        }
        if source.revision != revision
            || source.generation != generation
            || source.generation != movement.source.generation
            || source.path != movement.source.path
            || source.terminal()
        {
            return Err(Error::Conflict(
                "relocation source generation or revision changed".into(),
            ));
        }
        _lease = self
            .reserve_reconciliation_locked(std::slice::from_ref(&source), None, &guard)?
            .ok_or_else(|| Error::Conflict("relocation custody is already active".into()))?;
        drop(guard);
        if let Some(intent) = movement.intent.as_deref() {
            // Contract §2.5 per-file move (review #283-4): abandoning it
            // unwinds the journaled move under the same single flight as
            // restart reconciliation.
            if !self.relocation_active.lock().unwrap().insert(op.id.clone()) {
                return Err(Error::Conflict(
                    "relocation custody is already active".into(),
                ));
            }
            let _flight = RelocationLease {
                inventory: self,
                id: op.id.clone(),
            };
            self.abandon_intent(intent)?;
            return self.get(&op.artifact);
        }
        let baseline = source.clone();
        let root = self.verify(&source)?;
        let actual_files = fs::manifest(&root, 100_000)?;
        if actual_files.len() != movement.source.files.len() {
            return Err(Error::Conflict("relocation source contents changed".into()));
        }
        for suffix in ["direct", "copy"] {
            if self
                .operation(&format!("publish-{}-{suffix}", op.id))
                .is_ok_and(|p| p.state == "succeeded")
            {
                return Err(Error::Conflict(
                    "publication committed; reconcile the move".into(),
                ));
            }
        }
        for expected in &movement.source.files {
            let current = fs::open_relative(&root, &expected.path)?;
            let actual = fs::identity_for_file(&current)?;
            if !expected.identity.same_object(&actual)
                || (!actual.directory && expected.identity != actual)
            {
                return Err(Error::Conflict("relocation source contents changed".into()));
            }
        }
        if movement.publication.is_some() {
            return Err(Error::Conflict(
                "relocation has a verified publication; reconcile it instead of abandoning".into(),
            ));
        }
        if source
            .hold
            .as_deref()
            .is_some_and(|h| !h.starts_with("review: interrupted move") && h != "review")
        {
            return Err(Error::Conflict("source has an independent hold".into()));
        }
        if movement.destination.symlink_metadata().is_ok() {
            self.discover_unlocked(
                movement.destination.parent().unwrap(),
                &movement.destination,
            )?;
        }
        let files = fs::manifest(&root, 100_000)?;
        let _coordinator = self.mutation_guard()?;
        self.check_reconciliation_source(&op, &baseline)?;
        op.state = "cancelled".into();
        op.error = Some(
            "operator abandoned relocation; original retained, scratch requires review".into(),
        );
        source.state = movement.source.state.clone();
        source.hold = None;
        source.error = None;
        source.revision += 1;
        source.files = files;
        let mut db = self.db.lock().unwrap();
        let tx = db.transaction()?;
        for suffix in ["direct", "copy"] {
            if let Ok(mut publication) =
                read::<Operation>(&tx, "operations", &format!("publish-{}-{suffix}", op.id))
            {
                if publication.state == "succeeded" {
                    return Err(Error::Conflict(
                        "publication committed before acknowledgement; reconcile the move".into(),
                    ));
                }
                publication.state = "cancelled".into();
                publication.error = op.error.clone();
                save_operation(&tx, &publication)?;
            }
        }
        if let Some(scratch) = movement.scratch {
            let mut retained = scratch;
            retained.state = "retained".into();
            retained.hold = Some("review: abandoned relocation staging".into());
            retained.revision += 1;
            save_artifact(&tx, &retained)?;
        }
        save_artifact(&tx, &source)?;
        save_operation(&tx, &op)?;
        event(&tx, &source.id, "relocation_abandoned", &op.id)?;
        tx.commit()?;
        Ok(source)
    }
}

#[cfg(test)]
mod lease_replay_tests {
    use super::*;
    /// A post-processing grant that expires between two per-file moves stops
    /// the move there (contract §2.5): the moved file stays in the target,
    /// the rest in the source, the intent open. The same attempt's retry
    /// finishes it; nothing is ever in two places.
    #[test]
    fn checked_publication_stops_between_files_on_lease_expiry_then_recovers_same_attempt() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("working");
        let completed = temporary.path().join("completed");
        std::fs::create_dir(&root).unwrap();
        std::fs::create_dir(&completed).unwrap();
        let inventory = Inventory::open(&temporary.path().join("state")).unwrap();
        let source = root.join("source");
        let target = completed.join("release");
        inventory
            .allocate_for_delivery(19, &root, &source, true, true)
            .unwrap();
        let bytes = vec![9u8; 256 * 1024];
        for name in ["a.mkv", "b.mkv"] {
            std::fs::write(source.join(name), &bytes).unwrap();
        }
        let artifact = inventory.finish(19, &source, &root, "active").unwrap();
        let outcomes = ["a.mkv", "b.mkv"]
            .iter()
            .map(|name| DeliveryFileOutcome {
                source_path: (*name).into(),
                publication_path: Some((*name).into()),
                classification: "media".into(),
                outcome: "published".into(),
                reason: None,
                repair_dependency: false,
                source_cleanup_status: "pending".into(),
            })
            .collect::<Vec<_>>();
        let checkpoint = || {
            if target.join("a.mkv").exists() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "lease expired during publication",
                ));
            }
            Ok(())
        };
        assert!(inventory
            .publish_selected_for_delivery_checked(
                19,
                &target,
                artifact.files.clone(),
                outcomes,
                &checkpoint
            )
            .is_err());
        assert_eq!(std::fs::read(target.join("a.mkv")).unwrap(), bytes);
        assert!(!source.join("a.mkv").exists());
        assert!(source.join("b.mkv").exists(), "no move after expiry");
        assert!(!target.join("b.mkv").exists());
        assert!(!target.join(super::super::RUNNER_MANIFEST_NAME).exists());
        assert!(inventory.open_intent_for_job(19).unwrap());
        let pending = inventory.pending_relocations(&artifact.id).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].state, "retry");
        let operation = pending[0].clone();
        assert!(inventory.for_job(19).unwrap().unwrap().hold.is_none());

        let recovered = inventory
            .prepare_post_retry_checked(19, &|| Ok(()))
            .unwrap();
        assert_eq!(recovered.path, target);
        assert!(!inventory.open_intent_for_job(19).unwrap());
        let delivery = inventory
            .create_delivery(19, true, Some("same-acquisition-token"))
            .unwrap();
        assert_eq!(delivery.files.len(), 2);
        for name in ["a.mkv", "b.mkv"] {
            assert_eq!(std::fs::read(target.join(name)).unwrap(), bytes);
            assert!(!source.join(name).exists());
        }
        assert_eq!(
            inventory.operation(&operation.id).unwrap().state,
            "succeeded"
        );
    }
}

#[cfg(test)]
mod performance_tests {
    use super::*;

    fn setup() -> (tempfile::TempDir, Inventory, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("processing");
        std::fs::create_dir(&root).unwrap();
        let db = Inventory::open(&tmp.path().join("state")).unwrap();
        (tmp, db, root)
    }
    fn publish(
        db: &Inventory,
        root: &Path,
        completed: &Path,
        job: u32,
        retained: bool,
    ) -> RelocationResult {
        let source = root.join(format!("job-{job}"));
        db.allocate_for_delivery(job, root, &source, true, true)
            .unwrap();
        std::fs::write(source.join("media.mkv"), vec![23; 131073]).unwrap();
        if retained {
            // Only a kept failure retains anything after its delivery
            // (closed scope, W4); that is the shape these tests block on.
            db.set_keep_on_failure(job, true).unwrap();
            std::fs::write(source.join("unresolved.rar"), b"keep this").unwrap();
        }
        let a = db.refresh_for_delivery(job).unwrap();
        let selected = a
            .files
            .iter()
            .filter(|f| f.path == "media.mkv")
            .cloned()
            .collect();
        let outcomes = a
            .files
            .iter()
            .map(|f| DeliveryFileOutcome {
                source_path: f.path.clone(),
                publication_path: (f.path == "media.mkv").then(|| f.path.clone()),
                classification: if f.path == "media.mkv" {
                    "video"
                } else {
                    "archive_input"
                }
                .into(),
                outcome: if f.path == "media.mkv" {
                    "published"
                } else {
                    "retained_processing"
                }
                .into(),
                reason: None,
                repair_dependency: false,
                source_cleanup_status: "pending".into(),
            })
            .collect();
        db.publish_selected_for_delivery_checked(
            job,
            &completed.join(format!("job-{job}")),
            selected,
            outcomes,
            &|| Ok(()),
        )
        .unwrap()
    }

    /// The delivery of a kept failure: its unresolved inputs stay.
    fn kept_failure_delivery(db: &Inventory, job: u32, token: &str) -> Delivery {
        db.create_delivery_with_outcome_and_keep(
            job,
            true,
            Some(token),
            "UNPACK_FAILURE",
            Some("unpack"),
            Some("archive failed"),
            true,
        )
        .unwrap()
    }

    #[test]
    fn per_file_publication_reads_each_file_once_and_cleanup_reads_nothing() {
        let (tmp, db, root) = setup();
        let completed = tmp.path().join("completed");
        crate::fileops::PAYLOAD_READ_BYTES.with(|n| n.set(0));
        let moved = publish(&db, &root, &completed, 1, false);
        assert_eq!(
            crate::fileops::PAYLOAD_READ_BYTES.with(|n| n.get()),
            131073,
            "one read pass: the digest, before the rename"
        );
        let delivery = db.create_delivery(1, true, Some("performance-1")).unwrap();
        let cleanup = db.retire_delivery_source(&delivery.delivery_id).unwrap();
        assert_eq!(
            cleanup.source_cleanup.status, "succeeded",
            "{:?}",
            cleanup.source_cleanup
        );
        assert_eq!(
            crate::fileops::PAYLOAD_READ_BYTES.with(|n| n.get()),
            131073,
            "the delivery and the source cleanup read no payload"
        );
        assert!(moved.published_path.join("media.mkv").exists());
    }

    #[test]
    fn blocked_delivery_sweeps_do_not_retry_or_read_payload() {
        let (tmp, db, root) = setup();
        let moved = publish(&db, &root, &tmp.path().join("completed"), 1, true);
        let delivery = kept_failure_delivery(&db, 1, "performance-block");
        let blocked = db.retire_delivery_source(&delivery.delivery_id).unwrap();
        assert_eq!(blocked.source_cleanup.status, "blocked");
        let operation = db.operation(&moved.operation_id).unwrap();
        let schedule: Relocation = serde_json::from_str(&operation.request).unwrap();
        assert_eq!(schedule.cleanup.state, CleanupState::Blocked);
        crate::fileops::PAYLOAD_READ_BYTES.with(|n| n.set(0));
        for _ in 0..3 {
            db.reconcile_relocations().unwrap();
            db.retry_delivery_cleanup().unwrap();
        }
        let after: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(after.cleanup.attempts, schedule.cleanup.attempts);
        assert_eq!(crate::fileops::PAYLOAD_READ_BYTES.with(|n| n.get()), 0);
        assert!(root.join("job-1/unresolved.rar").exists());
    }

    #[test]
    fn blocked_batch_does_not_starve_later_due_cleanup() {
        let (tmp, db, root) = setup();
        let completed = tmp.path().join("completed");
        for job in 1..=25 {
            publish(&db, &root, &completed, job, true);
            let delivery = kept_failure_delivery(&db, job, &format!("blocked-{job}"));
            assert_eq!(
                db.retire_delivery_source(&delivery.delivery_id)
                    .unwrap()
                    .source_cleanup
                    .status,
                "blocked"
            );
        }
        publish(&db, &root, &completed, 26, false);
        let due = db.create_delivery(26, true, Some("due-26")).unwrap();
        db.reconcile_relocations().unwrap();
        assert_eq!(
            db.delivery(&due.delivery_id).unwrap().source_cleanup.status,
            "succeeded"
        );
        assert!(root.join("job-1/unresolved.rar").exists());
    }

    #[test]
    fn transient_cleanup_deadline_is_shared_with_relocation_sweeps() {
        let (tmp, db, root) = setup();
        let moved = publish(&db, &root, &tmp.path().join("completed"), 1, false);
        let delivery = db.create_delivery(1, true, Some("transient-1")).unwrap();
        FAULTS.with(|faults| {
            faults
                .borrow_mut()
                .insert("before_source_cleanup", libc::EIO);
        });
        assert_eq!(
            db.retire_delivery_source(&delivery.delivery_id)
                .unwrap()
                .source_cleanup
                .status,
            "retry"
        );
        let before: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert!(before.cleanup.next_retry > now());
        db.reconcile_relocations().unwrap();
        let after: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(before.cleanup.attempts, after.cleanup.attempts);
    }

    #[test]
    fn explicit_retry_during_running_cleanup_is_not_lost_when_attempt_blocks() {
        let (tmp, db, root) = setup();
        let db = std::sync::Arc::new(db);
        let moved = publish(&db, &root, &tmp.path().join("completed"), 1, true);
        let delivery = kept_failure_delivery(&db, 1, "wake-during-settle");
        let other = db.clone();
        let id = delivery.delivery_id.clone();
        CLEANUP_SETTLE_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                other.retry_delivery_source_cleanup(&id).unwrap();
            }))
        });
        assert_eq!(
            db.retire_delivery_source(&delivery.delivery_id)
                .unwrap()
                .source_cleanup
                .status,
            "retry"
        );
        let movement: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(movement.cleanup.state, CleanupState::Retry);
        assert!(root.join("job-1/unresolved.rar").exists());
    }

    #[test]
    fn explicit_retry_between_inner_and_delivery_settlement_remains_due() {
        let (tmp, db, root) = setup();
        let db = std::sync::Arc::new(db);
        let moved = publish(&db, &root, &tmp.path().join("completed"), 1, true);
        let delivery = kept_failure_delivery(&db, 1, "wake-between-ledgers");
        let other = db.clone();
        let id = delivery.delivery_id.clone();
        DELIVERY_SETTLE_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                other.retry_delivery_source_cleanup(&id).unwrap();
            }))
        });
        let after = db.retire_delivery_source(&delivery.delivery_id).unwrap();
        assert_eq!(after.source_cleanup.status, "retry");
        let movement: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(movement.cleanup.state, CleanupState::Pending);
        assert!(root.join("job-1/unresolved.rar").exists());
    }

    #[test]
    fn custody_release_between_cleanup_ledgers_keeps_delivery_due() {
        let (tmp, db, root) = setup();
        let db = std::sync::Arc::new(db);
        publish(&db, &root, &tmp.path().join("completed"), 1, false);
        let custody = db.acquire_attempt_use(1).unwrap().unwrap();
        let generation = custody.source().clone();
        let delivery = db
            .create_delivery(1, true, Some("release-between-ledgers"))
            .unwrap();
        let other = db.clone();
        DELIVERY_SETTLE_HOOK.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                drop(custody);
                other.retire_completed_relocations(&generation).unwrap();
            }));
        });
        let after = db.retire_delivery_source(&delivery.delivery_id).unwrap();
        assert_eq!(after.source_cleanup.status, "retry");
        assert!(after.source_cleanup.next_retry_at.unwrap() <= now());
        assert!(root.join("job-1").exists(), "the source waits for release");
        db.reconcile_relocations().unwrap();
        assert_eq!(
            db.delivery(&delivery.delivery_id)
                .unwrap()
                .source_cleanup
                .status,
            "succeeded"
        );
        assert!(!root.join("job-1").exists());
    }

    #[test]
    fn deferred_moves_without_delivery_do_not_occupy_cleanup_batch() {
        let (tmp, db, root) = setup();
        let completed = tmp.path().join("completed");
        for job in 1..=25 {
            publish(&db, &root, &completed, job, false);
        }
        publish(&db, &root, &completed, 26, false);
        let delivery = db
            .create_delivery(26, true, Some("ready-after-deferred"))
            .unwrap();
        db.reconcile_relocations().unwrap();
        assert_eq!(
            db.delivery(&delivery.delivery_id)
                .unwrap()
                .source_cleanup
                .status,
            "succeeded"
        );
        assert!(root.join("job-1").exists(), "no delivery yet: source kept");
        assert!(completed.join("job-1/media.mkv").exists());
    }

    #[test]
    fn transient_delete_operation_remains_a_retry_with_its_original_deadline() {
        let (tmp, db, root) = setup();
        let source = root.join("job");
        db.allocate_for_delivery(1, &root, &source, true, false)
            .unwrap();
        // The fault fires after one successful unlink; keep a second file
        // to demonstrate that retry scheduling preserves unfinished work.
        std::fs::write(source.join("first.txt"), b"first unlink").unwrap();
        std::fs::write(source.join("media.mkv"), b"original").unwrap();
        fs::RENAME_FAILURE.with(|failure| failure.set(Some(libc::EXDEV)));
        super::super::DELETE_FAIL_AFTER.with(|failure| failure.set(Some(0)));
        let moved = db
            .relocate(1, &tmp.path().join("completed/release"))
            .unwrap();
        let movement: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        let deletion = db
            .operation(&format!("retire-{}", moved.operation_id))
            .unwrap();
        assert_eq!(deletion.state, "retry");
        assert_eq!(movement.cleanup.state, CleanupState::Retry);
        assert_eq!(movement.cleanup.next_retry, deletion.next_retry);
        assert!(deletion.next_retry > now());
        let not_due = db.retire_completed_relocations(&SourceGeneration {
            artifact: movement.source.id.clone(),
            generation: movement.source.generation.clone(),
        });
        assert!(
            matches!(not_due, Err(Error::Io(error)) if error.kind() == std::io::ErrorKind::WouldBlock)
        );
        let after: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(after.cleanup.state, CleanupState::Retry);
        assert_eq!(after.cleanup.next_retry, movement.cleanup.next_retry);
        assert_eq!(
            std::fs::read(source.join("media.mkv")).unwrap(),
            b"original"
        );
        assert_eq!(
            std::fs::read(moved.published_path.join("media.mkv")).unwrap(),
            b"original"
        );
    }

    #[test]
    fn interrupted_cleanup_claim_reopens_as_a_string_journal_and_is_due() {
        let (tmp, db, root) = setup();
        let moved = publish(&db, &root, &tmp.path().join("completed"), 1, true);
        let mut operation = db.operation(&moved.operation_id).unwrap();
        let mut movement: Relocation = serde_json::from_str(&operation.request).unwrap();
        movement.cleanup.state = CleanupState::Running;
        movement.cleanup.next_retry = i64::MAX;
        operation.request = serde_json::to_string(&movement).unwrap();
        save_operation(&db.db.lock().unwrap(), &operation).unwrap();
        db.close().unwrap();
        drop(db);
        let db = Inventory::open(&tmp.path().join("state")).unwrap();
        let recovered: Relocation =
            serde_json::from_str(&db.operation(&moved.operation_id).unwrap().request).unwrap();
        assert_eq!(recovered.cleanup.state, CleanupState::Retry);
        assert_eq!(recovered.cleanup.next_retry, 0);
    }
}
