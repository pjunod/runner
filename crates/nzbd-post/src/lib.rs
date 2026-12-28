//! Post-processing (ARCHITECTURE.md §9): the NZBGet-equivalent stage graph
//! par-verify (native quick path) → repair (with delayed-par fetch) →
//! unpack (⇆ repair retry) → cleanup → extension scripts.
//!
//! Layout:
//! - [`par2`] — packet parsing + **native quick verification**: we hold
//!   whole-file CRC32s from download, so an intact set is proven with zero
//!   data re-reads. GF(2^16) repair math stays in the `par2` subprocess.
//! - [`tools`] — hardened subprocess runner + `par2`/`unrar`/`7z` wrappers
//!   (argv-only, scrubbed env, timeouts, bounded output, kill-on-drop).
//! - [`script`] — the NZBGet extension-script protocol byte-for-byte
//!   (`NZBPP_*` env, `[NZB] KEY=value` stdout commands, exit codes 92–95).
//! - [`manager`] — the orchestrator: watches engine events, drives each
//!   finished job through the stages, records history, stamps jobs so
//!   restarts never re-process.
//! - [`rename`] — evidence-based obfuscation recovery (par2 16k-hashes,
//!   archive signatures); [`deobfuscate`] — the final heuristic pass
//!   (job-name rename, season-pack numbering) for what evidence missed.

use std::path::PathBuf;

pub mod archive_lock;
mod attempt;
mod container;
pub mod deobfuscate;
mod fingerprint;
pub use fingerprint::FileStamp;
pub mod manager;
pub mod namespace;
pub mod par2;
pub mod rename;
pub mod repair_workspace;
pub mod script;
pub mod tools;

#[derive(Debug, thiserror::Error)]
pub enum PostError {
    /// Preserve control-plane errors so a timeout is not treated as bad input.
    #[error("{operation}: {source}")]
    Engine {
        operation: &'static str,
        #[source]
        source: nzbd_engine::EngineError,
    },
    /// The stage already persisted its authoritative control fact.
    #[error("post-processing held")]
    Held,
    #[error("subprocess quiescence unconfirmed: {0}")]
    Unquiesced(String),
    #[error("tool not found: {0}")]
    ToolMissing(String),
    #[error("subprocess failed: {0}")]
    Subprocess(String),
    /// Post-processing finished, but no payload file has the integrity
    /// evidence publication requires. Nothing failed to run.
    #[error("nothing publishable: {0}")]
    NothingPublishable(String),
    /// Contract §2.2 `identity`: the release's own evidence disagrees with
    /// itself (conflicting PAR descriptions or slice checksums, SFV entries
    /// naming one archive with two checksums). Blames the release; nothing
    /// is salvageable from evidence that contradicts itself.
    #[error("identity: {0}")]
    Identity(String),
    /// A filesystem call failed: `op` is the human verb, `path` what it was
    /// applied to. Every fs call in this crate reports through
    /// [`FsContext::at`] so an operator reading "No space left on device"
    /// also reads which file, and the out-of-space hold can name the volume.
    #[error("{op} {}: {source}", .path.display())]
    Fs {
        op: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// An I/O-shaped failure with no filesystem path behind it (a pipe, a
    /// cancelled wait, an invariant this crate raises itself). Built
    /// explicitly: there is deliberately no `From<io::Error>`, because a
    /// blanket conversion is how a write's path gets lost.
    #[error("io: {0}")]
    Io(#[source] std::io::Error),
    #[error("artifact inventory: {0}")]
    Artifact(#[from] nzbd_state::artifacts::Error),
}

impl PostError {
    /// An artifact-inventory call on `path` failed. An I/O error becomes
    /// [`PostError::Fs`], so its errno still decides the verdict and the
    /// out-of-space hold can name the volume; anything else keeps the
    /// `subprocess failed` form `message` gives it.
    pub(crate) fn artifact_at(
        op: &'static str,
        path: &std::path::Path,
        error: nzbd_state::artifacts::Error,
        message: impl FnOnce(&nzbd_state::artifacts::Error) -> String,
    ) -> PostError {
        match error {
            nzbd_state::artifacts::Error::Io(source) => PostError::Fs {
                op,
                path: path.to_path_buf(),
                source,
            },
            other => PostError::Subprocess(message(&other)),
        }
    }

    /// The file or directory a filesystem failure was applied to, when the
    /// error records one.
    pub fn path(&self) -> Option<&std::path::Path> {
        match self {
            PostError::Fs { path, .. } => Some(path),
            _ => None,
        }
    }

    /// The refused capacity reservation behind this error, if that is what
    /// it is: a forecast, not a failed write.
    pub fn capacity_shortfall(&self) -> Option<&nzbd_state::capacity::CapacityShortfall> {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(self);
        while let Some(error) = current {
            if let Some(shortfall) = error
                .downcast_ref::<std::io::Error>()
                .and_then(nzbd_state::capacity::CapacityShortfall::of)
            {
                return Some(shortfall);
            }
            current = error.source();
        }
        None
    }

    /// The underlying `io::Error`, for callers that match its kind.
    pub fn io(&self) -> Option<&std::io::Error> {
        match self {
            PostError::Fs { source, .. } | PostError::Io(source) => Some(source),
            _ => None,
        }
    }
}

/// Attach the operation and path to a `std::io` result (nzbd-state's
/// `fsx` convention, for this crate's `PostError`).
pub(crate) trait FsContext<T> {
    fn at(self, op: &'static str, path: &std::path::Path) -> Result<T, PostError>;
}

impl<T> FsContext<T> for std::io::Result<T> {
    fn at(self, op: &'static str, path: &std::path::Path) -> Result<T, PostError> {
        self.map_err(|source| PostError::Fs {
            op,
            path: path.to_path_buf(),
            source,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyResult {
    /// All files present and matching — repair not needed.
    Intact,
    /// Repair is possible; `blocks_needed` recovery blocks required.
    Repairable {
        blocks_available: u32,
        blocks_needed: u32,
    },
    /// More recovery blocks required than available.
    NeedMoreBlocks {
        blocks_needed: u32,
    },
    Unrepairable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairResult {
    Repaired,
    Failed,
}

/// Known per-file evidence gathered during download, used for quick verify.
#[derive(Debug, Clone)]
pub struct DownloadEvidence {
    pub path: PathBuf,
    /// Combined CRC32 of the fully-downloaded file, if all segments succeeded.
    pub crc32: Option<u32>,
    /// (offset, len, crc) of each successfully downloaded segment, for
    /// partial files.
    pub segment_crcs: Vec<(u64, u32, u32)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveKind {
    Rar,
    SevenZip,
    Zip,
    Split, // .001/.002 joinable fragments
}

#[derive(Debug, Clone)]
pub struct ExtractOutcome {
    /// Actual output directory; retries use a fresh sibling in the owned workspace.
    pub output_dir: PathBuf,
    pub attempts: Vec<ExtractAttempt>,
    pub quota_error: bool,
    pub success: bool,
    /// Password was wrong / required (drives the password-file retry loop).
    pub password_error: bool,
    /// Out of disk space (unrar exit code 5).
    pub disk_space_error: bool,
    /// Tool or storage failed without positive archive-corruption evidence.
    /// Retain the source and retry instead of declaring it disposable.
    pub retryable_error: bool,
}

#[derive(Debug, Clone)]
pub struct ExtractAttempt {
    pub executable: String,
    pub exit_code: i32,
    pub diagnostic: String,
}

/// NZBGet extension-script exit codes (post-processing scripts).
pub mod script_exit {
    pub const PAR_CHECK: i32 = 92;
    pub const SUCCESS: i32 = 93;
    pub const ERROR: i32 = 94;
    pub const NONE: i32 = 95;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScriptKind {
    PostProcessing, // NZBPP_*
    Scan,           // NZBNP_*
    Queue,          // NZBNA_*
    Scheduler,      // NZBSP_*
    Feed,           // NZBFP_*
    Command,        // NZBCP_*
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptOutcome {
    pub exit_code: i32,
    /// `[NZB] KEY=value` commands emitted by the script.
    pub commands: Vec<(String, String)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_codes_match_nzbget_protocol() {
        assert_eq!(script_exit::PAR_CHECK, 92);
        assert_eq!(script_exit::SUCCESS, 93);
        assert_eq!(script_exit::ERROR, 94);
        assert_eq!(script_exit::NONE, 95);
    }
}
