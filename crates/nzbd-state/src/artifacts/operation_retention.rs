//! Finished journals leave the store once nothing can read them.
//!
//! An owned rename journals its source's whole manifest, so a release of a few
//! hundred files writes megabytes of `par_restore` rows. They are evidence for
//! one live payload only: `verified_renames` follows them to files that are
//! still there. A `deleted` or `source_gone` artifact is terminal and has none.

use super::*;

/// How long a terminal artifact keeps its rename journals, for diagnosis.
const KEEP_SECONDS: i64 = 7 * 86400;
/// Rows removed per maintenance tick; the database lock is held throughout.
const TICK_ROWS: usize = 100;
/// Rows removed per transaction when the store opens.
const OPEN_ROWS: usize = 1000;
/// The file is rewritten only when that returns at least this much space.
const RECLAIM_BYTES: i64 = 256 * 1024 * 1024;

const PRUNE_RENAMES: &str = "DELETE FROM operations WHERE rowid IN (SELECT o.rowid FROM operations o JOIN artifacts a ON a.id=o.artifact WHERE json_extract(o.data,'$.kind')='par_restore' AND o.state IN ('succeeded','cancelled','failed') AND a.state IN ('deleted','source_gone') AND a.updated_at<?1 LIMIT ?2)";

fn prune_renames(db: &Connection, limit: usize) -> Result<usize> {
    Ok(db.execute(PRUNE_RENAMES, params![now() - KEEP_SECONDS, limit as i64])?)
}

/// Return freed pages to the filesystem when they are at least half the file
/// and at least `minimum` bytes. SQLite otherwise keeps them for reuse, and the
/// state volume is often small. Returns the bytes released.
fn reclaim(db: &Connection, minimum: i64) -> Result<Option<i64>> {
    let pragma = |name: &str| db.pragma_query_value(None, name, |row| row.get::<_, i64>(0));
    let (size, pages, free) = (
        pragma("page_size")?,
        pragma("page_count")?,
        pragma("freelist_count")?,
    );
    if free * size < minimum || free * 2 < pages {
        return Ok(None);
    }
    let vacuumed = db.execute_batch("VACUUM");
    // The rewrite passes through the WAL, which keeps its size until truncated.
    // That holds for a rewrite that ran out of space and rolled back, too.
    let truncated = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()));
    vacuumed?;
    truncated?;
    Ok(Some((pages - pragma("page_count")?) * size))
}

/// Clear the backlog before anything else uses the store. Startup reads every
/// operation, so this also shortens the rest of it.
pub(super) fn at_open(db: &Connection) -> Result<()> {
    let started = std::time::Instant::now();
    let mut pruned = 0;
    loop {
        let rows = prune_renames(db, OPEN_ROWS)?;
        pruned += rows;
        if rows < OPEN_ROWS {
            break;
        }
    }
    let released = reclaim(db, RECLAIM_BYTES)?;
    if pruned > 0 || released.is_some() {
        tracing::info!(
            pruned,
            released_bytes = released.unwrap_or(0),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "finished rename journals removed"
        );
    }
    Ok(())
}

impl Inventory {
    pub(super) fn prune_finished_operations(&self) -> Result<usize> {
        let _guard = self.mutation_guard()?;
        prune_renames(&self.db.lock().unwrap(), TICK_ROWS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, Inventory) {
        let tmp = tempfile::tempdir().unwrap();
        let inventory = Inventory::open(&tmp.path().join("state")).unwrap();
        (tmp, inventory)
    }

    fn artifact(db: &Connection, key: &str, state: &str, days_ago: i64) {
        db.execute(
            "INSERT INTO artifacts(id,path,state,updated_at,data) VALUES(?1,?1,?2,?3,'{\"root\":\"/r\"}')",
            params![key, state, now() - days_ago * 86400],
        )
        .unwrap();
    }

    fn journal(db: &Connection, source: &str, kind: &str, state: &str, bytes: usize) -> String {
        let key = format!("{source}-{kind}-{state}");
        let op = Operation {
            id: key.clone(),
            artifact: source.into(),
            kind: kind.into(),
            state: state.into(),
            request: serde_json::json!({"files": "x".repeat(bytes)}).to_string(),
            created_at: 1,
            not_before: 0,
            attempts: 1,
            next_retry: 0,
            error: None,
        };
        save_operation(db, &op).unwrap();
        key
    }

    fn keys(db: &Connection) -> std::collections::BTreeSet<String> {
        let mut statement = db.prepare("SELECT id FROM operations").unwrap();
        let rows = statement.query_map([], |row| row.get(0)).unwrap();
        rows.map(|row| row.unwrap()).collect()
    }

    /// Everything a live payload, an unfinished rename or another kind of
    /// operation could still need survives; only settled renames of a payload
    /// long gone are removed.
    fn seed(db: &Connection) -> std::collections::BTreeSet<String> {
        for state in ["deleted", "source_gone"] {
            artifact(db, state, state, 8);
        }
        artifact(db, "recent", "source_gone", 6);
        for state in ["active", "retained", "transferred", "parked_failed"] {
            artifact(db, state, state, 400);
        }
        let mut kept = std::collections::BTreeSet::new();
        for source in [
            "recent",
            "active",
            "retained",
            "transferred",
            "parked_failed",
        ] {
            kept.insert(journal(db, source, "par_restore", "succeeded", 10));
        }
        for state in ["running", "retry", "review"] {
            kept.insert(journal(db, "deleted", "par_restore", state, 10));
        }
        for kind in ["extract", "par_repair", "relocate", "delete"] {
            kept.insert(journal(db, "source_gone", kind, "succeeded", 10));
        }
        kept.insert(journal(
            db,
            "no-such-artifact",
            "par_restore",
            "succeeded",
            10,
        ));
        for source in ["deleted", "source_gone"] {
            for state in ["succeeded", "cancelled", "failed"] {
                journal(db, source, "par_restore", state, 10);
            }
        }
        kept
    }

    #[test]
    fn maintenance_removes_only_settled_renames_of_payloads_long_gone() {
        let (_tmp, inventory) = store();
        let kept = seed(&inventory.db.lock().unwrap());
        inventory.compact().unwrap();
        assert_eq!(keys(&inventory.db.lock().unwrap()), kept);
        assert_eq!(inventory.prune_finished_operations().unwrap(), 0);
    }

    #[test]
    fn opening_clears_the_whole_backlog() {
        let (tmp, inventory) = store();
        let kept = {
            let db = inventory.db.lock().unwrap();
            db.execute("BEGIN", []).unwrap();
            artifact(&db, "live", "active", 400);
            let kept = [journal(&db, "live", "par_restore", "succeeded", 10)].into();
            for index in 0..OPEN_ROWS + TICK_ROWS {
                let source = format!("gone-{index}");
                artifact(&db, &source, "source_gone", 30);
                journal(&db, &source, "par_restore", "succeeded", 10);
            }
            db.execute("COMMIT", []).unwrap();
            kept
        };
        drop(inventory);
        let inventory = Inventory::open(&tmp.path().join("state")).unwrap();
        assert_eq!(keys(&inventory.db.lock().unwrap()), kept);
    }

    #[test]
    fn freed_space_returns_to_the_disk_only_when_it_is_most_of_the_file() {
        let (tmp, inventory) = store();
        let file = tmp.path().join("state/artifacts.sqlite");
        let size = |path: &Path| std::fs::metadata(path).unwrap().len();
        let db = inventory.db.lock().unwrap();
        artifact(&db, "gone", "source_gone", 30);
        artifact(&db, "live", "active", 0);
        journal(&db, "gone", "par_restore", "succeeded", 4_000_000);
        let live = journal(&db, "live", "par_restore", "succeeded", 300_000);
        assert_eq!(reclaim(&db, 1).unwrap(), None, "nothing is free yet");
        assert_eq!(prune_renames(&db, 10).unwrap(), 1);
        assert_eq!(reclaim(&db, i64::MAX).unwrap(), None, "below the minimum");
        assert!(reclaim(&db, 1).unwrap().unwrap() > 3_900_000);
        assert!(size(&file) < 1_000_000, "{}", size(&file));
        assert_eq!(size(&tmp.path().join("state/artifacts.sqlite-wal")), 0);
        assert_eq!(keys(&db), [live].into_iter().collect());
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }
}
