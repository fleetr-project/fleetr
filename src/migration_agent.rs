//! Agent-shell wiring for the migration executor's completed-step
//! dedupe persistence (fleetr#291).
//!
//! [`MigrationExecutor`] is sans-IO: it snapshots its completed-step
//! dedupe state to bytes and restores it, and
//! [`DedupeSnapshotStore`] (fleetr-agent#65) keeps those bytes in one
//! durable file. This module is the shell half that fleetr-agent's
//! module docs left to the integration binary: it picks the path,
//! restores before any migration command is handled, and saves after
//! every call that completes a step, so a restarted agent dedupes
//! re-delivered completed steps instead of re-executing them.
//!
//! Path: `<log_dir>/.fleetr-store/migration-dedupe.snapshot`, next
//! to the metrics snapshot (`crate::metrics::snapshot_path`). The
//! `.fleetr-store` directory is the agent's node-local state area
//! inside the log directory and is exempt from Pod log reclaim, so
//! the file survives both Pod deletion and agent restart.
//!
//! Save cadence: every mutating entry point
//! ([`AgentMigrationExecutor::handle_command`],
//! [`AgentMigrationExecutor::report`],
//! [`AgentMigrationExecutor::connections`],
//! [`AgentMigrationExecutor::tick`]) compares the dedupe snapshot
//! before and after the call and persists it before returning when
//! it changed -- a step completing in a command batch, a report, a
//! connection count, or a tick (drain timeout, lease-proof fence) is
//! durable before the caller acts on the outcome, not only on clean
//! shutdown. Calls that complete nothing write nothing.
//!
//! Failure policy, following the store's typed errors:
//! - A missing file is a fresh start: empty dedupe, no error.
//! - A corrupt or oversized file is logged with its path and the
//!   typed error, dedupe starts empty, and the agent keeps running
//!   (no crash loop). The corrupt file is left in place -- it is
//!   evidence, and nothing is silently discarded -- until the first
//!   completed step's save atomically replaces it.
//! - A failed save is logged (once per distinct error, not per
//!   tick), the in-memory dedupe is kept, and the save is retried on
//!   every later entry point, including the agent tick and shutdown.
//!   Residual risk, stated plainly: a crash while saves keep failing
//!   loses dedupe for steps completed during the outage, so a
//!   re-delivered completed step could re-execute after that
//!   restart. The alternative -- withholding outcomes until the disk
//!   recovers -- stalls a migration mid-fence; the logged error and
//!   [`AgentMigrationExecutor::has_unpersisted_dedupe`] are the
//!   operator signal instead.
//!
//! There is no migration command transport in the agent shell yet
//! (docs/live-migration.md, honest limits): `crate::agent` restores
//! this executor at startup and ticks it every loop iteration, and
//! the transport, when it lands, must deliver commands and reports
//! through these methods rather than a bare [`MigrationExecutor`],
//! or dedupe persistence is bypassed.

use std::path::{Path, PathBuf};

use fleetr_agent::{
    DedupeSnapshotStore, LeaseProof, MigrationCommand, MigrationExecutor, Outcome, Report,
};

use crate::log_store::STORE_DIR;

/// File name of the dedupe snapshot inside `<log_dir>/.fleetr-store/`.
pub const DEDUPE_SNAPSHOT_FILE: &str = "migration-dedupe.snapshot";

/// Where the migration dedupe snapshot lives for an agent with this
/// log directory: the node-local store area, next to the metrics
/// snapshot, exempt from Pod log reclaim.
pub fn dedupe_snapshot_path(log_dir: &Path) -> PathBuf {
    log_dir.join(STORE_DIR).join(DEDUPE_SNAPSHOT_FILE)
}

/// The migration executor as the agent shell owns it: the sans-IO
/// state machine plus its durable dedupe snapshot. One per agent.
pub struct AgentMigrationExecutor {
    executor: MigrationExecutor,
    store: DedupeSnapshotStore,
    /// The in-memory dedupe snapshot differs from the last snapshot
    /// known durable on disk because a step completed (or a save of
    /// such a change failed). Only then is a save attempted, so a
    /// corrupt file is not overwritten before anything completes and
    /// a steady-state tick writes nothing.
    dirty: bool,
    /// Why restore at [`open`](Self::open) did not produce the stored
    /// dedupe (corrupt/oversized/unreadable file), if it did not.
    /// `None` for a fresh start and for a clean restore.
    restore_error: Option<String>,
    /// The most recent save failure, cleared by the next successful
    /// save. Also the log-suppression key: an unchanged error is
    /// logged once, not on every retry.
    persist_error: Option<String>,
}

impl AgentMigrationExecutor {
    /// Open the executor for an agent with this log directory,
    /// restoring completed-step dedupe from disk before any command
    /// is handled. Never fails: a missing file is a fresh start and
    /// a corrupt/oversized/unreadable file is logged, recorded in
    /// [`restore_error`](Self::restore_error), and starts empty, so
    /// a bad snapshot cannot crash-loop the agent.
    pub fn open(log_dir: &Path) -> Self {
        let store = DedupeSnapshotStore::new(dedupe_snapshot_path(log_dir));
        let mut executor = MigrationExecutor::new();
        let restore_error = match store.load() {
            Ok(None) => None,
            Ok(Some(bytes)) => match executor.restore_completed_dedupe(&bytes) {
                Ok(()) => None,
                // `load` validates through this same restore path,
                // so this is unreachable in practice; surface it the
                // same way rather than unwrapping.
                Err(e) => Some(e.to_string()),
            },
            Err(e) => Some(e.to_string()),
        };
        if let Some(e) = &restore_error {
            eprintln!(
                "fleetr agent: WARNING: migration dedupe snapshot at {} could not be \
                 restored ({e}); starting with empty dedupe, so a re-delivered \
                 completed migration step may re-execute. The file is left in place \
                 and the next completed step's save replaces it",
                store.path().display()
            );
        }
        Self {
            executor,
            store,
            dirty: false,
            restore_error,
            persist_error: None,
        }
    }

    /// Deliver a planner command. Persists dedupe before returning
    /// if the command completed a step (e.g. a restore superseding a
    /// queued drain/stop records those steps as completed).
    pub fn handle_command(&mut self, command: MigrationCommand, now_ms: u64) -> Outcome {
        self.mutate(|ex| ex.handle_command(command, now_ms))
    }

    /// Report an action outcome. Persists dedupe before returning
    /// if the report completed the outstanding step.
    pub fn report(&mut self, pod: &str, report: Report, now_ms: u64) -> Outcome {
        self.mutate(|ex| ex.report(pod, report, now_ms))
    }

    /// Report a Pod's open connection count. Persists dedupe before
    /// returning if reaching zero completed a drain.
    pub fn connections(&mut self, pod: &str, open: u64, now_ms: u64) -> Outcome {
        self.mutate(|ex| ex.connections(pod, open, now_ms))
    }

    /// Advance time-based completions (drain deadline, lease-proof
    /// fence). Persists dedupe before returning if the tick
    /// completed a step, and retries a previously failed save even
    /// when it did not -- the agent loop ticks this every iteration,
    /// so a transient save failure heals without waiting for the
    /// next migration step.
    pub fn tick(&mut self, now_ms: u64, lease: LeaseProof) -> Outcome {
        self.mutate(|ex| ex.tick(now_ms, lease))
    }

    /// Retry persisting dedupe if a completed step's save has not
    /// landed yet (shutdown path; the tick already retries). A
    /// no-op when nothing is unpersisted.
    pub fn persist(&mut self) {
        if self.dirty {
            self.save();
        }
    }

    /// Completed-step dedupe entries currently held, restored or
    /// completed since startup.
    pub fn completed_dedupe_len(&self) -> usize {
        self.executor.completed_dedupe_len()
    }

    /// Why the stored snapshot was not restored at startup, if it
    /// was not. `None` means fresh start or clean restore.
    pub fn restore_error(&self) -> Option<&str> {
        self.restore_error.as_deref()
    }

    /// The most recent dedupe save failure, if the last save failed.
    pub fn persist_error(&self) -> Option<&str> {
        self.persist_error.as_deref()
    }

    /// A completed step's dedupe is held only in memory because its
    /// save has not landed: a crash now would lose it. The tick and
    /// shutdown retry the save; see the module docs.
    pub fn has_unpersisted_dedupe(&self) -> bool {
        self.dirty
    }

    /// Run one executor call, then persist if it changed the dedupe
    /// snapshot or an earlier change is still unpersisted.
    fn mutate(&mut self, call: impl FnOnce(&mut MigrationExecutor) -> Outcome) -> Outcome {
        let before = self.executor.snapshot_completed_dedupe();
        let outcome = call(&mut self.executor);
        if self.executor.snapshot_completed_dedupe() != before {
            self.dirty = true;
        }
        self.persist();
        outcome
    }

    fn save(&mut self) {
        match self.store.save_executor(&self.executor) {
            Ok(()) => {
                self.dirty = false;
                if self.persist_error.take().is_some() {
                    eprintln!(
                        "fleetr agent: migration dedupe snapshot at {} persisted again",
                        self.store.path().display()
                    );
                }
            }
            Err(e) => {
                let message = e.to_string();
                if self.persist_error.as_deref() != Some(&message) {
                    eprintln!(
                        "fleetr agent: WARNING: saving migration dedupe snapshot to {} \
                         failed ({message}); dedupe is kept in memory and the save is \
                         retried every tick, but a crash before it lands loses dedupe \
                         for steps completed since the last successful save",
                        self.store.path().display()
                    );
                }
                self.persist_error = Some(message);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::{Disposition, EventKind, MigrationStep};
    use std::sync::atomic::{AtomicU64, Ordering};

    /// A unique scratch log directory, removed on drop.
    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let n = COUNTER.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "fleetr-migration-agent-{}-{name}-{n}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn snapshot_path(&self) -> PathBuf {
            dedupe_snapshot_path(&self.0)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn fence_command() -> MigrationCommand {
        MigrationCommand::new("m1", "web", MigrationStep::FenceSource)
    }

    /// Complete a fence step on `agent` (command + writer-stopped
    /// report), asserting the completion event.
    fn complete_fence(agent: &mut AgentMigrationExecutor) {
        let out = agent.handle_command(fence_command(), 0);
        assert_eq!(out.disposition, Some(Disposition::Accepted));
        let out = agent.report("web", Report::WriterStopped, 1);
        assert_eq!(out.events.len(), 1);
        assert_eq!(out.events[0].kind, EventKind::SourceFenced);
    }

    #[test]
    fn completed_step_persists_and_dedupes_after_restart() {
        let scratch = Scratch::new("restart");
        let mut agent = AgentMigrationExecutor::open(&scratch.0);
        assert_eq!(agent.restore_error(), None, "missing file is a fresh start");
        assert_eq!(agent.completed_dedupe_len(), 0);

        // Dispatch alone completes nothing: no file is written.
        let out = agent.handle_command(fence_command(), 0);
        assert_eq!(out.disposition, Some(Disposition::Accepted));
        assert!(
            !scratch.snapshot_path().exists(),
            "no completion, no snapshot write"
        );

        // The completing report persists before returning.
        let out = agent.report("web", Report::WriterStopped, 1);
        assert_eq!(out.events[0].kind, EventKind::SourceFenced);
        assert!(scratch.snapshot_path().exists());
        assert!(!agent.has_unpersisted_dedupe());
        assert_eq!(agent.persist_error(), None);
        drop(agent);

        // Restart over the same log directory: the re-delivered
        // completed step dedupes instead of re-executing.
        let mut restarted = AgentMigrationExecutor::open(&scratch.0);
        assert_eq!(restarted.restore_error(), None);
        assert_eq!(restarted.completed_dedupe_len(), 1);
        let out = restarted.handle_command(fence_command(), 10);
        assert_eq!(out.disposition, Some(Disposition::Duplicate));
        assert!(out.actions.is_empty(), "completed step must not re-execute");
        assert_eq!(out.events.len(), 1);
        assert_eq!(out.events[0].kind, EventKind::SourceFenced);
    }

    #[test]
    fn tick_completion_persists_without_a_report() {
        let scratch = Scratch::new("tick");
        let mut agent = AgentMigrationExecutor::open(&scratch.0);
        let out = agent.handle_command(
            MigrationCommand::new("m1", "web", MigrationStep::DrainSource { timeout_ms: 100 }),
            0,
        );
        assert_eq!(out.disposition, Some(Disposition::Accepted));
        assert!(!scratch.snapshot_path().exists());

        // The drain deadline completing on a tick is a completion
        // like any other: persisted before the tick returns.
        let out = agent.tick(100, LeaseProof::default());
        assert_eq!(out.events.len(), 1);
        assert_eq!(out.events[0].kind, EventKind::DrainTimeout);
        assert!(scratch.snapshot_path().exists());
        drop(agent);

        let mut restarted = AgentMigrationExecutor::open(&scratch.0);
        assert_eq!(restarted.completed_dedupe_len(), 1);
        let out = restarted.handle_command(
            MigrationCommand::new("m1", "web", MigrationStep::DrainSource { timeout_ms: 100 }),
            200,
        );
        assert_eq!(out.disposition, Some(Disposition::Duplicate));
        assert!(out.actions.is_empty());
    }

    #[test]
    fn corrupt_snapshot_starts_empty_and_is_replaced_by_first_completion() {
        let scratch = Scratch::new("corrupt");
        std::fs::create_dir_all(scratch.snapshot_path().parent().unwrap()).unwrap();
        std::fs::write(scratch.snapshot_path(), b"not a snapshot").unwrap();

        // Corrupt file: error surfaced, empty dedupe, no panic, and
        // the file is left in place (not silently discarded) -- a
        // tick completing nothing must not overwrite it either.
        let mut agent = AgentMigrationExecutor::open(&scratch.0);
        assert!(agent.restore_error().is_some());
        assert_eq!(agent.completed_dedupe_len(), 0);
        agent.tick(0, LeaseProof::default());
        assert_eq!(
            std::fs::read(scratch.snapshot_path()).unwrap(),
            b"not a snapshot"
        );

        // The first completed step's save replaces the corrupt file
        // with a valid snapshot that a restart restores.
        complete_fence(&mut agent);
        assert!(!agent.has_unpersisted_dedupe());
        drop(agent);
        let restarted = AgentMigrationExecutor::open(&scratch.0);
        assert_eq!(restarted.restore_error(), None);
        assert_eq!(restarted.completed_dedupe_len(), 1);
    }

    #[test]
    fn failed_save_is_kept_dirty_and_retried_until_it_lands() {
        let scratch = Scratch::new("save-failure");
        // Block the store directory with a regular file so every
        // save fails: the completion must be kept in memory, marked
        // unpersisted, and retried -- not dropped or panicking.
        std::fs::write(scratch.0.join(STORE_DIR), b"not a directory").unwrap();
        let mut agent = AgentMigrationExecutor::open(&scratch.0);
        complete_fence(&mut agent);
        assert!(agent.has_unpersisted_dedupe());
        assert!(agent.persist_error().is_some());
        assert_eq!(agent.completed_dedupe_len(), 1);

        // Still blocked: a tick retries and stays dirty.
        agent.tick(2, LeaseProof::default());
        assert!(agent.has_unpersisted_dedupe());

        // Unblock: the next tick's retry lands the snapshot and
        // clears the error, with no new completion needed.
        std::fs::remove_file(scratch.0.join(STORE_DIR)).unwrap();
        agent.tick(3, LeaseProof::default());
        assert!(!agent.has_unpersisted_dedupe());
        assert_eq!(agent.persist_error(), None);
        assert!(scratch.snapshot_path().exists());
        drop(agent);

        let restarted = AgentMigrationExecutor::open(&scratch.0);
        assert_eq!(restarted.completed_dedupe_len(), 1);
    }
}
