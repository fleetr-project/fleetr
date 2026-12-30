//! Offline backup and restore of one server's data directory (fleetr#153).
//!
//! A server's durable state is exactly two files in its data directory
//! (see [`crate::server`]): `raft.wal` (Raft hard state, snapshot and log;
//! the store state and the live audit history are derived from it) and
//! `audit.log` (audit records archived out of the MVCC history by
//! compaction). A backup is a directory holding copies of both files plus
//! a `manifest.json` written last, so a backup directory without a
//! manifest is an interrupted backup, never a usable one. The manifest
//! records the format version, the `fleetr` version that wrote it, and
//! each file's size and SHA-256, so restore can refuse a truncated or
//! corrupted copy instead of starting a server on it.
//!
//! Backup and restore are offline operations: the server using the data
//! directory must be stopped. Copying the two files from a running server
//! could pair a WAL from one moment with an audit segment from another
//! (compaction archives audit records before the WAL snapshot that drops
//! them), and no file lock exists to detect that, so this module does not
//! pretend a live copy is consistent. The runbook is
//! docs/upgrade-backup.md.
//!
//! Both directions validate what they wrote by opening it the way a
//! server would ([`FileWal`], [`FileAudit`] and a [`Replica`] over them,
//! which decodes the snapshot image), and neither overwrites: backup
//! refuses an existing output directory and restore refuses a non-empty
//! data directory, so a typo cannot destroy the only copy of a cluster.

use fleetr_store::replica::{FileWal, Replica};
use fleetr_store::FileAudit;
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{self, Write};
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

/// The two files that make up a server's durable state, in copy order.
const FILES: [&str; 2] = ["raft.wal", "audit.log"];
const MANIFEST: &str = "manifest.json";
/// Backup format version recorded in the manifest. Bump on any change to
/// the file set or manifest shape; restore refuses other versions.
const FORMAT: u64 = 1;

/// What a backup or restore moved, for the operator-facing summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Size of each state file, in [`FILES`] order.
    pub file_bytes: [u64; 2],
    /// The `fleetr` version recorded in the manifest (the writing binary
    /// for a backup, the recorded one for a restore).
    pub fleetr_version: String,
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Write `bytes` to `path` and fsync the file and its parent directory, so
/// a completed backup/restore survives power loss, not just process exit.
fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = fs::File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Open `dir`'s state files the way a server would, decoding the snapshot
/// image, without serving anything. The Raft config is a placeholder (one
/// voter): opening only replays local state, it neither elects nor
/// commits, so the real membership is not needed to prove the files parse.
/// Opening may truncate a torn final record, exactly as server startup
/// would, which is why this runs on the copies, never on the source.
fn validate(dir: &Path) -> io::Result<()> {
    let wal = FileWal::open(dir.join(FILES[0]))?;
    let audit = FileAudit::open(dir.join(FILES[1]))?;
    let cfg = fleetr_raft::Config {
        id: 1,
        voters: vec![1],
        election_ticks: 20,
        heartbeat_ticks: 3,
        seed: 1,
    };
    Replica::open_with_audit(cfg, wal, audit).map(|_| ())
}

/// Copy the state files of the stopped server in `data_dir` into a new
/// backup directory `out`, validate the copies, and write the manifest
/// last. On any failure the partial backup directory is removed.
pub fn backup(data_dir: &Path, out: &Path) -> io::Result<Report> {
    if out.exists() {
        return Err(invalid(format!(
            "backup directory {} already exists; refusing to overwrite it",
            out.display()
        )));
    }
    // Read the source before creating anything: a missing WAL (wrong
    // --data-dir, or a server that never started) fails without litter.
    // audit.log is created by server startup too, but a data directory
    // from before audit archiving may lack it; that is an empty segment.
    let wal = fs::read(data_dir.join(FILES[0])).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "cannot read {} (is this a stopped server's data directory?): {e}",
                data_dir.join(FILES[0]).display()
            ),
        )
    })?;
    if wal.is_empty() {
        return Err(invalid(format!(
            "{} is empty; there is no state to back up",
            data_dir.join(FILES[0]).display()
        )));
    }
    let audit = match fs::read(data_dir.join(FILES[1])) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(e),
    };
    let contents = [wal, audit];

    let write = |out: &Path| -> io::Result<Report> {
        fs::create_dir_all(out)?;
        for (name, bytes) in FILES.iter().zip(&contents) {
            write_durable(&out.join(name), bytes)?;
        }
        validate(out)?;
        // Validation opens the copies the way server startup would, which
        // truncates a torn final record (a crash mid-append) in place. The
        // manifest must describe the validated copies actually left in the
        // backup directory, not the pre-validation source bytes, or restore
        // would refuse its own backup of a crashed server.
        let contents = [fs::read(out.join(FILES[0]))?, fs::read(out.join(FILES[1]))?];
        let version = env!("CARGO_PKG_VERSION").to_string();
        let manifest = serde_json::json!({
            "format": FORMAT,
            "fleetr_version": version,
            "files": FILES.iter().zip(&contents).map(|(name, bytes)| {
                serde_json::json!({
                    "name": name,
                    "bytes": bytes.len(),
                    "sha256": sha256_hex(bytes),
                })
            }).collect::<Vec<_>>(),
        });
        // Manifest last: its presence marks a complete, validated backup.
        write_durable(
            &out.join(MANIFEST),
            format!("{}\n", serde_json::to_string_pretty(&manifest)?).as_bytes(),
        )?;
        Ok(Report {
            file_bytes: [contents[0].len() as u64, contents[1].len() as u64],
            fleetr_version: version,
        })
    };
    write(out).inspect_err(|_| {
        let _ = fs::remove_dir_all(out);
    })
}

/// Read and check `backup_dir`'s manifest, returning the recorded version
/// and the verified file contents in [`FILES`] order. Nothing is written.
fn read_backup(backup_dir: &Path) -> io::Result<(String, [Vec<u8>; 2])> {
    let text = fs::read_to_string(backup_dir.join(MANIFEST)).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!(
                "cannot read {} (not a complete backup directory?): {e}",
                backup_dir.join(MANIFEST).display()
            ),
        )
    })?;
    let manifest: serde_json::Value =
        serde_json::from_str(&text).map_err(|e| invalid(format!("bad {MANIFEST}: {e}")))?;
    let format = manifest["format"].as_u64().unwrap_or(0);
    if format != FORMAT {
        return Err(invalid(format!(
            "backup format {format} is not supported by this binary (format {FORMAT}); \
             restore with the fleetr version that wrote the backup"
        )));
    }
    let version = manifest["fleetr_version"]
        .as_str()
        .unwrap_or("unknown")
        .to_string();
    let listed = manifest["files"]
        .as_array()
        .ok_or_else(|| invalid(format!("bad {MANIFEST}: no files list")))?;
    let mut contents: [Vec<u8>; 2] = [Vec::new(), Vec::new()];
    for (i, name) in FILES.iter().enumerate() {
        let entry = listed
            .iter()
            .find(|e| e["name"].as_str() == Some(name))
            .ok_or_else(|| invalid(format!("bad {MANIFEST}: {name} not listed")))?;
        let bytes = fs::read(backup_dir.join(name))?;
        if entry["bytes"].as_u64() != Some(bytes.len() as u64)
            || entry["sha256"].as_str() != Some(sha256_hex(&bytes).as_str())
        {
            return Err(invalid(format!(
                "{name} in {} does not match the manifest (size or SHA-256); \
                 the backup is truncated or corrupted, refusing to restore it",
                backup_dir.display()
            )));
        }
        contents[i] = bytes;
    }
    Ok((version, contents))
}

/// Restore the backup in `backup_dir` into `data_dir`, which must not
/// exist yet or must be empty: restore never overwrites existing state.
/// The restored files are validated the way server startup would open
/// them; on any failure a data directory this call created is removed.
pub fn restore(backup_dir: &Path, data_dir: &Path) -> io::Result<Report> {
    let (version, contents) = read_backup(backup_dir)?;
    let created = !data_dir.exists();
    if !created {
        let mut entries = fs::read_dir(data_dir)?;
        if entries.next().is_some() {
            return Err(invalid(format!(
                "data directory {} is not empty; refusing to overwrite existing state \
                 (move it aside first if it is really disposable)",
                data_dir.display()
            )));
        }
    }
    let write = |data_dir: &Path| -> io::Result<Report> {
        fs::create_dir_all(data_dir)?;
        for (name, bytes) in FILES.iter().zip(&contents) {
            write_durable(&data_dir.join(name), bytes)?;
        }
        validate(data_dir)?;
        // As in backup(), validation may truncate a torn final record in
        // place; report the sizes actually left in the data directory.
        Ok(Report {
            file_bytes: [
                fs::metadata(data_dir.join(FILES[0]))?.len(),
                fs::metadata(data_dir.join(FILES[1]))?.len(),
            ],
            fleetr_version: version,
        })
    };
    write(data_dir).inspect_err(|_| {
        if created {
            let _ = fs::remove_dir_all(data_dir);
        }
    })
}

/// A fresh empty directory under the system temp dir for tests.
#[cfg(test)]
pub(crate) fn test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "fleetr-backup-{name}-{}-{}",
        std::process::id(),
        crate::server::now_ms()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_store::replica::Wal;
    use fleetr_store::{AuditOp, AuditQuery, AuditRecord, AuditSegment};

    /// A data directory holding a WAL with one snapshot-less hard state and
    /// an audit segment with one archived record, written through the real
    /// file formats.
    fn make_data_dir(name: &str) -> PathBuf {
        let dir = test_dir(name);
        let mut wal = FileWal::open(dir.join("raft.wal")).unwrap();
        wal.save_hard_state(fleetr_raft::HardState {
            term: 7,
            voted_for: Some(2),
        })
        .unwrap();
        drop(wal);
        let mut audit = FileAudit::open(dir.join("audit.log")).unwrap();
        audit
            .append(&[AuditRecord {
                revision: 3,
                key: b"Deployment/web".to_vec(),
                op: AuditOp::Put,
                actor: "admin".into(),
                reason: Some("test".into()),
                time_ms: 42,
                denial: None,
            }])
            .unwrap();
        drop(audit);
        dir
    }

    #[test]
    fn backup_then_restore_round_trips_state_and_audit() {
        let src = make_data_dir("round-trip-src");
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = backup(&src, &out).unwrap();
        assert_eq!(report.fleetr_version, env!("CARGO_PKG_VERSION"));
        assert!(report.file_bytes[0] > 0 && report.file_bytes[1] > 0);

        let restored = src.with_file_name(format!(
            "{}-restored",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = restore(&out, &restored).unwrap();
        assert_eq!(
            report.file_bytes[0],
            fs::metadata(restored.join("raft.wal")).unwrap().len()
        );

        // The restored files parse as the state that was backed up: same
        // hard state, same archived audit record. A restore that dropped
        // or swapped a file fails here, not just on byte counts.
        let wal = FileWal::open(restored.join("raft.wal")).unwrap();
        assert_eq!(
            wal.load().0,
            fleetr_raft::HardState {
                term: 7,
                voted_for: Some(2)
            }
        );
        let audit = FileAudit::open(restored.join("audit.log")).unwrap();
        assert_eq!(audit.len(), 1);
        let records = audit.query(&AuditQuery::default()).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].actor, "admin");
        assert_eq!(records[0].key, b"Deployment/web");
    }

    #[test]
    fn backup_of_crashed_server_with_torn_tails_restores() {
        // A crash mid-append leaves a torn final frame in both files.
        // Backup validation truncates those tails in the copies, so the
        // manifest must hash the truncated copies; hashing the source
        // bytes instead makes restore refuse its own backup.
        let src = make_data_dir("torn-src");
        for name in FILES {
            let path = src.join(name);
            let mut bytes = fs::read(&path).unwrap();
            bytes.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 90, 1, 2, 3]);
            fs::write(&path, &bytes).unwrap();
        }
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = backup(&src, &out).unwrap();
        for (i, name) in FILES.iter().enumerate() {
            assert_eq!(
                report.file_bytes[i],
                fs::metadata(out.join(name)).unwrap().len(),
                "report must describe the validated copy of {name}"
            );
        }

        let restored = src.with_file_name(format!(
            "{}-restored",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = restore(&out, &restored).unwrap();
        for (i, name) in FILES.iter().enumerate() {
            assert_eq!(
                report.file_bytes[i],
                fs::metadata(restored.join(name)).unwrap().len()
            );
        }
        // The pre-crash state survives: torn tails dropped, records intact.
        let wal = FileWal::open(restored.join("raft.wal")).unwrap();
        assert_eq!(
            wal.load().0,
            fleetr_raft::HardState {
                term: 7,
                voted_for: Some(2)
            }
        );
        let audit = FileAudit::open(restored.join("audit.log")).unwrap();
        assert_eq!(audit.len(), 1);
        let records = audit.query(&AuditQuery::default()).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].actor, "admin");
    }

    #[test]
    fn backup_refuses_existing_output_and_missing_wal() {
        let src = make_data_dir("refuse-src");
        let err = backup(&src, &src).unwrap_err();
        assert!(err.to_string().contains("already exists"), "{err}");

        let empty = test_dir("refuse-empty");
        let out = empty.join("backup");
        let err = backup(&empty, &out).unwrap_err();
        assert!(err.to_string().contains("raft.wal"), "{err}");
        assert!(!out.exists(), "failed backup left a partial directory");
    }

    #[test]
    fn restore_refuses_corrupt_backup_and_nonempty_target() {
        let src = make_data_dir("corrupt-src");
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        backup(&src, &out).unwrap();

        // Flip a byte in the backed-up WAL: the manifest hash must catch
        // it before anything is written to the target.
        let wal_path = out.join("raft.wal");
        let mut bytes = fs::read(&wal_path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        fs::write(&wal_path, &bytes).unwrap();
        let target = src.with_file_name(format!(
            "{}-target",
            src.file_name().unwrap().to_string_lossy()
        ));
        let err = restore(&out, &target).unwrap_err();
        assert!(err.to_string().contains("SHA-256"), "{err}");
        assert!(!target.exists(), "corrupt restore created the target");

        // A directory without a manifest is not a backup.
        let err = restore(&src, &target).unwrap_err();
        assert!(err.to_string().contains("manifest.json"), "{err}");

        // Restore never overwrites a non-empty data directory.
        let err = restore(&out, &src).unwrap_err();
        assert!(
            err.to_string().contains("SHA-256") || err.to_string().contains("not empty"),
            "{err}"
        );
    }

    #[test]
    fn restore_refuses_nonempty_target_even_for_a_good_backup() {
        let src = make_data_dir("nonempty-src");
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        backup(&src, &out).unwrap();
        let err = restore(&out, &src).unwrap_err();
        assert!(err.to_string().contains("not empty"), "{err}");
        // The existing state is untouched.
        assert!(src.join("raft.wal").exists());
    }
}
