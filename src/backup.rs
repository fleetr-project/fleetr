//! Offline backup and restore of one server's data directory (fleetr#153).
//!
//! A server's durable state is two files in its data directory
//! (see [`crate::server`]): `raft.wal` (Raft hard state, snapshot and log;
//! the store state and the live audit history are derived from it) and
//! `audit.log` (audit records archived out of the MVCC history by
//! compaction). A signing server also holds the issued-leaf serial
//! registries (`pod-csr-registry.json`, `service-csr-registry.json`;
//! see [`crate::pod_csr`] and [`crate::service_csr`]), which revocation
//! needs to find leaves issued before the backup. A backup is a
//! directory holding copies of the state files, of each registry file
//! present in the data directory, plus a `manifest.json` written last,
//! so a backup directory without a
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
/// The issued-leaf serial registry snapshots a signing server may hold,
/// in copy order. Optional in both directions: a server without the CA
/// has neither, and a backup written before format 2 lists neither.
const REGISTRY_FILES: [&str; 2] = [
    crate::pod_csr::REGISTRY_FILE,
    crate::service_csr::REGISTRY_FILE,
];
const MANIFEST: &str = "manifest.json";
/// Backup format version recorded in the manifest. Bump on any change to
/// the file set or manifest shape. Restore accepts this version and
/// format 1 (state files only, no registry entries) and refuses others.
const FORMAT: u64 = 2;

/// What a backup or restore moved, for the operator-facing summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    /// Size of each state file, in [`FILES`] order.
    pub file_bytes: [u64; 2],
    /// Size of each registry snapshot carried, in [`REGISTRY_FILES`]
    /// order; `None` when the backup holds no such file.
    pub registry_bytes: [Option<u64>; 2],
    /// The `fleetr` version recorded in the manifest (the writing binary
    /// for a backup, the recorded one for a restore).
    pub fleetr_version: String,
}

/// Operator-facing fragment naming the registry snapshots a backup or
/// restore carried, e.g. `, pod-csr-registry.json 123 bytes`; empty
/// when it carried none, so the summary line is unchanged for a server
/// that never signed.
pub fn registry_summary(report: &Report) -> String {
    REGISTRY_FILES
        .iter()
        .zip(&report.registry_bytes)
        .filter_map(|(name, bytes)| bytes.map(|b| format!(", {name} {b} bytes")))
        .collect()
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
    write_durable_mode(path, bytes, false)
}

/// [`write_durable`] with `owner_only` tightening the file to mode 0600
/// before any bytes land, matching how the registry hosts persist their
/// snapshots (the serial registries are not world-readable state).
fn write_durable_mode(path: &Path, bytes: &[u8], owner_only: bool) -> io::Result<()> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    if owner_only {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let f = opts.open(path)?;
    // `mode` only applies at creation; tighten a pre-existing file too.
    #[cfg(unix)]
    if owner_only {
        use std::os::unix::fs::PermissionsExt;
        f.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    let mut f = f;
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
    // Registry snapshots are copied byte-for-byte when present; a
    // missing one is a server that never signed that leaf kind, not an
    // error. Their content is not decoded here: a corrupt snapshot
    // fails server startup loudly either way, and refusing the whole
    // backup over it would also block recovering the WAL.
    let mut registries: [Option<Vec<u8>>; 2] = [None, None];
    for (slot, name) in registries.iter_mut().zip(&REGISTRY_FILES) {
        match fs::read(data_dir.join(name)) {
            Ok(bytes) => *slot = Some(bytes),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }

    let write = |out: &Path| -> io::Result<Report> {
        fs::create_dir_all(out)?;
        for (name, bytes) in FILES.iter().zip(&contents) {
            write_durable(&out.join(name), bytes)?;
        }
        for (name, bytes) in REGISTRY_FILES.iter().zip(&registries) {
            if let Some(bytes) = bytes {
                write_durable_mode(&out.join(name), bytes, true)?;
            }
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
            "files": FILES.iter().zip(&contents)
                .map(|(name, bytes)| (name, Some(bytes)))
                .chain(REGISTRY_FILES.iter().zip(&registries)
                    .map(|(name, bytes)| (name, bytes.as_ref())))
                .filter_map(|(name, bytes)| bytes.map(|bytes| serde_json::json!({
                    "name": name,
                    "bytes": bytes.len(),
                    "sha256": sha256_hex(bytes),
                })))
                .collect::<Vec<_>>(),
        });
        // Manifest last: its presence marks a complete, validated backup.
        write_durable(
            &out.join(MANIFEST),
            format!("{}\n", serde_json::to_string_pretty(&manifest)?).as_bytes(),
        )?;
        Ok(Report {
            file_bytes: [contents[0].len() as u64, contents[1].len() as u64],
            registry_bytes: registries
                .each_ref()
                .map(|bytes| bytes.as_ref().map(|b| b.len() as u64)),
            fleetr_version: version,
        })
    };
    write(out).inspect_err(|_| {
        let _ = fs::remove_dir_all(out);
    })
}

/// Read and check `backup_dir`'s manifest, returning the recorded
/// version, the verified state contents in [`FILES`] order and the
/// verified registry snapshots in [`REGISTRY_FILES`] order (`None`
/// where the backup carries none, as every format 1 backup does).
/// Nothing is written.
/// What [`read_backup`] returns: recorded version, state contents,
/// registry snapshots.
type BackupContents = (String, [Vec<u8>; 2], [Option<Vec<u8>>; 2]);

fn read_backup(backup_dir: &Path) -> io::Result<BackupContents> {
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
    if format != FORMAT && format != 1 {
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
    // Verify one listed file against its manifest entry. A name listed
    // twice is a manifest no backup wrote; refuse rather than guess
    // which entry describes the file.
    let verified = |name: &str| -> io::Result<Option<Vec<u8>>> {
        let mut entries = listed.iter().filter(|e| e["name"].as_str() == Some(name));
        let Some(entry) = entries.next() else {
            return Ok(None);
        };
        if entries.next().is_some() {
            return Err(invalid(format!(
                "bad {MANIFEST}: {name} listed more than once"
            )));
        }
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
        Ok(Some(bytes))
    };
    let mut contents: [Vec<u8>; 2] = [Vec::new(), Vec::new()];
    for (i, name) in FILES.iter().enumerate() {
        contents[i] =
            verified(name)?.ok_or_else(|| invalid(format!("bad {MANIFEST}: {name} not listed")))?;
    }
    let mut registries: [Option<Vec<u8>>; 2] = [None, None];
    for (slot, name) in registries.iter_mut().zip(&REGISTRY_FILES) {
        *slot = verified(name)?;
    }
    Ok((version, contents, registries))
}

/// Restore the backup in `backup_dir` into `data_dir`, which must not
/// exist yet or must be empty: restore never overwrites existing state.
/// The restored files are validated the way server startup would open
/// them; on any failure a data directory this call created is removed.
pub fn restore(backup_dir: &Path, data_dir: &Path) -> io::Result<Report> {
    let (version, contents, registries) = read_backup(backup_dir)?;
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
        for (name, bytes) in REGISTRY_FILES.iter().zip(&registries) {
            if let Some(bytes) = bytes {
                write_durable_mode(&data_dir.join(name), bytes, true)?;
            }
        }
        validate(data_dir)?;
        // As in backup(), validation may truncate a torn final record in
        // place; report the sizes actually left in the data directory.
        Ok(Report {
            file_bytes: [
                fs::metadata(data_dir.join(FILES[0]))?.len(),
                fs::metadata(data_dir.join(FILES[1]))?.len(),
            ],
            registry_bytes: registries
                .each_ref()
                .map(|bytes| bytes.as_ref().map(|b| b.len() as u64)),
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

    #[test]
    fn backup_then_restore_preserves_both_registries_byte_for_byte() {
        let src = make_data_dir("registry-src");
        // Distinct contents per registry, so a swap or a dropped file
        // fails the byte comparison, not just a presence check.
        let pod = br#"{"format":1,"records":[{"identity":"pod.web.r3","serial":"7","node":"node1","not_after_ms":42}]}
"#;
        let service = br#"{"format":1,"records":[]}
"#;
        fs::write(src.join(REGISTRY_FILES[0]), pod).unwrap();
        fs::write(src.join(REGISTRY_FILES[1]), service).unwrap();

        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = backup(&src, &out).unwrap();
        assert_eq!(
            report.registry_bytes,
            [Some(pod.len() as u64), Some(service.len() as u64)]
        );
        assert_eq!(fs::read(out.join(REGISTRY_FILES[0])).unwrap(), pod);
        assert_eq!(fs::read(out.join(REGISTRY_FILES[1])).unwrap(), service);

        let restored = src.with_file_name(format!(
            "{}-restored",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = restore(&out, &restored).unwrap();
        assert_eq!(
            report.registry_bytes,
            [Some(pod.len() as u64), Some(service.len() as u64)]
        );
        assert_eq!(fs::read(restored.join(REGISTRY_FILES[0])).unwrap(), pod);
        assert_eq!(fs::read(restored.join(REGISTRY_FILES[1])).unwrap(), service);
        // Restored registries keep the owner-only mode the hosts write.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for name in REGISTRY_FILES {
                let mode = fs::metadata(restored.join(name))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600, "{name} restored with mode {mode:o}");
            }
        }
    }

    #[test]
    fn backup_without_registries_and_format1_backup_still_restore() {
        // No registry files in the data directory: backup carries none
        // and restore writes none, exactly as before fleetr#314.
        let src = make_data_dir("no-registry-src");
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = backup(&src, &out).unwrap();
        assert_eq!(report.registry_bytes, [None, None]);
        let restored = src.with_file_name(format!(
            "{}-restored",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = restore(&out, &restored).unwrap();
        assert_eq!(report.registry_bytes, [None, None]);
        for name in REGISTRY_FILES {
            assert!(!restored.join(name).exists(), "{name} appeared");
        }

        // A format 1 manifest (written before registries were carried)
        // restores the same way: missing registry entries are not an
        // error.
        let manifest_path = out.join(MANIFEST);
        let mut manifest: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
        manifest["format"] = serde_json::json!(1);
        fs::write(
            &manifest_path,
            format!("{}\n", serde_json::to_string_pretty(&manifest).unwrap()),
        )
        .unwrap();
        let restored1 = src.with_file_name(format!(
            "{}-restored1",
            src.file_name().unwrap().to_string_lossy()
        ));
        let report = restore(&out, &restored1).unwrap();
        assert_eq!(report.registry_bytes, [None, None]);
        assert!(restored1.join("raft.wal").exists());
    }

    #[test]
    fn restore_refuses_a_corrupt_registry_copy() {
        let src = make_data_dir("corrupt-registry-src");
        fs::write(src.join(REGISTRY_FILES[0]), b"{}\n").unwrap();
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        backup(&src, &out).unwrap();
        // Tamper with the backed-up registry: the manifest hash must
        // refuse the restore before anything is written, like the WAL.
        fs::write(out.join(REGISTRY_FILES[0]), b"{\"format\":9}\n").unwrap();
        let target = src.with_file_name(format!(
            "{}-target",
            src.file_name().unwrap().to_string_lossy()
        ));
        let err = restore(&out, &target).unwrap_err();
        assert!(err.to_string().contains("SHA-256"), "{err}");
        assert!(!target.exists(), "corrupt restore created the target");
    }

    #[test]
    fn restore_refuses_duplicate_or_missing_listed_registry() {
        let src = make_data_dir("dup-registry-src");
        fs::write(src.join(REGISTRY_FILES[0]), b"{}\n").unwrap();
        let out = src.with_file_name(format!(
            "{}-backup",
            src.file_name().unwrap().to_string_lossy()
        ));
        backup(&src, &out).unwrap();
        let target = src.with_file_name(format!(
            "{}-target",
            src.file_name().unwrap().to_string_lossy()
        ));

        // The registry file deleted from the backup: listed but absent
        // is corruption, not the format 1 "not carried" case.
        fs::remove_file(out.join(REGISTRY_FILES[0])).unwrap();
        assert!(restore(&out, &target).is_err());
        assert!(!target.exists());

        // A manifest listing the registry twice is refused rather than
        // resolved by picking an entry.
        fs::write(out.join(REGISTRY_FILES[0]), b"{}\n").unwrap();
        let manifest_path = out.join(MANIFEST);
        let mut manifest: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
        let entry = manifest["files"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"].as_str() == Some(REGISTRY_FILES[0]))
            .unwrap()
            .clone();
        manifest["files"].as_array_mut().unwrap().push(entry);
        fs::write(
            &manifest_path,
            format!("{}\n", serde_json::to_string_pretty(&manifest).unwrap()),
        )
        .unwrap();
        let err = restore(&out, &target).unwrap_err();
        assert!(err.to_string().contains("more than once"), "{err}");
        assert!(!target.exists());
    }
}
