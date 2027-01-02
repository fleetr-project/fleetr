//! Host side of Service leaf issuance (fleetr#308): install the
//! `fleetr-api` Service CSR issuer in a server that has the cluster
//! CA available, and persist its issued-serial registry in the
//! server's data directory so revocation can still find serials
//! after a restart. This mirrors the Pod leaf host
//! ([`crate::pod_csr`], fleetr#306) in every respect that matters:
//! the same credentials directory decides whether this server signs
//! at all ([`crate::server::NodeConfig::csr_creds`] names it;
//! `fleetr server` passes its `--creds` directory and `fleetr dev`
//! its own directory, which always holds the CA it generated), a
//! directory without `ca.pem` installs no issuer and the Service
//! CSR route keeps answering `Unavailable`, and a `ca.pem` that is
//! present but unusable, or for a different CA than the one the
//! server's TLS trusts, fails startup loudly instead of silently
//! not issuing. Both issuers therefore come up together, or neither
//! does.
//!
//! The registry snapshot (`service-csr-registry.json` in the data
//! directory, mode 0600) is the shell-owned encoding of
//! `ServiceCsrIssuer::snapshot`. It is restored before the issuer is
//! installed: a missing file starts empty, a corrupt one fails
//! startup (never silently dropped — starting empty would forget
//! serials revocation may still need). After startup the snapshot
//! is re-persisted whenever it changes, checked on a bounded
//! cadence ([`PERSIST_INTERVAL`], driven from the server tick task)
//! and once more on graceful shutdown, each write going to a temp
//! file in the same directory, fsynced, renamed over the snapshot,
//! with the directory fsynced after the rename.
//!
//! Crash window: a leaf issued after the last persisted snapshot
//! and before a crash is not in the restored registry, so
//! revocation cannot find its serial. The window is at most
//! [`PERSIST_INTERVAL`] of issuance, and the leaf itself is valid
//! for at most one hour
//! (`fleetr_api::service_csr::SERVICE_LEAF_VALIDITY`), which bounds
//! how long such a leaf can stay presentable while unrevoked.
//!
//! shortcut: the registry is per-member and is not replicated
//! between members, so a member that never signed a leaf cannot
//! revoke it. The offline backup format (fleetr#153) does carry the
//! snapshot (fleetr#314), so a restore onto a fresh data directory
//! keeps the serials that member issued. The per-member bound is the
//! one-hour leaf validity above; replicating the registry is a later
//! child if revocation ever needs to outlive that bound.

use fleetr_api::service_csr::{IssuedServiceLeafSnapshot, ServiceCsrIssuer};
use fleetr_pki::{Ca, PodIdentity, ServiceIdentity};
use serde::{Deserialize, Serialize};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Registry snapshot file name inside the server data directory.
pub const REGISTRY_FILE: &str = "service-csr-registry.json";

/// How often the server tick task checks whether the registry
/// snapshot changed and persists it. Bounds the crash window
/// described in the module docs.
pub const PERSIST_INTERVAL: Duration = Duration::from_secs(1);

/// On-disk format version. Bump on any shape change; a snapshot with
/// another version is corrupt as far as this binary is concerned and
/// fails startup rather than being guessed at.
const FORMAT: u64 = 1;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotFile {
    format: u64,
    records: Vec<Record>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    /// Canonical `svc.<name>` Service identity.
    service: String,
    /// Canonical `pod.<name>.r<create_revision>` identity of the
    /// endpoint incarnation the leaf was issued to.
    pod: String,
    /// Leaf serial as a decimal string: serials are `u128`, wider
    /// than a JSON number this crate can round-trip.
    serial: String,
    /// Agent identity (Node name) the leaf was issued to.
    node: String,
    /// Leaf expiry, milliseconds since the Unix epoch.
    not_after_ms: u64,
}

fn invalid(path: &Path, why: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "Service CSR registry snapshot {} is corrupt: {why}; \
             refusing to start with an empty registry \
             (repair or remove the file to proceed)",
            path.display()
        ),
    )
}

fn encode(records: &[IssuedServiceLeafSnapshot]) -> io::Result<Vec<u8>> {
    let file = SnapshotFile {
        format: FORMAT,
        records: records
            .iter()
            .map(|r| {
                let not_after_ms = r
                    .leaf
                    .not_after
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            "issued Service leaf expires before the Unix epoch",
                        )
                    })?;
                Ok(Record {
                    service: r.service.to_string(),
                    pod: r.pod.to_string(),
                    serial: r.leaf.serial.to_string(),
                    node: r.leaf.node.clone(),
                    not_after_ms,
                })
            })
            .collect::<io::Result<Vec<_>>>()?,
    };
    let mut bytes = serde_json::to_vec(&file).map_err(io::Error::other)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn decode(path: &Path, bytes: &[u8]) -> io::Result<Vec<IssuedServiceLeafSnapshot>> {
    let file: SnapshotFile = serde_json::from_slice(bytes).map_err(|e| invalid(path, e))?;
    if file.format != FORMAT {
        return Err(invalid(
            path,
            format!(
                "format {} is not supported (expected {FORMAT})",
                file.format
            ),
        ));
    }
    file.records
        .into_iter()
        .map(|r| {
            let service = ServiceIdentity::from_str(&r.service)
                .map_err(|_| invalid(path, format!("bad Service identity {:?}", r.service)))?;
            let pod = PodIdentity::from_str(&r.pod)
                .map_err(|_| invalid(path, format!("bad Pod identity {:?}", r.pod)))?;
            // Canonical decimal only, and never zero: a serial names
            // one issued leaf, so anything else is not a snapshot
            // this host wrote.
            let serial: u128 = r
                .serial
                .parse()
                .map_err(|_| invalid(path, format!("bad serial {:?}", r.serial)))?;
            if serial == 0 || serial.to_string() != r.serial {
                return Err(invalid(path, format!("bad serial {:?}", r.serial)));
            }
            if r.node.is_empty() {
                return Err(invalid(path, "record with an empty node"));
            }
            Ok(IssuedServiceLeafSnapshot {
                service,
                pod,
                leaf: fleetr_api::service_csr::IssuedServiceLeaf {
                    serial,
                    node: r.node,
                    not_after: UNIX_EPOCH + Duration::from_millis(r.not_after_ms),
                },
            })
        })
        .collect()
}

/// Load the persisted snapshot at `path`: missing is an empty
/// registry (first start with an issuer), anything unreadable or
/// undecodable is an error the caller must not paper over.
fn load(path: &Path) -> io::Result<Vec<IssuedServiceLeafSnapshot>> {
    match std::fs::read(path) {
        Ok(bytes) => decode(path, &bytes),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(io::Error::new(
            e.kind(),
            format!(
                "cannot read Service CSR registry snapshot {}: {e}",
                path.display()
            ),
        )),
    }
}

/// Write `bytes` to `path` durably and owner-only: temp file in the
/// same directory (mode 0600), fsync, rename over `path`, fsync the
/// directory, so a crash leaves either the old snapshot or the new
/// one, never a torn file.
fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp)?;
        // `mode` only applies at creation; tighten a leftover temp too.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

struct Store {
    path: PathBuf,
    /// Bytes last known durable at `path`; `None` until the first
    /// persist, so startup always writes the restored snapshot back
    /// (proving the path writable before any leaf is issued).
    persisted: Option<Vec<u8>>,
    last_check: Option<SystemTime>,
    /// A persist failure was already logged; log again only after a
    /// success, so a full disk does not spam once per interval.
    failure_logged: bool,
}

/// The installed Service CSR issuer plus its registry persistence.
/// The server holds one when the CA is available, installs
/// [`ServiceCsrHost::issuer`] on the API server, and drives
/// [`ServiceCsrHost::persist`] from its tick task.
pub struct ServiceCsrHost {
    issuer: Arc<ServiceCsrIssuer>,
    store: Mutex<Store>,
}

impl ServiceCsrHost {
    /// Build the issuer from `ca`, restore the registry snapshot in
    /// `data_dir` into it, and persist the restored snapshot back
    /// durably. Any failure — corrupt snapshot, a snapshot the
    /// issuer refuses (duplicate serial, over the per-holder cap),
    /// or an unwritable data directory — is an error: the caller
    /// fails startup rather than issuing leaves it cannot record.
    pub fn new(ca: Ca, data_dir: &Path, now: SystemTime) -> io::Result<ServiceCsrHost> {
        let path = data_dir.join(REGISTRY_FILE);
        let records = load(&path)?;
        let issuer = ServiceCsrIssuer::new(ca);
        issuer
            .restore(records, now)
            .map_err(|e| invalid(&path, e))?;
        let host = ServiceCsrHost {
            issuer: Arc::new(issuer),
            store: Mutex::new(Store {
                path,
                persisted: None,
                last_check: None,
                failure_logged: false,
            }),
        };
        host.persist_now(now)?;
        Ok(host)
    }

    /// The issuer to install on the API server; the same `Arc` this
    /// host persists snapshots from, so what the route records is
    /// what reaches disk.
    pub fn issuer(&self) -> Arc<ServiceCsrIssuer> {
        self.issuer.clone()
    }

    /// Persist the snapshot if it changed, at most once per
    /// [`PERSIST_INTERVAL`]. Called from the server tick task.
    /// Failures are logged once per failure streak and retried on
    /// the next interval: issuance already happened, so stopping the
    /// server would not un-issue the leaf, but the operator must see
    /// that the registry is not reaching disk.
    pub fn persist(&self, now: SystemTime) {
        {
            let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(last) = store.last_check {
                if now.duration_since(last).unwrap_or_default() < PERSIST_INTERVAL {
                    return;
                }
            }
            store.last_check = Some(now);
        }
        if let Err(e) = self.persist_now(now) {
            let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
            if !store.failure_logged {
                store.failure_logged = true;
                eprintln!(
                    "fleetr server: persisting the Service CSR registry to {} failed: {e}; \
                     issued serials are only in memory until this succeeds",
                    store.path.display()
                );
            }
        }
    }

    /// Persist the current snapshot now if it differs from what is
    /// durable, regardless of the cadence. Startup and graceful
    /// shutdown use this; the tick task uses
    /// [`ServiceCsrHost::persist`].
    pub fn persist_now(&self, now: SystemTime) -> io::Result<()> {
        let bytes = encode(&self.issuer.snapshot(now))?;
        let mut store = self.store.lock().unwrap_or_else(|e| e.into_inner());
        if store.persisted.as_deref() == Some(bytes.as_slice()) {
            store.failure_logged = false;
            return Ok(());
        }
        write_atomic(&store.path, &bytes)?;
        store.persisted = Some(bytes);
        store.failure_logged = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::service_csr::IssuedServiceLeaf;

    fn record(
        service: &str,
        pod: &str,
        serial: u128,
        node: &str,
        not_after_ms: u64,
    ) -> IssuedServiceLeafSnapshot {
        IssuedServiceLeafSnapshot {
            service: ServiceIdentity::from_str(service).unwrap(),
            pod: PodIdentity::from_str(pod).unwrap(),
            leaf: IssuedServiceLeaf {
                serial,
                node: node.into(),
                not_after: UNIX_EPOCH + Duration::from_millis(not_after_ms),
            },
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("fleetr-service-csr-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn snapshot_codec_round_trips_wide_serials() {
        // A serial wider than u64 must survive: it is stored as a
        // decimal string, not a JSON number. The holder is part of
        // the record: the same Service issued to two endpoint
        // incarnations must not collapse into one entry.
        let records = vec![
            record(
                "svc.web",
                "pod.web-0.r42",
                u128::MAX - 1,
                "node-1",
                1_800_000_000_000,
            ),
            record("svc.web", "pod.web-1.r43", 7, "node-2", 1_800_000_060_000),
            record("svc.db", "pod.db-0.r3", 9, "node-2", 1_800_000_120_000),
        ];
        let bytes = encode(&records).unwrap();
        let back = decode(Path::new("snap.json"), &bytes).unwrap();
        assert_eq!(back, records);
    }

    #[test]
    fn corrupt_snapshots_are_refused_not_emptied() {
        let path = Path::new("snap.json");
        for bytes in [
            &b"not json"[..],
            br#"{"format":2,"records":[]}"#,
            br#"{"format":1,"records":[{"service":"web","pod":"pod.web-0.r42","serial":"7","node":"n","not_after_ms":1}]}"#,
            br#"{"format":1,"records":[{"service":"svc.web","pod":"web-0","serial":"7","node":"n","not_after_ms":1}]}"#,
            br#"{"format":1,"records":[{"service":"svc.web","pod":"pod.web-0.r42","serial":"0","node":"n","not_after_ms":1}]}"#,
            br#"{"format":1,"records":[{"service":"svc.web","pod":"pod.web-0.r42","serial":"007","node":"n","not_after_ms":1}]}"#,
            br#"{"format":1,"records":[{"service":"svc.web","pod":"pod.web-0.r42","serial":"7","node":"","not_after_ms":1}]}"#,
            br#"{"format":1,"records":[],"extra":true}"#,
        ] {
            let err = decode(path, bytes).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{bytes:?}");
            assert!(err.to_string().contains("refusing to start"), "{err}");
        }
        // The control: a well-formed empty snapshot decodes empty, and
        // a missing file loads empty.
        assert!(decode(path, br#"{"format":1,"records":[]}"#)
            .unwrap()
            .is_empty());
        let dir = temp_dir("missing");
        assert!(load(&dir.join(REGISTRY_FILE)).unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn host_restores_persists_and_refuses_corrupt_registry() {
        let dir = temp_dir("host");
        let now = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let ca = Ca::generate("fleetr-test", now, Duration::from_secs(86_400)).unwrap();
        let ca_pem = ca.to_pem();
        // Seed a registry with one live record, as a previous run
        // that issued a leaf would have left it.
        let service = ServiceIdentity::new("web").unwrap();
        let holder = PodIdentity::new("web-0", 42).unwrap();
        let seeded = vec![IssuedServiceLeafSnapshot {
            service: service.clone(),
            pod: holder.clone(),
            leaf: IssuedServiceLeaf {
                serial: 12345,
                node: "node-1".into(),
                not_after: now + Duration::from_secs(1800),
            },
        }];
        std::fs::write(dir.join(REGISTRY_FILE), encode(&seeded).unwrap()).unwrap();

        let host = ServiceCsrHost::new(ca, &dir, now).unwrap();
        assert_eq!(host.issuer().issued_serials(&service), vec![12345]);
        assert_eq!(
            host.issuer().issued_serials_for(&service, &holder),
            vec![12345]
        );
        // Startup persisted the restored snapshot owner-only.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.join(REGISTRY_FILE))
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        drop(host);

        // A corrupt snapshot fails construction instead of starting
        // with a silently emptied registry.
        std::fs::write(dir.join(REGISTRY_FILE), b"{\"format\":1,\"records\":[}").unwrap();
        let ca = Ca::from_pem(&ca_pem).unwrap();
        let err = ServiceCsrHost::new(ca, &dir, now).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
