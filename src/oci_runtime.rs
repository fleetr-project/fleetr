//! Adapter from [`fleetr_runtime::Runtime`] to the agent's [`ContainerRuntime`].
//!
//! A container is identified to the runtime as `<pod>.<container>`. The image of a
//! container is `rootfs:<dir>`: `<dir>` is an unpacked root filesystem used read-only as
//! the lower layer. The container's `command` is the process to run, `args[0]` being a
//! path inside the rootfs. The container's `resources` become cgroup CPU/memory
//! limits (0 means unset, i.e. no limit).
//!
//! Container stdout/stderr lands in the runtime's per-container log file;
//! the agent drains it into per-Pod log segments every tick through
//! `take_output`, which truncates the file after draining so neither the
//! segments (capped) nor the runtime log file grows without bound.
//!
//! Restart adoption (fleetr#30): `fleetr_runtime::Runtime::new` re-adopts
//! the containers a previous agent left running (fleetr-runtime#12), but
//! its `Info` does not expose the spec they were started from, and the
//! agent's sync plan compares listed specs against wanted ones. The
//! adapter therefore persists its own spec table as
//! `<state_dir>/adapter-specs.json` (written before each start, pruned
//! against the runtime's list on startup), so an adopted container lists
//! with its real spec and is kept instead of stopped as an unknown orphan.
//! A missing or corrupt table degrades to that orphan path: unknown
//! containers are listed exited under a placeholder spec and stopped.
//!
//! shortcut: images are plain rootfs directories prepared by the operator; unpacking an
//! OCI layout (fleetr_runtime::oci writes them) and pulling images come with the
//! registry client (fleetr-runtime#15); making the shipped examples start Pods is
//! fleetr#23.

use fleetr_agent::sync::RuntimeError;
use fleetr_agent::{ContainerKey, ContainerRuntime, ContainerState, RunningContainer};
use fleetr_api::types::{Container, Resources};
use fleetr_runtime::{Limits, Runtime, Spec, State};
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

const IMAGE_PREFIX: &str = "rootfs:";

/// The adapter's persisted spec table, a file (not a directory) at the
/// state dir root, so the runtime's adoption scan skips it.
const SPECS_FILE: &str = "adapter-specs.json";

/// The slice of [`Runtime`] the adapter drives. A trait so tests can stub a
/// runtime whose cleanup fails once (fleetr-runtime keeps such a container
/// registered as exited so `stop` can be retried).
pub(crate) trait InnerRuntime {
    fn start(&mut self, id: &str, spec: &Spec) -> std::io::Result<()>;
    fn stop(&mut self, id: &str, grace: Duration) -> std::io::Result<()>;
    /// `(id, state)` of every registered container, running or exited.
    fn list(&self) -> Vec<(String, State)>;
    fn log_path(&self, id: &str) -> Option<PathBuf>;
}

impl InnerRuntime for Runtime {
    fn start(&mut self, id: &str, spec: &Spec) -> std::io::Result<()> {
        Runtime::start(self, id, spec)
    }

    fn stop(&mut self, id: &str, grace: Duration) -> std::io::Result<()> {
        Runtime::stop(self, id, grace)
    }

    fn list(&self) -> Vec<(String, State)> {
        Runtime::list(self)
            .into_iter()
            .map(|i| (i.id, i.state))
            .collect()
    }

    fn log_path(&self, id: &str) -> Option<PathBuf> {
        Runtime::log_path(self, id)
    }
}

pub struct OciRuntime<R = Runtime> {
    rt: R,
    /// What each running container was started from, as the agent compares specs.
    specs: BTreeMap<ContainerKey, Container>,
    /// How much of each container's log file `take_output` already returned.
    read: BTreeMap<ContainerKey, u64>,
    /// Where `specs` is persisted for restart adoption; `None` in tests
    /// that stub the inner runtime without a state dir.
    specs_path: Option<PathBuf>,
}

/// The runtime id of a container; the runtime allows up to 64 bytes without `/`.
fn id(key: &ContainerKey) -> String {
    format!("{}.{}", key.pod, key.container)
}

/// Map the API resources to runtime cgroup limits. Zero means "unset" on
/// both sides: the scheduler sums 0 as no request, and `Limits` treats 0 as
/// no limit, so the values pass through unchanged. `pids_max` keeps its
/// default (no limit); there is no API field for it.
fn limits_of(resources: Resources) -> Limits {
    Limits {
        cpu_millis: resources.cpu_millis,
        memory_bytes: resources.memory_bytes,
        ..Limits::default()
    }
}

fn other(e: impl std::fmt::Display) -> RuntimeError {
    RuntimeError::Other(e.to_string())
}

/// `rootfs:<dir>` -> the directory.
pub fn rootfs_of(image: &str) -> Result<PathBuf, RuntimeError> {
    image
        .strip_prefix(IMAGE_PREFIX)
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            other(format!(
                "image {image:?} must look like {IMAGE_PREFIX}<dir>"
            ))
        })
}

impl OciRuntime {
    pub fn new(state_dir: impl Into<PathBuf>) -> std::io::Result<OciRuntime> {
        let state_dir = state_dir.into();
        // Runtime::new re-adopts containers a previous agent left running
        // (fleetr-runtime#12); the spec table restored below is what lets
        // the sync plan recognize and keep them.
        let rt = Runtime::new(&state_dir)?;
        Ok(OciRuntime::with_specs_path(rt, state_dir.join(SPECS_FILE)))
    }
}

impl<R> OciRuntime<R> {
    /// Restore the persisted spec table at `path`, keeping only entries
    /// the runtime still lists: an entry without a container is a leftover
    /// of a crash between persisting and starting (or of a stop whose
    /// table rewrite failed), and keeping it would block the key's next
    /// start with `AlreadyExists` forever.
    fn with_specs_path(rt: R, path: PathBuf) -> OciRuntime<R>
    where
        R: InnerRuntime,
    {
        let listed: std::collections::BTreeSet<String> =
            rt.list().into_iter().map(|(cid, _)| cid).collect();
        let mut specs = load_specs(&path);
        specs.retain(|key, _| listed.contains(&id(key)));
        OciRuntime {
            rt,
            specs,
            read: BTreeMap::new(),
            specs_path: Some(path),
        }
    }

    /// Persist the spec table atomically (write-then-rename), so a crash
    /// mid-write leaves the previous table, never a torn one.
    fn persist_specs(&self) -> std::io::Result<()> {
        let Some(path) = &self.specs_path else {
            return Ok(());
        };
        let by_id: BTreeMap<String, &Container> = self
            .specs
            .iter()
            .map(|(key, spec)| (id(key), spec))
            .collect();
        let text = serde_json::to_string(&by_id).map_err(std::io::Error::other)?;
        let tmp = path.with_extension("json.tmp");
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    }
}

impl<R> OciRuntime<R> {
    #[cfg(test)]
    fn from_inner(rt: R) -> OciRuntime<R> {
        OciRuntime {
            rt,
            specs: BTreeMap::new(),
            read: BTreeMap::new(),
            specs_path: None,
        }
    }
}

/// Read a persisted spec table. Any failure (missing, corrupt, an id that
/// does not parse back into a key) yields what could be recovered, down
/// to an empty table; the placeholder path in `list` then stops unknown
/// containers instead of adopting them, which is safe but not seamless.
fn load_specs(path: &Path) -> BTreeMap<ContainerKey, Container> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let by_id: BTreeMap<String, Container> = match serde_json::from_str(&text) {
        Ok(by_id) => by_id,
        Err(e) => {
            eprintln!(
                "fleetr agent: ignoring corrupt spec table {}: {e}",
                path.display()
            );
            return BTreeMap::new();
        }
    };
    by_id
        .into_iter()
        .filter_map(|(cid, spec)| {
            let (pod, container) = cid.rsplit_once('.')?;
            if pod.is_empty() || container.is_empty() {
                return None;
            }
            Some((
                ContainerKey {
                    pod: pod.to_string(),
                    container: container.to_string(),
                },
                spec,
            ))
        })
        .collect()
}

impl<R: InnerRuntime> ContainerRuntime for OciRuntime<R> {
    fn start(&mut self, key: &ContainerKey, spec: &Container) -> Result<(), RuntimeError> {
        if self.specs.contains_key(key) {
            return Err(RuntimeError::AlreadyExists(key.clone()));
        }
        let rootfs = rootfs_of(&spec.image)?;
        let run = Spec {
            rootfs,
            args: spec.command.clone(),
            env: spec.env.clone(),
            limits: limits_of(spec.resources),
        };
        // Persist the spec before starting, mirroring the runtime's
        // record-before-release: a crash after the start must still find
        // the spec on restart, or the adopted container looks like an
        // unknown orphan and gets stopped. If the table cannot be
        // written, do not start a container we could not adopt back.
        self.specs.insert(key.clone(), spec.clone());
        if let Err(e) = self.persist_specs() {
            self.specs.remove(key);
            return Err(other(format!("persist spec table: {e}")));
        }
        if let Err(e) = self.rt.start(&id(key), &run) {
            self.specs.remove(key);
            // Best effort: a stale entry is pruned on the next startup
            // because the runtime does not list the container.
            if let Err(e) = self.persist_specs() {
                eprintln!("fleetr agent: spec table rewrite after failed start: {e}");
            }
            return Err(other(e));
        }
        self.read.insert(key.clone(), 0);
        Ok(())
    }

    fn stop(&mut self, key: &ContainerKey) -> Result<(), RuntimeError> {
        // A container the runtime still registers but we hold no spec for
        // (adapter/runtime divergence, surfaced by `list`) is stoppable too.
        let registered = self.rt.list().iter().any(|(cid, _)| cid == &id(key));
        if !self.specs.contains_key(key) && !registered {
            return Err(RuntimeError::NotFound(key.clone()));
        }
        match self.rt.stop(&id(key), Duration::from_secs(2)) {
            // Forget the spec only once cleanup succeeded (or the runtime
            // says the container is already gone). On failure the runtime
            // keeps the container registered as exited for a retry, so the
            // spec must stay too: `list` keeps reporting the key, the sync
            // plan retries `Stop`, and no `Start` hits `AlreadyExists`.
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(other(e)),
        }
        self.specs.remove(key);
        self.read.remove(key);
        // Best effort: the container is already stopped, and a stale
        // entry is pruned on the next startup because the runtime no
        // longer lists it.
        if let Err(e) = self.persist_specs() {
            eprintln!("fleetr agent: spec table rewrite after stop: {e}");
        }
        Ok(())
    }

    fn list(&self) -> Vec<RunningContainer> {
        let states: BTreeMap<String, State> = self.rt.list().into_iter().collect();
        let mut out: Vec<RunningContainer> = self
            .specs
            .iter()
            .filter_map(|(key, spec)| {
                let state = match states.get(&id(key))? {
                    State::Running => ContainerState::Running,
                    State::Exited(code) => ContainerState::Exited { code: *code },
                };
                Some(RunningContainer {
                    key: key.clone(),
                    spec: spec.clone(),
                    state,
                })
            })
            .collect();
        // Surface runtime containers with no spec entry (a lost or corrupt
        // spec table, or a container started outside this adapter) as
        // exited under a placeholder spec, so the divergence self-heals:
        // the placeholder never equals a wanted spec, so the sync plan
        // stops the orphan (which `stop` accepts) before any `Start`.
        let known: std::collections::BTreeSet<String> = self.specs.keys().map(id).collect();
        for (cid, state) in &states {
            if known.contains(cid) {
                continue;
            }
            let Some((pod, container)) = cid.rsplit_once('.') else {
                continue;
            };
            if pod.is_empty() || container.is_empty() {
                continue;
            }
            let code = match state {
                State::Exited(code) => *code,
                // Still running, but its spec is unknown, so it cannot be
                // kept; -1 marks "no exit code" while forcing a stop.
                State::Running => -1,
            };
            out.push(RunningContainer {
                key: ContainerKey {
                    pod: pod.to_string(),
                    container: container.to_string(),
                },
                spec: Container {
                    name: container.to_string(),
                    ..Container::default()
                },
                state: ContainerState::Exited { code },
            });
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    fn take_output(&mut self, key: &ContainerKey) -> Result<Vec<u8>, RuntimeError> {
        let path = self
            .rt
            .log_path(&id(key))
            .ok_or_else(|| RuntimeError::NotFound(key.clone()))?;
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(other)?;
        let done = self.read.entry(key.clone()).or_insert(0);
        // The file shrank under us (truncated elsewhere): start over rather
        // than seeking past the end and missing output forever.
        if f.metadata().map_err(other)?.len() < *done {
            *done = 0;
        }
        f.seek(SeekFrom::Start(*done)).map_err(other)?;
        let mut out = Vec::new();
        f.read_to_end(&mut out).map_err(other)?;
        *done += out.len() as u64;
        // Truncate after draining: the container's stdout is opened in
        // append mode, so its next write lands at the new end (offset 0)
        // and the runtime log file stays bounded by one tick of output
        // instead of growing for the container's whole life. Best effort:
        // on failure `done` already covers the drained bytes, so the next
        // drain returns only new output and retries the truncate.
        // shortcut: output written between the read above and this truncate
        // is lost (the copytruncate race); a pipe drained by a reader
        // thread in fleetr-runtime would close it if that ever matters.
        if f.set_len(0).is_ok() {
            *done = 0;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_must_name_a_rootfs_directory() {
        assert_eq!(
            rootfs_of("rootfs:/var/img/a").unwrap(),
            PathBuf::from("/var/img/a")
        );
        assert!(rootfs_of("rootfs:").is_err());
        assert!(rootfs_of("docker.io/library/nginx").is_err());
    }

    #[test]
    fn container_ids_combine_pod_and_container() {
        let key = ContainerKey {
            pod: "web-1".into(),
            container: "main".into(),
        };
        assert_eq!(id(&key), "web-1.main");
    }

    /// Mirrors fleetr-runtime's retry semantics: a failed cleanup keeps the
    /// container registered as exited, and `start` rejects a registered id.
    #[derive(Default)]
    struct FakeRuntime {
        containers: BTreeMap<String, State>,
        fail_stops: usize,
        /// Limits of every successful start, in order.
        started_limits: Vec<Limits>,
        /// Log file reported for every container, if set.
        log: Option<PathBuf>,
    }

    impl InnerRuntime for FakeRuntime {
        fn start(&mut self, id: &str, spec: &Spec) -> std::io::Result<()> {
            if self.containers.contains_key(id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    id.to_string(),
                ));
            }
            self.containers.insert(id.to_string(), State::Running);
            self.started_limits.push(spec.limits);
            Ok(())
        }

        fn stop(&mut self, id: &str, _grace: Duration) -> std::io::Result<()> {
            if !self.containers.contains_key(id) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    id.to_string(),
                ));
            }
            if self.fail_stops > 0 {
                self.fail_stops -= 1;
                self.containers.insert(id.to_string(), State::Exited(1));
                return Err(std::io::Error::other("cgroup leaf removal failed"));
            }
            self.containers.remove(id);
            Ok(())
        }

        fn list(&self) -> Vec<(String, State)> {
            self.containers
                .iter()
                .map(|(id, state)| (id.clone(), *state))
                .collect()
        }

        fn log_path(&self, _id: &str) -> Option<PathBuf> {
            self.log.clone()
        }
    }

    fn key() -> ContainerKey {
        ContainerKey {
            pod: "web-0".into(),
            container: "main".into(),
        }
    }

    fn spec() -> Container {
        Container {
            name: "main".into(),
            image: "rootfs:/img".into(),
            command: vec!["/w".into()],
            ..Container::default()
        }
    }

    #[test]
    fn failed_stop_keeps_container_listed_until_retry_succeeds() {
        let mut rt = OciRuntime::from_inner(FakeRuntime {
            fail_stops: 1,
            ..FakeRuntime::default()
        });
        rt.start(&key(), &spec()).unwrap();

        // Cleanup fails once: the key must stay listed (exited) so the sync
        // plan retries Stop instead of issuing a Start that the runtime
        // would reject with AlreadyExists forever.
        assert!(rt.stop(&key()).is_err());
        let listed = rt.list();
        assert_eq!(listed.len(), 1, "failed stop must not forget the spec");
        assert_eq!(listed[0].key, key());
        assert_eq!(listed[0].spec, spec());
        assert_eq!(listed[0].state, ContainerState::Exited { code: 1 });
        assert!(matches!(
            rt.start(&key(), &spec()),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The retry succeeds and the same key is startable again.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        rt.start(&key(), &spec()).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
    }

    #[test]
    fn resources_map_to_cgroup_limits_with_zero_unset() {
        assert_eq!(
            limits_of(Resources {
                cpu_millis: 500,
                memory_bytes: 64 << 20,
            }),
            Limits {
                cpu_millis: 500,
                memory_bytes: 64 << 20,
                pids_max: 0,
            }
        );
        // 0 is "unset" in the API and "no limit" in Limits: pass through.
        assert_eq!(limits_of(Resources::default()), Limits::default());
        // Each field is independent: one set, the other unset.
        assert_eq!(
            limits_of(Resources {
                cpu_millis: 0,
                memory_bytes: 1 << 20,
            }),
            Limits {
                cpu_millis: 0,
                memory_bytes: 1 << 20,
                pids_max: 0,
            }
        );
    }

    #[test]
    fn start_passes_container_resources_as_limits() {
        let mut rt = OciRuntime::from_inner(FakeRuntime::default());
        let limited = Container {
            resources: Resources {
                cpu_millis: 250,
                memory_bytes: 32 << 20,
            },
            ..spec()
        };
        rt.start(&key(), &limited).unwrap();
        assert_eq!(
            rt.rt.started_limits,
            vec![Limits {
                cpu_millis: 250,
                memory_bytes: 32 << 20,
                pids_max: 0,
            }],
            "start must hand the container's resources to the runtime as limits"
        );
    }

    #[test]
    fn runtime_container_without_spec_is_listed_exited_and_stoppable() {
        let mut fake = FakeRuntime::default();
        fake.containers
            .insert("web-0.main".to_string(), State::Running);
        let mut rt = OciRuntime::from_inner(fake);

        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, key());
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });

        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        rt.start(&key(), &spec()).unwrap();
    }

    #[test]
    fn take_output_drains_once_and_truncates_the_runtime_log() {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!("fleetr-oci-log-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log = dir.join("log");
        std::fs::write(&log, b"first\n").unwrap();
        let mut rt = OciRuntime::from_inner(FakeRuntime {
            log: Some(log.clone()),
            ..FakeRuntime::default()
        });
        rt.start(&key(), &spec()).unwrap();

        assert_eq!(rt.take_output(&key()).unwrap(), b"first\n");
        // Drained output is truncated away, so the runtime log file cannot
        // grow for the container's whole life; nothing is returned twice.
        assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);
        assert!(rt.take_output(&key()).unwrap().is_empty());

        // Append-mode writes after the truncate land at offset 0 and are
        // drained exactly once.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&log)
            .unwrap()
            .write_all(b"second\n")
            .unwrap();
        assert_eq!(rt.take_output(&key()).unwrap(), b"second\n");
        assert!(rt.take_output(&key()).unwrap().is_empty());

        // A file truncated elsewhere (shorter than the drained offset if
        // the truncate above had failed) does not wedge later drains.
        std::fs::write(&log, b"x").unwrap();
        assert_eq!(rt.take_output(&key()).unwrap(), b"x");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn specs_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("fleetr-oci-specs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn restarted_adapter_adopts_running_container_with_its_spec() {
        let dir = specs_dir("adopt");
        let path = dir.join(SPECS_FILE);

        // First agent process: start the container (spec persisted first).
        let mut first = OciRuntime::with_specs_path(FakeRuntime::default(), path.clone());
        first.start(&key(), &spec()).unwrap();
        // The container outlives the agent: the runtime a restarted agent
        // constructs re-adopts it (fleetr-runtime#12), modeled here by a
        // fresh fake still listing it as running.
        let mut surviving = FakeRuntime::default();
        surviving.containers.insert(id(&key()), State::Running);
        drop(first);

        let mut restarted = OciRuntime::with_specs_path(surviving, path);
        let listed = restarted.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, key());
        // The real spec, not the placeholder: the sync plan sees the
        // wanted spec already running and issues no Stop or Start.
        assert_eq!(listed[0].spec, spec());
        assert_eq!(listed[0].state, ContainerState::Running);
        assert!(
            matches!(
                restarted.start(&key(), &spec()),
                Err(RuntimeError::AlreadyExists(_))
            ),
            "adoption must not duplicate the container"
        );

        // Stopping the adopted container works and clears the table.
        restarted.stop(&key()).unwrap();
        assert!(restarted.list().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spec_table_entries_the_runtime_no_longer_lists_are_pruned() {
        let dir = specs_dir("prune");
        let path = dir.join(SPECS_FILE);
        // A leftover entry (crash between persisting and starting, or a
        // stop whose table rewrite failed) for a container that is gone.
        let mut first = OciRuntime::with_specs_path(FakeRuntime::default(), path.clone());
        first.start(&key(), &spec()).unwrap();
        drop(first);

        // Restarted agent, but the container died while it was down and
        // the runtime lists nothing: the key must be startable again, not
        // wedged by the stale entry.
        let mut restarted = OciRuntime::with_specs_path(FakeRuntime::default(), path);
        assert!(restarted.list().is_empty());
        restarted.start(&key(), &spec()).unwrap();
        assert_eq!(restarted.list()[0].state, ContainerState::Running);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_spec_table_falls_back_to_placeholder_stop() {
        let dir = specs_dir("corrupt");
        let path = dir.join(SPECS_FILE);
        std::fs::write(&path, b"not json").unwrap();
        let mut surviving = FakeRuntime::default();
        surviving.containers.insert(id(&key()), State::Running);

        // Without the spec the container cannot be recognized, so it is
        // listed exited under the placeholder and stopped, never kept
        // running under a guessed spec.
        let mut rt = OciRuntime::with_specs_path(surviving, path);
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_ne!(listed[0].spec, spec());
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
