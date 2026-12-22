//! Adapter from [`fleetr_runtime::Runtime`] to the agent's [`ContainerRuntime`].
//!
//! A container is identified to the runtime as `<pod>.<container>`. The image of a
//! container is `rootfs:<dir>` (an unpacked root filesystem used read-only as
//! the lower layer), `oci-layout:<dir>` (a local OCI image layout, unpacked
//! per container under `<state_dir>/.images/` via
//! `fleetr_runtime::oci::unpack_layout`, fleetr#115), or a registry
//! reference (`ghcr.io/owner/app:1.2`, `nginx` for Docker Hub) pulled
//! through the content-addressed cache in `<state_dir>/.image-cache/`
//! (fleetr-runtime#23). For `rootfs:` the
//! container's `command` is the process to run, `args[0]` being a path inside
//! the rootfs. For `oci-layout:` and registry images a non-empty `command` replaces the image
//! config's Entrypoint+Cmd; otherwise Entrypoint+Cmd runs, config `Env` is
//! the base environment (the container's `env` overrides it), and config
//! `WorkingDir` becomes the process working directory. The container's
//! `resources` become cgroup CPU/memory limits (0 means unset, i.e. no
//! limit).
//!
//! A start that fails before the container runs (bad image form, corrupt
//! layout, no Entrypoint/Cmd and no `command`, an unwritable spec table,
//! or the inner runtime refusing the resolved spec — a missing Entrypoint
//! binary or config `WorkingDir`, exec format, cgroup errors) is not a
//! silent retry loop: the failure
//! is recorded, `list` reports the container exited under its wanted spec
//! (so the agent's CrashLoop backoff and restart count apply), and
//! `take_output` returns the error once, so it lands in the Pod logs. The
//! next backoff-delayed start retries the unpack from scratch.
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
//! Registry pulls honor `$FLEETR_IMAGE_PULL_POLICY`
//! (`always` / `if-not-present` (default) / `never`),
//! `$FLEETR_IMAGE_CACHE_MAX_BYTES` (blob-store cap; eviction never
//! removes an image a listed container uses — the manifest digest each
//! container started with is persisted in the spec table, so a tag
//! moving after the start, or an agent restart, cannot unprotect its
//! rootfs), and credentials from a
//! docker-style config (`$FLEETR_REGISTRY_CONFIG`, else
//! `$DOCKER_CONFIG/config.json`, else `~/.docker/config.json`). A pull
//! failure is a start failure like any other below: visible exited
//! listing plus the error in the Pod logs, retried after backoff.
//!
//! shortcut: `oci-layout:` starts still re-unpack per container and the
//! tree is removed on stop; only registry images go through the cache.

use fleetr_agent::sync::RuntimeError;
use fleetr_agent::{ContainerKey, ContainerRuntime, ContainerState, RunningContainer};
use fleetr_api::types::{Container, Resources};
use fleetr_runtime::cache::{DockerConfig, ImageCache, PullPolicy, RegistryCredentials};
use fleetr_runtime::oci::ImageConfig;
use fleetr_runtime::registry::{HttpTransport, ImageReference, Transport};
use fleetr_runtime::{Limits, Runtime, Spec, State};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

const ROOTFS_PREFIX: &str = "rootfs:";
const OCI_LAYOUT_PREFIX: &str = "oci-layout:";

/// Unpacked `oci-layout:` images live under `<state_dir>/.images/<id>/`.
/// The leading dot keeps the runtime's adoption scan (which skips ids
/// starting with `.`) from mistaking the directory for a container.
const IMAGES_DIR: &str = ".images";

/// The registry image cache lives under `<state_dir>/.image-cache/`
/// (dot-prefixed like `.images`, so the adoption scan skips it).
const IMAGE_CACHE_DIR: &str = ".image-cache";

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
    /// Manifest digest of the registry image each container actually
    /// started with (absent for `rootfs:`/`oci-layout:` and for entries
    /// persisted before digests were recorded). Eviction protects
    /// these, not whatever the reference resolves to now: a tag can
    /// move after a container starts, and its rootfs is the digest it
    /// started with. Persisted with the spec table for adoption.
    digests: BTreeMap<ContainerKey, String>,
    /// How much of each container's log file `take_output` already returned.
    read: BTreeMap<ContainerKey, u64>,
    /// Where `specs` is persisted for restart adoption; `None` in tests
    /// that stub the inner runtime without a state dir.
    specs_path: Option<PathBuf>,
    /// The agent state dir, parent of `specs_path`; `oci-layout:` images
    /// unpack under it. `None` exactly when `specs_path` is.
    state_dir: Option<PathBuf>,
    /// Start failures that never produced a running container, listed as
    /// exited so backoff applies (see the module docs). In-memory only:
    /// an agent restart retries.
    failed: BTreeMap<ContainerKey, FailedStart>,
    /// Registry transport for image pulls; tests inject a fixture.
    transport: Arc<dyn Transport + Send + Sync>,
    /// Pull settings override; `None` reads the environment per start.
    pull: Option<PullSettings>,
}

/// How registry images are pulled: policy, credentials for the image's
/// registry, and the cache size cap.
#[derive(Clone)]
struct PullSettings {
    policy: PullPolicy,
    credentials: Option<RegistryCredentials>,
    max_bytes: Option<u64>,
}

impl PullSettings {
    /// From the environment (see the module docs). Credentials are
    /// looked up per registry, so this takes the reference being pulled.
    fn from_env(reference: &ImageReference) -> Result<Self, String> {
        let policy = match std::env::var("FLEETR_IMAGE_PULL_POLICY") {
            Ok(value) => PullPolicy::parse(&value).map_err(|e| e.to_string())?,
            Err(_) => PullPolicy::default(),
        };
        let max_bytes = match std::env::var("FLEETR_IMAGE_CACHE_MAX_BYTES") {
            Ok(value) => Some(value.trim().parse::<u64>().map_err(|_| {
                format!("FLEETR_IMAGE_CACHE_MAX_BYTES {value:?} is not a byte count")
            })?),
            Err(_) => None,
        };
        let config = DockerConfig::load_default().map_err(|e| e.to_string())?;
        let credentials = config
            .as_ref()
            .and_then(|c| c.credentials_for(&reference.registry))
            .cloned();
        Ok(PullSettings {
            policy,
            credentials,
            max_bytes,
        })
    }
}

/// A container whose start failed before it ran (image preparation, spec
/// table persistence, or the inner runtime refusing the resolved spec).
struct FailedStart {
    spec: Container,
    error: String,
    /// Whether `take_output` already returned the error into the Pod logs.
    reported: bool,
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

/// The image forms the adapter accepts.
#[derive(Debug, PartialEq, Eq)]
enum Image {
    /// `rootfs:<dir>`: an unpacked root filesystem, used as-is.
    Rootfs(PathBuf),
    /// `oci-layout:<dir>`: a local OCI image layout, unpacked per start.
    OciLayout(PathBuf),
    /// A registry reference (`ghcr.io/owner/app:1.2`, `nginx`), pulled
    /// through the image cache.
    Registry(ImageReference),
}

fn parse_image(image: &str) -> Result<Image, String> {
    for (prefix, make) in [
        (ROOTFS_PREFIX, Image::Rootfs as fn(PathBuf) -> Image),
        (OCI_LAYOUT_PREFIX, Image::OciLayout),
    ] {
        if let Some(dir) = image.strip_prefix(prefix).filter(|d| !d.is_empty()) {
            return Ok(make(PathBuf::from(dir)));
        }
    }
    ImageReference::parse(image)
        .map(Image::Registry)
        .map_err(|e| {
            format!(
                "image {image:?} must look like {ROOTFS_PREFIX}<dir>, \
             {OCI_LAYOUT_PREFIX}<dir>, or a registry reference ({e})"
            )
        })
}

/// Resolve a container spec to the runtime [`Spec`] to start, plus the
/// manifest digest of the registry image it resolved to (`None` for
/// the local image forms): parse the
/// image form and, for `oci-layout:`, unpack the layout into
/// `<state_dir>/.images/<id>/rootfs` (fresh every start, so a fixed layout
/// or a changed spec never runs a stale tree) and apply the image config
/// the spec omits. Every error is an image-preparation failure the caller
/// records as a visible exited container.
fn resolve_spec(
    state_dir: Option<&Path>,
    key: &ContainerKey,
    spec: &Container,
    transport: &dyn Transport,
    pull: Option<&PullSettings>,
    referenced: &BTreeSet<String>,
) -> Result<(Spec, Option<String>), String> {
    let limits = limits_of(spec.resources);
    match parse_image(&spec.image)? {
        Image::Rootfs(rootfs) => Ok((
            Spec {
                rootfs,
                args: spec.command.clone(),
                env: spec.env.clone(),
                working_dir: PathBuf::new(),
                limits,
            },
            None,
        )),
        Image::OciLayout(layout) => {
            let state_dir = state_dir.ok_or_else(|| {
                "oci-layout: image needs an agent state dir to unpack into".to_string()
            })?;
            let dir = state_dir.join(IMAGES_DIR).join(id(key));
            // Fresh unpack: drop whatever a previous start of this key left.
            match std::fs::remove_dir_all(&dir) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("clear unpacked image {}: {e}", dir.display())),
            }
            let unpacked = fleetr_runtime::oci::unpack_layout(&layout, &dir.join("rootfs"))
                .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
            if unpacked.skipped_special_files > 0 {
                eprintln!(
                    "fleetr agent: {}: skipped {} device/fifo entries in the image layers",
                    id(key),
                    unpacked.skipped_special_files
                );
            }
            Ok((
                spec_from_image_config(spec, unpacked.rootfs, unpacked.config, limits)?,
                None,
            ))
        }
        Image::Registry(reference) => {
            let state_dir = state_dir.ok_or_else(|| {
                "registry image needs an agent state dir for the image cache".to_string()
            })?;
            let settings = match pull {
                Some(settings) => settings.clone(),
                None => PullSettings::from_env(&reference)?,
            };
            let cache =
                ImageCache::new(state_dir.join(IMAGE_CACHE_DIR)).with_max_bytes(settings.max_bytes);
            // A pull failure (not found, auth, network, not-in-cache
            // under policy never) is an image-preparation failure: the
            // caller records it as a visible exited container with this
            // message in the Pod logs, and backoff delays the retry.
            let image = cache
                .ensure(
                    transport,
                    &reference,
                    settings.policy,
                    settings.credentials.as_ref(),
                    referenced,
                )
                .map_err(|e| format!("pull image {reference}: {e}"))?;
            if image.skipped_special_files > 0 {
                eprintln!(
                    "fleetr agent: {}: skipped {} device/fifo entries in the image layers",
                    id(key),
                    image.skipped_special_files
                );
            }
            let digest = image.manifest_digest.clone();
            Ok((
                spec_from_image_config(spec, image.rootfs, image.config, limits)?,
                Some(digest),
            ))
        }
    }
}

/// Apply an image config (Entrypoint/Cmd, Env, WorkingDir) under the
/// container spec's overrides, for both `oci-layout:` and registry
/// images.
fn spec_from_image_config(
    spec: &Container,
    rootfs: PathBuf,
    cfg: ImageConfig,
    limits: Limits,
) -> Result<Spec, String> {
    let args = if !spec.command.is_empty() {
        spec.command.clone()
    } else {
        let mut args = cfg.entrypoint;
        args.extend(cfg.cmd);
        args
    };
    if args.is_empty() {
        return Err(format!(
            "image {:?} has no Entrypoint/Cmd and the container command is empty",
            spec.image
        ));
    }
    let mut env = BTreeMap::new();
    for entry in &cfg.env {
        let (name, value) = entry.split_once('=').ok_or_else(|| {
            format!(
                "image {:?} config Env entry {entry:?} is not NAME=value",
                spec.image
            )
        })?;
        env.insert(name.to_string(), value.to_string());
    }
    env.extend(spec.env.iter().map(|(k, v)| (k.clone(), v.clone())));
    if !cfg.working_dir.is_empty() && !Path::new(&cfg.working_dir).is_absolute() {
        return Err(format!(
            "image {:?} config WorkingDir {:?} is not absolute",
            spec.image, cfg.working_dir
        ));
    }
    Ok(Spec {
        rootfs,
        args,
        env,
        working_dir: PathBuf::from(cfg.working_dir),
        limits,
    })
}

/// Manifest digests of the registry images listed containers use, so
/// cache eviction never removes a running container's rootfs. The
/// digest a container started with wins; only entries persisted before
/// digests were recorded fall back to what the reference resolves to
/// now (best effort for those adopted containers).
fn referenced_manifests(
    state_dir: Option<&Path>,
    specs: &BTreeMap<ContainerKey, Container>,
    digests: &BTreeMap<ContainerKey, String>,
) -> BTreeSet<String> {
    let mut referenced: BTreeSet<String> = digests.values().cloned().collect();
    let Some(state_dir) = state_dir else {
        return referenced;
    };
    let cache = ImageCache::new(state_dir.join(IMAGE_CACHE_DIR));
    for (key, spec) in specs {
        if digests.contains_key(key) {
            continue;
        }
        if let Ok(Image::Registry(reference)) = parse_image(&spec.image) {
            if let Some(image) = cache.lookup(&reference) {
                referenced.insert(image.manifest_digest);
            }
        }
    }
    referenced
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
        let (mut specs, mut digests) = load_specs(&path);
        specs.retain(|key, _| listed.contains(&id(key)));
        digests.retain(|key, _| specs.contains_key(key));
        let state_dir = path.parent().map(Path::to_path_buf);
        // Prune unpacked images of containers the runtime no longer lists
        // (stopped while the agent was down, or a crash before start); an
        // adopted container's tree must stay, it is its rootfs lower layer.
        if let Some(dir) = &state_dir {
            if let Ok(entries) = std::fs::read_dir(dir.join(IMAGES_DIR)) {
                for entry in entries.flatten() {
                    if !listed.contains(&entry.file_name().to_string_lossy().into_owned()) {
                        let _ = std::fs::remove_dir_all(entry.path());
                    }
                }
            }
        }
        OciRuntime {
            rt,
            specs,
            digests,
            read: BTreeMap::new(),
            specs_path: Some(path),
            state_dir,
            failed: BTreeMap::new(),
            transport: Arc::new(HttpTransport),
            pull: None,
        }
    }

    /// Persist the spec table atomically (write-then-rename), so a crash
    /// mid-write leaves the previous table, never a torn one.
    /// Best-effort removal of a key's unpacked `oci-layout:` tree. The
    /// container is already stopped (or never started), so a leftover is
    /// pruned on the next startup or cleared by the next start.
    fn remove_unpacked(&self, key: &ContainerKey) {
        if let Some(dir) = &self.state_dir {
            let _ = std::fs::remove_dir_all(dir.join(IMAGES_DIR).join(id(key)));
        }
    }

    fn persist_specs(&self) -> std::io::Result<()> {
        let Some(path) = &self.specs_path else {
            return Ok(());
        };
        let by_id: BTreeMap<String, PersistedSpec<'_>> = self
            .specs
            .iter()
            .map(|(key, spec)| {
                (
                    id(key),
                    PersistedSpec {
                        spec,
                        manifest_digest: self.digests.get(key).map(String::as_str),
                    },
                )
            })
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
            digests: BTreeMap::new(),
            read: BTreeMap::new(),
            specs_path: None,
            state_dir: None,
            failed: BTreeMap::new(),
            transport: Arc::new(HttpTransport),
            pull: None,
        }
    }
}

/// One spec-table entry on disk: the container spec plus, for registry
/// images, the manifest digest it started with.
#[derive(serde::Serialize)]
struct PersistedSpec<'a> {
    spec: &'a Container,
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest_digest: Option<&'a str>,
}

/// Read a persisted spec table, returning the specs and the started-with
/// manifest digests. Entries written before digests were recorded are
/// bare container specs and load with no digest. Any failure (missing,
/// corrupt, an id that does not parse back into a key) yields what
/// could be recovered, down to an empty table; the placeholder path in
/// `list` then stops unknown containers instead of adopting them, which
/// is safe but not seamless.
fn load_specs(
    path: &Path,
) -> (
    BTreeMap<ContainerKey, Container>,
    BTreeMap<ContainerKey, String>,
) {
    let empty = (BTreeMap::new(), BTreeMap::new());
    let Ok(text) = std::fs::read_to_string(path) else {
        return empty;
    };
    let by_id: BTreeMap<String, serde_json::Value> = match serde_json::from_str(&text) {
        Ok(by_id) => by_id,
        Err(e) => {
            eprintln!(
                "fleetr agent: ignoring corrupt spec table {}: {e}",
                path.display()
            );
            return empty;
        }
    };
    let mut specs = BTreeMap::new();
    let mut digests = BTreeMap::new();
    for (cid, entry) in by_id {
        let Some((pod, container)) = cid.rsplit_once('.') else {
            continue;
        };
        if pod.is_empty() || container.is_empty() {
            continue;
        }
        let key = ContainerKey {
            pod: pod.to_string(),
            container: container.to_string(),
        };
        // New entries wrap the spec; old entries are the spec itself.
        let (spec_value, digest) = match entry.get("spec") {
            Some(spec) => (
                spec.clone(),
                entry
                    .get("manifest_digest")
                    .and_then(|d| d.as_str())
                    .map(str::to_string),
            ),
            None => (entry, None),
        };
        let Ok(spec) = serde_json::from_value::<Container>(spec_value) else {
            continue;
        };
        if let Some(digest) = digest {
            digests.insert(key.clone(), digest);
        }
        specs.insert(key, spec);
    }
    (specs, digests)
}

impl<R: InnerRuntime> ContainerRuntime for OciRuntime<R> {
    fn start(&mut self, key: &ContainerKey, spec: &Container) -> Result<(), RuntimeError> {
        if self.specs.contains_key(key) || self.failed.contains_key(key) {
            return Err(RuntimeError::AlreadyExists(key.clone()));
        }
        // Every failure below is recorded the same way: a visible exited
        // listing under the wanted spec (CrashLoop backoff delays the
        // retry, the restart count moves) with the error returned once by
        // `take_output` into the Pod logs — never an absent container the
        // plan would retry every tick, re-unpacking the layout each time.
        let fail = |this: &mut Self, error: String| {
            this.failed.insert(
                key.clone(),
                FailedStart {
                    spec: spec.clone(),
                    error: error.clone(),
                    reported: false,
                },
            );
            Err(other(error))
        };
        let referenced =
            referenced_manifests(self.state_dir.as_deref(), &self.specs, &self.digests);
        let (run, digest) = match resolve_spec(
            self.state_dir.as_deref(),
            key,
            spec,
            &*self.transport,
            self.pull.as_ref(),
            &referenced,
        ) {
            Ok(run) => run,
            Err(error) => return fail(self, error),
        };
        // Persist the spec before starting, mirroring the runtime's
        // record-before-release: a crash after the start must still find
        // the spec on restart, or the adopted container looks like an
        // unknown orphan and gets stopped. If the table cannot be
        // written, do not start a container we could not adopt back.
        self.specs.insert(key.clone(), spec.clone());
        if let Some(digest) = digest {
            self.digests.insert(key.clone(), digest);
        }
        if let Err(e) = self.persist_specs() {
            self.specs.remove(key);
            self.digests.remove(key);
            return fail(self, format!("persist spec table: {e}"));
        }
        if let Err(e) = self.rt.start(&id(key), &run) {
            // fleetr-runtime registers a container only after setup
            // succeeds, so a refused start lists nothing there; record
            // the failure here instead. If some runtime did register it
            // despite the error, keep the spec so `list` reports that
            // container once, under its real spec, not twice.
            if self.rt.list().iter().any(|(cid, _)| cid == &id(key)) {
                return Err(other(e));
            }
            self.specs.remove(key);
            self.digests.remove(key);
            // Best effort: a stale entry is pruned on the next startup
            // because the runtime does not list the container.
            if let Err(e) = self.persist_specs() {
                eprintln!("fleetr agent: spec table rewrite after failed start: {e}");
            }
            return fail(self, format!("start container: {e}"));
        }
        self.read.insert(key.clone(), 0);
        Ok(())
    }

    fn stop(&mut self, key: &ContainerKey) -> Result<(), RuntimeError> {
        // A failed start never produced a container; stopping
        // just forgets it (the plan stops the exited listing before the
        // backoff-delayed retry starts it again).
        if self.failed.remove(key).is_some() {
            self.remove_unpacked(key);
            return Ok(());
        }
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
        self.digests.remove(key);
        self.read.remove(key);
        self.remove_unpacked(key);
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
        // Start failures list as exited under the wanted spec
        // (code -1: no process ever ran), so backoff, restart counting and
        // Pod status treat them like a crash instead of a tight retry.
        for (key, failed) in &self.failed {
            out.push(RunningContainer {
                key: key.clone(),
                spec: failed.spec.clone(),
                state: ContainerState::Exited { code: -1 },
            });
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    fn take_output(&mut self, key: &ContainerKey) -> Result<Vec<u8>, RuntimeError> {
        if let Some(failed) = self.failed.get_mut(key) {
            if failed.reported {
                return Ok(Vec::new());
            }
            failed.reported = true;
            return Ok(format!("fleetr agent: start failed: {}\n", failed.error).into_bytes());
        }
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
    fn image_forms_parse_and_others_are_rejected() {
        assert_eq!(
            parse_image("rootfs:/var/img/a").unwrap(),
            Image::Rootfs(PathBuf::from("/var/img/a"))
        );
        assert_eq!(
            parse_image("oci-layout:/var/img/a").unwrap(),
            Image::OciLayout(PathBuf::from("/var/img/a"))
        );
        // A bare registry reference is the third form (fleetr-runtime#23).
        assert_eq!(
            parse_image("docker.io/library/nginx").unwrap(),
            Image::Registry(ImageReference::parse("docker.io/library/nginx").unwrap())
        );
        assert_eq!(
            parse_image("nginx:1.27").unwrap(),
            Image::Registry(ImageReference::parse("nginx:1.27").unwrap())
        );
        for bad in ["rootfs:", "oci-layout:", "oci:/var/img/a", "UPPER/Case"] {
            let err = parse_image(bad).unwrap_err();
            assert!(err.contains("rootfs:<dir>"), "{err}");
            assert!(err.contains("oci-layout:<dir>"), "{err}");
            assert!(err.contains("registry reference"), "{err}");
        }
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
        /// Starts to refuse (without registering, like fleetr-runtime)
        /// before succeeding.
        fail_starts: usize,
        /// Limits of every successful start, in order.
        started_limits: Vec<Limits>,
        /// The full spec of every successful start, in order.
        started: Vec<Spec>,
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
            if self.fail_starts > 0 {
                self.fail_starts -= 1;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "exec /missing: no such file or directory",
                ));
            }
            self.containers.insert(id.to_string(), State::Running);
            self.started_limits.push(spec.limits);
            self.started.push(spec.clone());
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

    /// Write a one-layer OCI layout whose config is `config` (the inner
    /// `config` object) and whose layer holds `/w`.
    fn layout_fixture(dir: &Path, config: serde_json::Value) -> PathBuf {
        use fleetr_runtime::oci::{
            digest, single_file_tar, CONFIG_MEDIA_TYPE, LAYER_MEDIA_TYPE, MANIFEST_MEDIA_TYPE,
        };
        let layout = dir.join("layout");
        let layer = single_file_tar("w", b"binary-bytes").unwrap();
        let layer_digest = digest(&layer);
        let config = serde_json::to_vec(&serde_json::json!({
            "architecture": "amd64",
            "os": "linux",
            "config": config,
            "rootfs": { "type": "layers", "diff_ids": [layer_digest] },
        }))
        .unwrap();
        let config_digest = digest(&config);
        let manifest = serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "mediaType": MANIFEST_MEDIA_TYPE,
            "config": { "mediaType": CONFIG_MEDIA_TYPE, "digest": config_digest, "size": config.len() },
            "layers": [{ "mediaType": LAYER_MEDIA_TYPE, "digest": layer_digest, "size": layer.len() }],
        }))
        .unwrap();
        let manifest_digest = digest(&manifest);
        let index = serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "manifests": [{ "mediaType": MANIFEST_MEDIA_TYPE, "digest": manifest_digest, "size": manifest.len() }],
        }))
        .unwrap();
        let blobs = layout.join("blobs/sha256");
        std::fs::create_dir_all(&blobs).unwrap();
        for blob in [&layer, &config, &manifest] {
            std::fs::write(blobs.join(&digest(blob)["sha256:".len()..]), blob).unwrap();
        }
        std::fs::write(
            layout.join("oci-layout"),
            br#"{"imageLayoutVersion":"1.0.0"}"#,
        )
        .unwrap();
        std::fs::write(layout.join("index.json"), index).unwrap();
        layout
    }

    fn oci_spec(layout: &Path) -> Container {
        Container {
            name: "main".into(),
            image: format!("oci-layout:{}", layout.display()),
            ..Container::default()
        }
    }

    #[test]
    fn oci_layout_unpacks_and_applies_image_config() {
        let dir = specs_dir("oci-config");
        let layout = layout_fixture(
            &dir,
            serde_json::json!({
                "Entrypoint": ["/w"],
                "Cmd": ["serve"],
                "Env": ["GREETING=from-image", "PATH=/usr/bin"],
                "WorkingDir": "/srv",
            }),
        );
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        // The spec omits command and overrides one config env var.
        let mut wanted = oci_spec(&layout);
        wanted.env = [("GREETING".to_string(), "from-spec".to_string())].into();
        rt.start(&key(), &wanted).unwrap();

        assert_eq!(rt.list()[0].state, ContainerState::Running);
        assert_eq!(rt.list()[0].spec, wanted, "listed under the wanted spec");
        let started = rt.rt.started[0].clone();
        assert_eq!(started.args, ["/w", "serve"], "Entrypoint+Cmd runs");
        assert_eq!(started.env["GREETING"], "from-spec", "spec env wins");
        assert_eq!(started.env["PATH"], "/usr/bin", "config env is the base");
        assert_eq!(started.working_dir, PathBuf::from("/srv"));
        // Unpacked per container under the state dir, layer content present.
        assert_eq!(
            started.rootfs,
            dir.join(IMAGES_DIR).join(id(&key())).join("rootfs")
        );
        assert_eq!(
            std::fs::read(started.rootfs.join("w")).unwrap(),
            b"binary-bytes"
        );

        // Stop removes the unpacked tree.
        rt.stop(&key()).unwrap();
        assert!(!dir.join(IMAGES_DIR).join(id(&key())).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_command_overrides_entrypoint_and_cmd() {
        let dir = specs_dir("oci-override");
        let layout = layout_fixture(
            &dir,
            serde_json::json!({ "Entrypoint": ["/w"], "Cmd": ["serve"] }),
        );
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        let mut wanted = oci_spec(&layout);
        wanted.command = vec!["/w".into(), "debug".into()];
        rt.start(&key(), &wanted).unwrap();
        assert_eq!(rt.rt.started[0].args, ["/w", "debug"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_layout_lists_exited_with_the_error_in_output() {
        let dir = specs_dir("oci-corrupt");
        let layout = dir.join("layout");
        std::fs::create_dir_all(&layout).unwrap();
        std::fs::write(layout.join("index.json"), b"not json").unwrap();
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));

        let wanted = oci_spec(&layout);
        let err = rt.start(&key(), &wanted).unwrap_err();
        assert!(format!("{err:?}").contains("unpack oci-layout"), "{err:?}");
        // Visible state: listed exited under the wanted spec (backoff and
        // restart counting key off exactly this), not absent.
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].spec, wanted);
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        // The error reaches the Pod logs once.
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("start failed"), "{out}");
        assert!(out.contains("unpack oci-layout"), "{out}");
        assert!(rt.take_output(&key()).unwrap().is_empty());
        // A second start without a stop is refused, like a real container.
        assert!(matches!(
            rt.start(&key(), &wanted),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The plan's stop clears the failure; fixing the layout and
        // starting again (the backoff-delayed retry) succeeds.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        let fixed = layout_fixture(&dir, serde_json::json!({ "Entrypoint": ["/w"] }));
        rt.start(&key(), &oci_spec(&fixed)).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_without_entrypoint_or_command_fails_visibly() {
        let dir = specs_dir("oci-noentry");
        let layout = layout_fixture(&dir, serde_json::json!({}));
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        assert!(rt.start(&key(), &oci_spec(&layout)).is_err());
        assert_eq!(rt.list()[0].state, ContainerState::Exited { code: -1 });
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("no Entrypoint/Cmd"), "{out}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn inner_runtime_start_failure_lists_exited_with_the_error_in_output() {
        let dir = specs_dir("oci-inner-fail");
        let layout = layout_fixture(&dir, serde_json::json!({ "Entrypoint": ["/missing"] }));
        // The unpack succeeds; the inner runtime then refuses the start
        // (missing Entrypoint binary) without registering anything.
        let mut rt = OciRuntime::with_specs_path(
            FakeRuntime {
                fail_starts: 1,
                ..FakeRuntime::default()
            },
            dir.join(SPECS_FILE),
        );
        let wanted = oci_spec(&layout);
        let err = rt.start(&key(), &wanted).unwrap_err();
        assert!(format!("{err:?}").contains("exec /missing"), "{err:?}");
        assert!(rt.rt.containers.is_empty(), "nothing registered inside");
        // Visible state, exactly once: listed exited under the wanted
        // spec so backoff applies, instead of absent (which the plan
        // would retry every tick, re-unpacking the layout each time).
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].spec, wanted);
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("start failed"), "{out}");
        assert!(out.contains("exec /missing"), "{out}");
        assert!(rt.take_output(&key()).unwrap().is_empty());
        assert!(matches!(
            rt.start(&key(), &wanted),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The plan's stop clears the failure (and the unpacked tree);
        // the backoff-delayed retry then succeeds.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        assert!(!dir.join(IMAGES_DIR).join(id(&key())).exists());
        rt.start(&key(), &wanted).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        assert_eq!(rt.rt.started.len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spec_table_persist_failure_lists_exited_with_the_error_in_output() {
        let dir = specs_dir("persist-fail");
        // A regular file where the state dir should be: the spec table
        // cannot be written, so the container must not start unadoptable
        // — and must not vanish into a per-tick retry either.
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), blocker.join(SPECS_FILE));
        let err = rt.start(&key(), &spec()).unwrap_err();
        assert!(format!("{err:?}").contains("persist spec table"), "{err:?}");
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].spec, spec());
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("persist spec table"), "{out}");
        assert!(matches!(
            rt.start(&key(), &spec()),
            Err(RuntimeError::AlreadyExists(_))
        ));
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Fixture registry transport: canned routes, request counting.
    struct FixtureTransport {
        routes: std::sync::Mutex<
            BTreeMap<String, std::collections::VecDeque<fleetr_runtime::registry::Response>>,
        >,
        requests: std::sync::Mutex<Vec<String>>,
    }

    impl FixtureTransport {
        fn new() -> Self {
            FixtureTransport {
                routes: std::sync::Mutex::new(BTreeMap::new()),
                requests: std::sync::Mutex::new(Vec::new()),
            }
        }
        fn route(&self, url: &str, body: Vec<u8>) {
            self.routes
                .lock()
                .unwrap()
                .entry(url.to_owned())
                .or_default()
                .push_back(fleetr_runtime::registry::Response {
                    status: 200,
                    headers: vec![],
                    body,
                });
        }
        fn count(&self, part: &str) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|u| u.contains(part))
                .count()
        }
    }

    impl Transport for FixtureTransport {
        fn get(
            &self,
            url: &str,
            _headers: &[(String, String)],
        ) -> Result<fleetr_runtime::registry::Response, fleetr_runtime::registry::PullError>
        {
            self.requests.lock().unwrap().push(url.to_owned());
            self.routes
                .lock()
                .unwrap()
                .get_mut(url)
                .and_then(std::collections::VecDeque::pop_front)
                .ok_or_else(|| {
                    fleetr_runtime::registry::PullError::NotFound(format!("fixture: {url}"))
                })
        }
    }

    /// Queue one image version for `owner/<repo>`:latest` on the
    /// fixture; queueing a second version for the same repo models the
    /// tag moving. Returns the manifest digest.
    fn route_registry_image(fixture: &FixtureTransport, repo: &str, content: &[u8]) -> String {
        use fleetr_runtime::oci::{
            digest, single_file_tar, CONFIG_MEDIA_TYPE, LAYER_MEDIA_TYPE, MANIFEST_MEDIA_TYPE,
        };
        let layer = single_file_tar("w", content).unwrap();
        let config = serde_json::to_vec(&serde_json::json!({
            "architecture": "amd64",
            "os": "linux",
            "config": { "Entrypoint": ["/w"], "Env": ["GREETING=from-image"] },
            "rootfs": { "type": "layers", "diff_ids": [digest(&layer)] },
        }))
        .unwrap();
        let manifest = serde_json::to_vec(&serde_json::json!({
            "schemaVersion": 2,
            "mediaType": MANIFEST_MEDIA_TYPE,
            "config": { "mediaType": CONFIG_MEDIA_TYPE, "digest": digest(&config), "size": config.len() },
            "layers": [{ "mediaType": LAYER_MEDIA_TYPE, "digest": digest(&layer), "size": layer.len() }],
        }))
        .unwrap();
        let base = format!("https://ghcr.io/v2/owner/{repo}");
        fixture.route(&format!("{base}/manifests/latest"), manifest.clone());
        fixture.route(&format!("{base}/blobs/{}", digest(&config)), config);
        fixture.route(&format!("{base}/blobs/{}", digest(&layer)), layer);
        digest(&manifest)
    }

    fn registry_fixture() -> Arc<FixtureTransport> {
        let fixture = Arc::new(FixtureTransport::new());
        route_registry_image(&fixture, "app", b"binary-bytes");
        fixture
    }

    fn registry_runtime(dir: &Path, fixture: Arc<FixtureTransport>) -> OciRuntime<FakeRuntime> {
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        rt.transport = fixture;
        rt.pull = Some(PullSettings {
            policy: PullPolicy::IfNotPresent,
            credentials: None,
            max_bytes: None,
        });
        rt
    }

    #[test]
    fn registry_image_pulls_through_cache_and_second_start_hits_it() {
        let dir = specs_dir("registry-pull");
        let fixture = registry_fixture();
        let mut rt = registry_runtime(&dir, fixture.clone());
        let wanted = Container {
            name: "main".into(),
            image: "ghcr.io/owner/app".into(),
            ..Container::default()
        };
        rt.start(&key(), &wanted).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let started = rt.rt.started[0].clone();
        assert_eq!(started.args, vec!["/w".to_owned()], "image Entrypoint runs");
        assert_eq!(
            started.env.get("GREETING").map(String::as_str),
            Some("from-image")
        );
        assert!(
            started.rootfs.join("w").exists(),
            "cached rootfs is the lower layer"
        );
        assert!(started.rootfs.starts_with(dir.join(IMAGE_CACHE_DIR)));
        assert_eq!(fixture.count("/manifests/"), 1);

        // A second container of the same image is a cache hit: no fetch.
        let other = ContainerKey {
            pod: "web-1".into(),
            container: "main".into(),
        };
        rt.start(&other, &wanted).unwrap();
        assert_eq!(
            fixture.count("/manifests/"),
            1,
            "second start served from cache"
        );
        assert_eq!(
            rt.rt.started[1].rootfs, started.rootfs,
            "shared cached rootfs"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn registry_pull_failure_is_a_visible_exited_container() {
        let dir = specs_dir("registry-fail");
        // No routes: the pull 404s.
        let fixture = Arc::new(FixtureTransport::new());
        let mut rt = registry_runtime(&dir, fixture);
        let wanted = Container {
            name: "main".into(),
            image: "ghcr.io/owner/missing".into(),
            ..Container::default()
        };
        let err = rt.start(&key(), &wanted).unwrap_err();
        assert!(format!("{err:?}").contains("pull image"), "{err:?}");
        assert!(rt.rt.containers.is_empty(), "nothing registered inside");
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].spec, wanted);
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("pull image ghcr.io/owner/missing"), "{out}");
        assert!(out.contains("not found"), "{out}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_keeps_rootfs_of_container_started_before_tag_moved() {
        let dir = specs_dir("tag-move");
        let fixture = Arc::new(FixtureTransport::new());
        // v1, then the tag moves to v2; a third image forces an
        // eviction pass after the move.
        route_registry_image(&fixture, "app", b"v1-bytes");
        route_registry_image(&fixture, "app", b"v2-bytes-longer");
        route_registry_image(&fixture, "other", b"other-bytes");
        let wanted = Container {
            name: "main".into(),
            image: "ghcr.io/owner/app".into(),
            ..Container::default()
        };
        let mut rt = registry_runtime(&dir, fixture.clone());
        rt.pull.as_mut().unwrap().policy = PullPolicy::Always;
        // A starts on v1.
        rt.start(&key(), &wanted).unwrap();
        let v1_rootfs = rt.rt.started[0].rootfs.clone();
        assert_eq!(std::fs::read(v1_rootfs.join("w")).unwrap(), b"v1-bytes");
        // B starts after the tag moved: v2, and the ref index now
        // points at v2. Protecting only the reference's current digest
        // would leave A's v1 rootfs evictable from here on.
        let other_key = ContainerKey {
            pod: "web-1".into(),
            container: "main".into(),
        };
        rt.start(&other_key, &wanted).unwrap();
        let v2_rootfs = rt.rt.started[1].rootfs.clone();
        assert_ne!(v1_rootfs, v2_rootfs);
        assert_eq!(
            std::fs::read(v2_rootfs.join("w")).unwrap(),
            b"v2-bytes-longer"
        );

        // Agent restart: A and B are adopted from the persisted spec
        // table, started-with digests included.
        let mut fake = FakeRuntime::default();
        fake.containers.insert(id(&key()), State::Running);
        fake.containers.insert(id(&other_key), State::Running);
        let mut rt = OciRuntime::with_specs_path(fake, dir.join(SPECS_FILE));
        rt.transport = fixture;
        rt.pull = Some(PullSettings {
            policy: PullPolicy::Always,
            credentials: None,
            // One byte: eviction must remove everything it may.
            max_bytes: Some(1),
        });
        assert_eq!(rt.list().len(), 2, "both containers adopted");
        // C's pull runs eviction under the tight cap. A (v1) and B (v2)
        // are listed, so both rootfs trees must survive.
        let third_key = ContainerKey {
            pod: "web-2".into(),
            container: "main".into(),
        };
        let third = Container {
            name: "main".into(),
            image: "ghcr.io/owner/other".into(),
            ..Container::default()
        };
        rt.start(&third_key, &third).unwrap();
        assert!(
            v1_rootfs.join("w").exists(),
            "v1 rootfs of adopted container A survives eviction"
        );
        assert!(
            v2_rootfs.join("w").exists(),
            "v2 rootfs of adopted container B survives eviction"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
