//! Adapter from [`fleetr_runtime::Runtime`] to the agent's [`ContainerRuntime`].
//!
//! A container is identified to the runtime as `<pod>.<container>@<rev>`
//! when the Pod uid is known (`<rev>` is the uid's create revision, so a
//! container of a previous incarnation of the same Pod name lists under
//! its old uid and is stopped and replaced), and as the legacy
//! `<pod>.<container>` when it is not (empty uid: adopted by name). The image of a
//! container is `rootfs:<dir>` (an unpacked root filesystem used read-only as
//! the lower layer), `oci-layout:<dir>` (a local OCI image layout,
//! unpacked once per manifest digest under `<state_dir>/.images/<hex>/`
//! via `fleetr_runtime::oci::unpack_layout`, fleetr#115, and shared
//! read-only by every container of the same layout content), or a registry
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
//! Per-run incarnation (fleetr#254): each start is assigned a fresh
//! non-zero `RunningContainer.incarnation`, persisted in the spec table
//! beside the spec before the container starts, so the listing is
//! stable across listings of the same run, differs after a restart
//! (including one entirely between agent ticks), and survives agent
//! restart adoption. Containers with no recorded incarnation -- a spec
//! table written before incarnations were recorded, or an orphan with
//! no spec entry -- list incarnation 0 (unknown), which keeps the
//! agent's old probe-state behaviour for that run.
//!
//! Exec probes (fleetr#256): [`OciRuntime::exec_executor`] hands the
//! agent's `ExecProbeRunner` a thread-safe handle that runs the probe
//! command inside the container through the inner runtime's namespace
//! entry (`Runtime::exec`, fleetr-runtime#61), keyed by the same
//! uid-encoded runtime id as every other operation. There is no
//! host-side fallback: a container that is not running, a refused
//! namespace entry, a missing command and a timeout each fail the
//! probe with a distinct reason. Locking: the inner runtime sits
//! behind an `Arc<RwLock<_>>` shared by the adapter (agent tick) and
//! the executor handle (probe worker threads). Exec, `list`, `stats`
//! and the network syncs take the read lock and run concurrently with
//! each other, so a slow exec never stalls lease renewal, listing or
//! planning; only `start`/`stop` take the write lock and can wait for
//! an in-flight exec, bounded by that probe's timeout. Removing even
//! that wait needs a snapshot exec API in fleetr-runtime (resolve the
//! container under a short lock, then enter its namespaces lock-free);
//! hypothesis: the bounded wait is acceptable because the default
//! probe timeout (1 s) is well inside the lease TTL (3 s), to verify
//! by watching lease renewals on a host with slow Exec probes.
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
//! Pod networking (docs/networking.md): the agent hands the adapter the
//! Node slice through `ensure_network`, which ensures the bridge in the
//! runtime. A non-`hostNetwork` start then allocates the Pod IP from the
//! container records (`fleetr_runtime::ipam` over
//! `Runtime::record_allocations`, plus in-memory reservations for starts
//! in flight): a live sibling container means `Network::Join` into its
//! netns, otherwise `Network::New` with the Pod's retained or lowest free
//! address. No slice, a corrupt record, or an exhausted slice fails the
//! start visibly like any other start failure -- never a silent fall back
//! to host networking. `hostNetwork` starts are `Network::Host` and need
//! no slice.
//!
//! Cached `oci-layout:` trees survive stop (another container may share
//! the tree, and a restart of the same image must not re-unpack); a
//! bounded prune keeps at most `MAX_CACHED_LAYOUT_IMAGES` of them,
//! evicting least recently used first and never one a listed container
//! uses. A tree whose inventory no longer matches its metadata
//! (truncated or partially removed) is re-unpacked, never served;
//! when a listed container still uses the damaged tree, repair renames
//! it aside (preserving its inode for the mounted lower layer) instead
//! of deleting it, and the prune removes the aside copy once no listed
//! container references that digest.

use fleetr_agent::net::PodNetwork;
use fleetr_agent::sync::RuntimeError;
use fleetr_agent::{
    ContainerKey, ContainerRuntime, ContainerState, ContainerStats, ExecExecutor, RunningContainer,
};
use fleetr_api::types::{Container, Resources};
use fleetr_runtime::cache::{DockerConfig, ImageCache, PullPolicy, RegistryCredentials};
use fleetr_runtime::ipam::{self, IpamError, RecordAllocation};
use fleetr_runtime::oci::ImageConfig;
use fleetr_runtime::registry::{HttpTransport, ImageReference, Transport};
use fleetr_runtime::{
    ExecError, ExecOutput, Info, Ipv4Net, Limits, Network, Runtime, Spec, State, Stats,
};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

const ROOTFS_PREFIX: &str = "rootfs:";
const OCI_LAYOUT_PREFIX: &str = "oci-layout:";

/// Unpacked `oci-layout:` images live under
/// `<state_dir>/.images/<manifest-hex>/`, keyed by content. The leading
/// dot keeps the runtime's adoption scan (which skips ids starting with
/// `.`) from mistaking the directory for a container.
const IMAGES_DIR: &str = ".images";

/// Bound on cached `oci-layout:` trees kept under `.images/`; the prune
/// never evicts a tree a listed container uses, so the bound can be
/// exceeded only while that many layout containers are listed.
const MAX_CACHED_LAYOUT_IMAGES: usize = 8;

/// Metadata file inside a cached layout entry, beside its `rootfs/`.
const LAYOUT_METADATA_FILE: &str = "metadata.json";

/// Prefix of a damaged cached layout entry renamed aside by repair
/// while a listed container still uses its tree:
/// `.aside-<manifest-hex>-<unique>` under `.images/`. The prune
/// removes an aside copy once no listed container references its
/// digest, so asides cannot outlive the containers they protect.
const LAYOUT_ASIDE_PREFIX: &str = ".aside-";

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
    /// Every registered container, running or exited, with its Pod IP.
    fn list(&self) -> Vec<Info>;
    /// Current cgroup usage of container `id` (fleetr#146).
    fn stats(&self, id: &str) -> Option<Stats>;
    fn log_path(&self, id: &str) -> Option<PathBuf>;
    /// Idempotently create the Pod bridge holding `gateway` for `slice`.
    fn ensure_bridge(&self, slice: Ipv4Net, gateway: Ipv4Addr, mtu: u32) -> std::io::Result<()>;
    /// Make the bridge's cluster-IP `/32`s exactly `desired`; returns
    /// the addresses that had to be (re-)added (fleetr#121).
    fn sync_cluster_ips(&self, desired: &BTreeSet<Ipv4Addr>)
        -> std::io::Result<BTreeSet<Ipv4Addr>>;
    /// Reconcile cross-Node Pod routes (fleetr-runtime#38).
    fn sync_node_routes(
        &self,
        desired: &BTreeMap<Ipv4Net, Ipv4Addr>,
        pod_cidr: Ipv4Net,
        keep: &BTreeSet<Ipv4Net>,
    ) -> std::io::Result<Vec<String>>;
    /// Reconcile the NAT egress table (fleetr-runtime#39).
    fn sync_nat_egress(
        &self,
        pod_cidr: Ipv4Net,
        service_cidr: Ipv4Net,
        nat_enabled: bool,
    ) -> std::io::Result<()>;
    /// This host's IPv4 interface addresses (fleetr#132).
    fn local_ipv4_addrs(&self) -> std::io::Result<Vec<(Ipv4Addr, u8)>>;
    /// Rescan the container records for their Pod IP claims; a corrupt
    /// record is an [`IpamError`], never a guess.
    fn record_allocations(&self) -> Result<Vec<RecordAllocation>, IpamError>;
    /// Run `argv` inside running container `id` (namespace entry,
    /// fleetr-runtime#61), bounded by `timeout`. `&self` so probe
    /// worker threads can exec concurrently under a read lock; never
    /// falls back to running the command on the host.
    fn exec(&self, id: &str, argv: &[String], timeout: Duration) -> Result<ExecOutput, ExecError>;
}

impl InnerRuntime for Runtime {
    fn start(&mut self, id: &str, spec: &Spec) -> std::io::Result<()> {
        Runtime::start(self, id, spec)
    }

    fn stop(&mut self, id: &str, grace: Duration) -> std::io::Result<()> {
        Runtime::stop(self, id, grace)
    }

    fn list(&self) -> Vec<Info> {
        Runtime::list(self)
    }

    fn stats(&self, id: &str) -> Option<Stats> {
        Runtime::stats(self, id)
    }

    fn log_path(&self, id: &str) -> Option<PathBuf> {
        Runtime::log_path(self, id)
    }

    fn ensure_bridge(&self, slice: Ipv4Net, gateway: Ipv4Addr, mtu: u32) -> std::io::Result<()> {
        Runtime::ensure_bridge(self, slice, gateway, mtu)
    }

    fn sync_cluster_ips(
        &self,
        desired: &BTreeSet<Ipv4Addr>,
    ) -> std::io::Result<BTreeSet<Ipv4Addr>> {
        Runtime::sync_cluster_ips(self, desired)
    }

    fn sync_node_routes(
        &self,
        desired: &BTreeMap<Ipv4Net, Ipv4Addr>,
        pod_cidr: Ipv4Net,
        keep: &BTreeSet<Ipv4Net>,
    ) -> std::io::Result<Vec<String>> {
        Runtime::sync_node_routes(self, desired, pod_cidr, keep)
    }

    fn sync_nat_egress(
        &self,
        pod_cidr: Ipv4Net,
        service_cidr: Ipv4Net,
        nat_enabled: bool,
    ) -> std::io::Result<()> {
        Runtime::sync_nat_egress(self, pod_cidr, service_cidr, nat_enabled)
    }

    fn local_ipv4_addrs(&self) -> std::io::Result<Vec<(Ipv4Addr, u8)>> {
        Runtime::local_ipv4_addrs(self)
    }

    fn record_allocations(&self) -> Result<Vec<RecordAllocation>, IpamError> {
        Runtime::record_allocations(self)
    }

    fn exec(&self, id: &str, argv: &[String], timeout: Duration) -> Result<ExecOutput, ExecError> {
        Runtime::exec(self, id, argv, timeout)
    }
}

pub struct OciRuntime<R = Runtime> {
    /// The inner runtime, shared with the Exec probe executor handle
    /// (see the module docs for the locking design).
    rt: Arc<RwLock<R>>,
    /// What each running container was started from, as the agent compares specs.
    specs: BTreeMap<ContainerKey, Container>,
    /// Manifest digest of the registry image each container actually
    /// started with (absent for `rootfs:`/`oci-layout:` and for entries
    /// persisted before digests were recorded). Eviction protects
    /// these, not whatever the reference resolves to now: a tag can
    /// move after a container starts, and its rootfs is the digest it
    /// started with. Persisted with the spec table for adoption.
    digests: BTreeMap<ContainerKey, String>,
    /// Manifest digest of the `oci-layout:` image each container started
    /// with (absent for the other image forms). The layout prune
    /// protects these trees; persisted with the spec table so an adopted
    /// container's tree survives a restart prune even if the layout on
    /// disk has since changed or vanished.
    layout_digests: BTreeMap<ContainerKey, String>,
    /// Per-run incarnation id of each container (fleetr#254): assigned
    /// fresh at every start and persisted with the spec table, so an
    /// adopted container keeps the incarnation of the run the previous
    /// agent started. Absent (listed as 0, unknown) only for entries
    /// persisted before incarnations were recorded.
    incarnations: BTreeMap<ContainerKey, u64>,
    /// Next incarnation id to hand out. Seeded from the clock and pid
    /// at construction and stepped by a large odd constant per start,
    /// so ids are non-zero, distinct within this process, and (short
    /// of a clock/pid collision) distinct from a previous agent's.
    next_incarnation: u64,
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
    /// The Node slice the agent last handed to `ensure_network`. Stored
    /// even when ensuring the bridge failed, so a direct start's error
    /// names the real cause (the missing bridge) instead of claiming no
    /// slice was assigned; the agent gates starts on the ensure outcome
    /// anyway.
    network: Option<PodNetwork>,
    /// Pod -> IP reserved by a start in flight, held only for the
    /// duration of the inner start: on success the container record holds
    /// the address, on failure no record exists and the IP is reusable.
    reservations: BTreeMap<String, Ipv4Addr>,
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
    /// Fresh incarnation id for this attempt, so a failed start never
    /// lists under a previous run's incarnation.
    incarnation: u64,
    /// The network mode the start was attempted with, so the exited
    /// listing does not look like a mode flip to the sync plan.
    host_network: bool,
    error: String,
    /// Whether `take_output` already returned the error into the Pod logs.
    reported: bool,
}

/// The runtime id of a container; the runtime allows up to 64 bytes without `/`.
///
/// The Pod uid rides in the id so a container started for a previous
/// incarnation of the same Pod name is reported with its old uid (and
/// stopped and replaced by the agent planner) even after an agent
/// restart, when only the id and the persisted spec table survive. A
/// server-assigned uid is `Pod/<pod>@<createRevision>`; only the
/// revision is appended, as `@<rev>`, since the Pod name is already in
/// the id. Any other non-empty uid is hex-encoded after `@x`, so the
/// encoding round-trips exactly. An empty uid (unknown, adopted from a
/// listing without uids) keeps the legacy `<pod>.<container>` id, which
/// the planner adopts by name. The parse in [`key_from_id`] splits on
/// the last `.` and `@`, as the legacy parse did for `.`; `list` only
/// trusts the parsed uid when the parsed names match the recorded Pod
/// grouping, so a name containing those characters degrades to the
/// empty-uid adoption path rather than a wrong uid.
fn id(key: &ContainerKey) -> String {
    if key.uid.is_empty() {
        return format!("{}.{}", key.pod, key.container);
    }
    if let Some(rev) = key
        .uid
        .strip_prefix(&format!("Pod/{}@", key.pod))
        .filter(|rev| !rev.is_empty() && rev.bytes().all(|b| b.is_ascii_digit()))
    {
        return format!("{}.{}@{rev}", key.pod, key.container);
    }
    let hex: String = key.uid.bytes().map(|b| format!("{b:02x}")).collect();
    format!("{}.{}@x{hex}", key.pod, key.container)
}

/// The key a runtime id encodes, inverse of [`id`]. A legacy id without
/// `@` yields an empty uid (unknown; adopted by name). `None` for an id
/// that does not parse (empty Pod or container, a malformed uid suffix).
fn key_from_id(cid: &str) -> Option<ContainerKey> {
    let (base, uid_suffix) = match cid.rsplit_once('@') {
        Some((base, suffix)) => (base, Some(suffix)),
        None => (cid, None),
    };
    let (pod, container) = base.rsplit_once('.')?;
    if pod.is_empty() || container.is_empty() {
        return None;
    }
    let uid = match uid_suffix {
        None => String::new(),
        Some(rev) if !rev.is_empty() && rev.bytes().all(|b| b.is_ascii_digit()) => {
            format!("Pod/{pod}@{rev}")
        }
        Some(hex) => {
            let hex = hex.strip_prefix('x')?;
            if hex.is_empty() || !hex.len().is_multiple_of(2) {
                return None;
            }
            let bytes: Option<Vec<u8>> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).ok())
                .collect();
            String::from_utf8(bytes?).ok()?
        }
    };
    Some(ContainerKey {
        pod: pod.to_string(),
        uid,
        container: container.to_string(),
    })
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
    /// `oci-layout:<dir>`: a local OCI image layout, unpacked once per
    /// manifest digest into the shared cache.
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

/// Metadata stored beside a cached `oci-layout:` tree, written after a
/// complete unpack and before the tree is renamed into place, so its
/// presence plus a matching tree inventory is what makes a cache entry
/// servable. The image config is stored because a cache hit must apply
/// Entrypoint/Cmd/Env/WorkingDir without re-reading the layout blobs.
#[derive(serde::Serialize, serde::Deserialize)]
struct CachedLayoutMetadata {
    manifest_digest: String,
    entrypoint: Vec<String>,
    cmd: Vec<String>,
    env: Vec<String>,
    working_dir: String,
    skipped_special_files: usize,
    /// Entry count and total bytes of the unpacked tree at unpack time;
    /// a later walk that disagrees means the tree was truncated or
    /// partially removed and must be re-unpacked, never served.
    entries: u64,
    bytes: u64,
    /// Last start that used this tree (unix nanos), for prune order.
    last_used_unix_nanos: u64,
}

impl CachedLayoutMetadata {
    fn config(&self) -> ImageConfig {
        ImageConfig {
            entrypoint: self.entrypoint.clone(),
            cmd: self.cmd.clone(),
            env: self.env.clone(),
            working_dir: self.working_dir.clone(),
        }
    }
}

/// Whether `name` is a cache entry directory name: the hex half of a
/// `sha256:<hex>` manifest digest.
fn is_manifest_hex(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The manifest hex of a well-formed repair aside directory name
/// (see [`LAYOUT_ASIDE_PREFIX`]), or `None` for any other name.
fn aside_manifest_hex(name: &str) -> Option<&str> {
    let rest = name.strip_prefix(LAYOUT_ASIDE_PREFIX)?;
    let (hex, unique) = rest.split_at_checked(64)?;
    (is_manifest_hex(hex) && unique.starts_with('-') && unique.len() > 1).then_some(hex)
}

fn now_unix_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

/// Seed for the per-start incarnation ids (see `OciRuntime`): clock
/// nanos mixed with the pid, forced non-zero. Ids only need to differ
/// between successive runs of one container, never to be ordered or
/// guessable-proof, so no randomness source is needed.
fn incarnation_seed() -> u64 {
    let seed = now_unix_nanos() ^ (u64::from(std::process::id()) << 32);
    if seed == 0 {
        1
    } else {
        seed
    }
}

/// The manifest digest a layout resolves to for this host: the same
/// selection `fleetr_runtime::oci::unpack_layout` makes (exact
/// linux/host-arch descriptor wins, platform-less otherwise, nested
/// indexes followed and digest-verified), so the cache key is the
/// identity of the tree an unpack would produce. The manifest blob
/// itself is not read here: on a cache miss `unpack_layout` verifies
/// it, and on a hit the tree was unpacked from a verified blob with
/// this digest, so a layout corrupted after the fact cannot poison it.
fn layout_manifest_digest(layout: &Path) -> Result<String, String> {
    const MAX_INDEX_DEPTH: usize = 8;
    let host = match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    };
    let select = |index: &serde_json::Value, what: &str| -> Result<serde_json::Value, String> {
        let manifests = index["manifests"]
            .as_array()
            .ok_or_else(|| format!("{what} has no manifests array"))?;
        let mut platformless = None;
        let mut available = Vec::new();
        for m in manifests {
            match m.get("platform") {
                None => platformless = platformless.or_else(|| Some(m.clone())),
                Some(p) => {
                    let arch = p["architecture"].as_str().unwrap_or("?");
                    let os = p["os"].as_str().unwrap_or("linux");
                    available.push(format!("{os}/{arch}"));
                    if arch == host && os == "linux" {
                        return Ok(m.clone());
                    }
                }
            }
        }
        platformless.ok_or_else(|| {
            format!(
                "no manifest for linux/{host} in {what} (available: {})",
                available.join(", ")
            )
        })
    };
    let index_bytes = std::fs::read(layout.join("index.json"))
        .map_err(|e| format!("cannot read index.json: {e}"))?;
    let index: serde_json::Value = serde_json::from_slice(&index_bytes)
        .map_err(|e| format!("index.json is not valid JSON: {e}"))?;
    let mut descriptor = select(&index, "index.json")?;
    for depth in 0..=MAX_INDEX_DEPTH {
        let digest = descriptor["digest"]
            .as_str()
            .ok_or_else(|| "manifest descriptor has no digest".to_string())?
            .to_string();
        let hex = digest
            .strip_prefix("sha256:")
            .filter(|h| is_manifest_hex(h))
            .ok_or_else(|| format!("manifest digest {digest:?} is not sha256:<hex>"))?
            .to_string();
        match descriptor["mediaType"].as_str() {
            None
            | Some(fleetr_runtime::oci::MANIFEST_MEDIA_TYPE)
            | Some("application/vnd.docker.distribution.manifest.v2+json") => {
                return Ok(digest);
            }
            Some(fleetr_runtime::oci::INDEX_MEDIA_TYPE)
            | Some("application/vnd.docker.distribution.manifest.list.v2+json") => {
                if depth == MAX_INDEX_DEPTH {
                    return Err(format!(
                        "image index nested deeper than {MAX_INDEX_DEPTH} levels"
                    ));
                }
                let data = std::fs::read(layout.join("blobs/sha256").join(&hex))
                    .map_err(|e| format!("cannot read nested index blob {digest}: {e}"))?;
                if fleetr_runtime::oci::digest(&data) != digest {
                    return Err(format!("nested index blob digest mismatch: {digest}"));
                }
                let nested: serde_json::Value = serde_json::from_slice(&data)
                    .map_err(|e| format!("nested index is not valid JSON: {e}"))?;
                descriptor = select(&nested, "nested index")?;
            }
            Some(other) => {
                return Err(format!(
                    "unsupported descriptor media type {other:?} in image index \
                     (want a manifest or a nested index)"
                ));
            }
        }
    }
    unreachable!("the depth bound returns inside the loop")
}

/// Entry count and total bytes under `root`, not following symlinks.
/// A directory the agent cannot read (mode 000 in a layer, non-root
/// agent) counts as one entry and its subtree is skipped, the same way
/// at unpack and at validation time, so such an image still caches;
/// truncation inside it is then undetectable, which is the accepted
/// degradation for a tree the agent cannot inspect anyway.
fn tree_inventory(root: &Path) -> std::io::Result<(u64, u64)> {
    let mut entries = 0u64;
    let mut bytes = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let read = match std::fs::read_dir(&dir) {
            Ok(read) => read,
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied && dir != root => {
                continue;
            }
            Err(e) => return Err(e),
        };
        for entry in read {
            let entry = entry?;
            let metadata = std::fs::symlink_metadata(entry.path())?;
            entries = entries.saturating_add(1);
            bytes = bytes.saturating_add(metadata.len());
            if metadata.is_dir() {
                stack.push(entry.path());
            }
        }
    }
    Ok((entries, bytes))
}

/// Remove a cached tree, first making its directories writable: layer
/// modes can leave read-only directories a non-root agent could not
/// otherwise delete, which would wedge repair and prune forever.
fn remove_tree(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        match std::fs::symlink_metadata(&dir) {
            Ok(m) if m.is_dir() => {
                let _ = std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755));
                if let Ok(read) = std::fs::read_dir(&dir) {
                    for entry in read.flatten() {
                        if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                            stack.push(entry.path());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    std::fs::remove_dir_all(path)
}

/// Write the entry metadata atomically (temp file in the same
/// directory, then rename, like `persist_specs`): a crash mid-write
/// leaves the previous metadata, never a torn file the next start
/// would treat as damage and repair.
fn write_layout_metadata(entry: &Path, metadata: &CachedLayoutMetadata) -> std::io::Result<()> {
    let text = serde_json::to_string(metadata).map_err(std::io::Error::other)?;
    let tmp = entry.join(format!(
        ".{LAYOUT_METADATA_FILE}.tmp-{}-{}",
        std::process::id(),
        now_unix_nanos()
    ));
    let written = (|| {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&tmp, entry.join(LAYOUT_METADATA_FILE))
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

/// The cached tree for `digest`, if a complete one is present: metadata
/// naming this digest and a tree whose inventory still matches it. A
/// partial tree (interrupted unpack never renames into place, so this
/// means later truncation or removal) returns `None` and is repaired
/// by re-unpacking. A hit refreshes the last-used stamp for pruning.
fn cached_layout(images_dir: &Path, digest: &str) -> Option<(PathBuf, ImageConfig, usize)> {
    let hex = digest.strip_prefix("sha256:")?;
    let entry = images_dir.join(hex);
    let text = std::fs::read_to_string(entry.join(LAYOUT_METADATA_FILE)).ok()?;
    let mut metadata: CachedLayoutMetadata = serde_json::from_str(&text).ok()?;
    if metadata.manifest_digest != digest {
        return None;
    }
    let rootfs = entry.join("rootfs");
    match std::fs::symlink_metadata(&rootfs) {
        Ok(m) if m.is_dir() => {}
        _ => return None,
    }
    if tree_inventory(&rootfs).ok()? != (metadata.entries, metadata.bytes) {
        return None;
    }
    metadata.last_used_unix_nanos = now_unix_nanos();
    // Best effort: a failed stamp only skews prune order. The write
    // is atomic, so a crash mid-rewrite keeps the previous metadata
    // instead of corrupting it into a spurious repair.
    let _ = write_layout_metadata(&entry, &metadata);
    Some((rootfs, metadata.config(), metadata.skipped_special_files))
}

/// Keep at most [`MAX_CACHED_LAYOUT_IMAGES`] cached layout trees,
/// evicting least recently used first and never one in `referenced`
/// (a listed container's rootfs lower layer). Repair aside copies
/// (see [`LAYOUT_ASIDE_PREFIX`]) are removed as soon as their digest
/// is no longer referenced, regardless of the bound. Best effort: a
/// tree that cannot be removed stays and is retried on the next prune.
fn prune_layout_cache(images_dir: &Path, referenced: &BTreeSet<String>) {
    let Ok(read) = std::fs::read_dir(images_dir) else {
        return;
    };
    let mut entries: Vec<(u64, String, PathBuf)> = read
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(hex) = aside_manifest_hex(&name) {
                if !referenced.contains(&format!("sha256:{hex}")) {
                    let _ = remove_tree(&entry.path());
                }
                return None;
            }
            if !is_manifest_hex(&name) || !entry.path().is_dir() {
                return None;
            }
            let last_used = std::fs::read_to_string(entry.path().join(LAYOUT_METADATA_FILE))
                .ok()
                .and_then(|text| serde_json::from_str::<CachedLayoutMetadata>(&text).ok())
                .map(|m| m.last_used_unix_nanos)
                .unwrap_or(0);
            Some((last_used, name, entry.path()))
        })
        .collect();
    entries.sort();
    let mut count = entries.len();
    for (_, hex, path) in entries {
        if count <= MAX_CACHED_LAYOUT_IMAGES {
            break;
        }
        if referenced.contains(&format!("sha256:{hex}")) {
            continue;
        }
        if remove_tree(&path).is_ok() {
            count -= 1;
        }
    }
}

/// Resolve an `oci-layout:` image to its cached unpacked tree, unpacking
/// only on a cache miss: keyed by manifest digest under
/// `<state_dir>/.images/<hex>/`, shared read-only by every container of
/// the same layout content, and kept after stop until the bounded prune
/// evicts it. Returns the rootfs, image config, skipped-special count
/// and manifest digest. Every failure keeps the visible
/// `unpack oci-layout <dir>: ...` form the caller records.
fn ensure_layout_image(
    state_dir: &Path,
    layout: &Path,
    referenced: &BTreeSet<String>,
) -> Result<(PathBuf, ImageConfig, usize, String), String> {
    let digest = layout_manifest_digest(layout)
        .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
    let hex = digest
        .strip_prefix("sha256:")
        .expect("layout_manifest_digest validates the form")
        .to_string();
    let images_dir = state_dir.join(IMAGES_DIR);
    std::fs::create_dir_all(&images_dir)
        .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
    let mut keep = referenced.clone();
    keep.insert(digest.clone());
    if let Some((rootfs, config, skipped)) = cached_layout(&images_dir, &digest) {
        prune_layout_cache(&images_dir, &keep);
        return Ok((rootfs, config, skipped, digest));
    }
    // Miss or damaged entry: unpack beside the final name and rename
    // into place, so no start ever observes a partial tree.
    let tmp = images_dir.join(format!(".tmp-{hex}-{}", std::process::id()));
    let _ = remove_tree(&tmp);
    let unpacked = fleetr_runtime::oci::unpack_layout(layout, &tmp.join("rootfs"))
        .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
    let (entries, bytes) = tree_inventory(&tmp.join("rootfs"))
        .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
    let metadata = CachedLayoutMetadata {
        manifest_digest: digest.clone(),
        entrypoint: unpacked.config.entrypoint.clone(),
        cmd: unpacked.config.cmd.clone(),
        env: unpacked.config.env.clone(),
        working_dir: unpacked.config.working_dir.clone(),
        skipped_special_files: unpacked.skipped_special_files,
        entries,
        bytes,
        last_used_unix_nanos: now_unix_nanos(),
    };
    write_layout_metadata(&tmp, &metadata)
        .map_err(|e| format!("unpack oci-layout {}: {e}", layout.display()))?;
    let entry = images_dir.join(&hex);
    // The damaged entry the cache check rejected, if any. When a
    // listed container still uses its tree as a rootfs lower layer,
    // deleting it in place would pull files out from under that
    // container: rename it aside instead (the inode, and with it the
    // mounted lower layer, survives) and let the prune remove the
    // aside copy once the digest is unreferenced. Unreferenced, the
    // damaged entry is simply deleted.
    let mut aside: Option<PathBuf> = None;
    if entry.exists() {
        if referenced.contains(&digest) {
            let path = images_dir.join(format!(
                "{LAYOUT_ASIDE_PREFIX}{hex}-{}-{}",
                std::process::id(),
                now_unix_nanos()
            ));
            if let Err(e) = std::fs::rename(&entry, &path) {
                let _ = remove_tree(&tmp);
                return Err(format!("unpack oci-layout {}: {e}", layout.display()));
            }
            aside = Some(path);
        } else if let Err(e) = remove_tree(&entry) {
            let _ = remove_tree(&tmp);
            return Err(format!("unpack oci-layout {}: {e}", layout.display()));
        }
    }
    if let Err(e) = std::fs::rename(&tmp, &entry) {
        let _ = remove_tree(&tmp);
        // Another agent may have installed the same tree meanwhile.
        if let Some((rootfs, config, skipped)) = cached_layout(&images_dir, &digest) {
            prune_layout_cache(&images_dir, &keep);
            return Ok((rootfs, config, skipped, digest));
        }
        // Restore the damaged entry so the state is as it was found;
        // the aside copy must not be orphaned by a failed repair.
        if let Some(path) = &aside {
            if !entry.exists() {
                let _ = std::fs::rename(path, &entry);
            }
        }
        return Err(format!("unpack oci-layout {}: {e}", layout.display()));
    }
    prune_layout_cache(&images_dir, &keep);
    Ok((
        entry.join("rootfs"),
        unpacked.config,
        unpacked.skipped_special_files,
        digest,
    ))
}

/// Resolve a container spec to the runtime [`Spec`] to start, plus the
/// manifest digest of the registry image it resolved to and of the
/// `oci-layout:` image it resolved to (each `None` for the other image
/// forms): parse the image form and, for `oci-layout:`, resolve the
/// layout through the content-keyed cache under
/// `<state_dir>/.images/<hex>/` (a changed layout digest unpacks fresh;
/// an unchanged one reuses the shared tree) and apply the image config
/// the spec omits. `referenced_layouts` are the layout digests listed
/// containers use, which the cache prune must not evict. Every error is
/// an image-preparation failure the caller records as a visible exited
/// container.
fn resolve_spec(
    state_dir: Option<&Path>,
    key: &ContainerKey,
    spec: &Container,
    transport: &dyn Transport,
    pull: Option<&PullSettings>,
    referenced: &BTreeSet<String>,
    referenced_layouts: &BTreeSet<String>,
) -> Result<(Spec, Option<String>, Option<String>), String> {
    let limits = limits_of(spec.resources);
    match parse_image(&spec.image)? {
        Image::Rootfs(rootfs) => Ok((
            Spec {
                rootfs,
                args: spec.command.clone(),
                env: spec.env.clone(),
                working_dir: PathBuf::new(),
                limits,
                // Network mode and Pod grouping are stamped by `start`.
                ..Spec::default()
            },
            None,
            None,
        )),
        Image::OciLayout(layout) => {
            let state_dir = state_dir.ok_or_else(|| {
                "oci-layout: image needs an agent state dir to unpack into".to_string()
            })?;
            let (rootfs, config, skipped, digest) =
                ensure_layout_image(state_dir, &layout, referenced_layouts)?;
            if skipped > 0 {
                eprintln!(
                    "fleetr agent: {}: skipped {} device/fifo entries in the image layers",
                    id(key),
                    skipped
                );
            }
            Ok((
                spec_from_image_config(spec, rootfs, config, limits)?,
                None,
                Some(digest),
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
                None,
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
        // Network mode and Pod grouping are stamped by `start`.
        ..Spec::default()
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

/// The [`ExecExecutor`] handle [`OciRuntime::exec_executor`] hands to
/// the agent's `ExecProbeRunner`: a clone of the shared inner-runtime
/// lock, callable concurrently from probe worker threads. Each exec
/// holds only the read lock (see the module docs), resolves the
/// container through the uid-encoded runtime id, and maps the result
/// to the executor contract: `Ok(exit_code)` for a command that ran
/// (the runner passes 0 and fails any other code, naming it), and a
/// distinct failure reason per [`ExecError`] kind, preserving the
/// runtime's reason text. The command only ever runs inside the
/// container; there is no host-side fallback.
struct OciExecExecutor<R> {
    rt: Arc<RwLock<R>>,
}

impl<R: InnerRuntime + Send + Sync> ExecExecutor for OciExecExecutor<R> {
    fn exec(&self, key: &ContainerKey, command: &[String], timeout_ms: u64) -> Result<i32, String> {
        let timeout = Duration::from_millis(timeout_ms.max(1));
        let rt = self.rt.read().unwrap_or_else(|e| e.into_inner());
        match rt.exec(&id(key), command, timeout) {
            Ok(output) => Ok(output.exit_code),
            Err(e) => Err(exec_failure_reason(&e)),
        }
    }
}

/// A distinct probe failure reason per [`ExecError`] kind, with the
/// runtime's own reason text preserved after the kind prefix.
fn exec_failure_reason(error: &ExecError) -> String {
    let kind = match error {
        ExecError::NotRunning(_) => "not-running",
        ExecError::NamespaceEntry(_) => "namespace-entry refused",
        ExecError::CommandNotFound(_) => "command-not-found",
        ExecError::Timeout { .. } => "timeout",
        ExecError::InvalidInput(_) => "invalid-input",
        ExecError::Io(_) => "io",
    };
    format!("{kind}: {error}")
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

    /// The thread-safe Exec probe executor over this runtime, for
    /// the agent loop to build its `ExecProbeRunner` with
    /// (fleetr#256). See the module docs for the locking design.
    pub fn exec_executor(&self) -> Arc<dyn ExecExecutor> {
        self.exec_executor_handle()
    }
}

impl<R> OciRuntime<R> {
    /// Read-lock the inner runtime. Poison is recovered rather than
    /// propagated: a panicked probe worker must not wedge every later
    /// tick operation, and the runtime state a panic could leave is
    /// the same state `list` already reconciles against.
    fn inner(&self) -> RwLockReadGuard<'_, R> {
        self.rt.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Write-lock the inner runtime (only `start`/`stop` need `&mut`).
    fn inner_mut(&self) -> RwLockWriteGuard<'_, R> {
        self.rt.write().unwrap_or_else(|e| e.into_inner())
    }

    /// The thread-safe Exec probe executor over this runtime, for the
    /// agent loop to build its `ExecProbeRunner` with (fleetr#256).
    /// Cloning the handle shares the one inner runtime; it does not
    /// construct a second runtime over the state dir (which would
    /// adopt, and on drop kill, the first one's containers).
    pub(crate) fn exec_executor_handle(&self) -> Arc<dyn ExecExecutor>
    where
        R: InnerRuntime + Send + Sync + 'static,
    {
        Arc::new(OciExecExecutor {
            rt: self.rt.clone(),
        })
    }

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
            rt.list().into_iter().map(|info| info.id).collect();
        let SpecTable {
            mut specs,
            mut digests,
            mut layout_digests,
            mut incarnations,
        } = load_specs(&path);
        specs.retain(|key, _| listed.contains(&id(key)));
        digests.retain(|key, _| specs.contains_key(key));
        layout_digests.retain(|key, _| specs.contains_key(key));
        incarnations.retain(|key, _| specs.contains_key(key));
        let state_dir = path.parent().map(Path::to_path_buf);
        // Prune what a previous agent left under `.images/`: stale
        // unpack temporaries, and legacy per-container trees of
        // containers the runtime no longer lists (stopped while the
        // agent was down, or a crash before start). Content-keyed cache
        // entries stay for reuse, subject to the bounded prune, which
        // protects every adopted container's tree: it is its rootfs
        // lower layer.
        if let Some(dir) = &state_dir {
            let images_dir = dir.join(IMAGES_DIR);
            if let Ok(entries) = std::fs::read_dir(&images_dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    // Cache entries and repair aside copies stay: the
                    // prune below removes asides no adopted container
                    // references, and deleting one here would pull
                    // the tree from under an adopted container.
                    if is_manifest_hex(&name) || aside_manifest_hex(&name).is_some() {
                        continue;
                    }
                    if name.starts_with(".tmp-") || !listed.contains(&name) {
                        let _ = remove_tree(&entry.path());
                    }
                }
            }
            let referenced: BTreeSet<String> = layout_digests.values().cloned().collect();
            prune_layout_cache(&images_dir, &referenced);
        }
        OciRuntime {
            rt: Arc::new(RwLock::new(rt)),
            specs,
            digests,
            layout_digests,
            incarnations,
            next_incarnation: incarnation_seed(),
            read: BTreeMap::new(),
            specs_path: Some(path),
            state_dir,
            failed: BTreeMap::new(),
            transport: Arc::new(HttpTransport),
            pull: None,
            network: None,
            reservations: BTreeMap::new(),
        }
    }

    /// Best-effort removal of a key's legacy per-container unpacked
    /// tree (pre-cache agents unpacked under `.images/<id>/`). The
    /// content-keyed cached tree is deliberately not removed here:
    /// another container may share it and a restart must not re-unpack;
    /// the bounded prune owns its lifetime.
    fn remove_unpacked(&self, key: &ContainerKey) {
        if let Some(dir) = &self.state_dir {
            let _ = remove_tree(&dir.join(IMAGES_DIR).join(id(key)));
        }
    }

    /// Bounded prune of cached layout trees after a container stopped,
    /// protecting the trees listed containers still use.
    fn prune_layouts(&self) {
        if let Some(dir) = &self.state_dir {
            let referenced: BTreeSet<String> = self.layout_digests.values().cloned().collect();
            prune_layout_cache(&dir.join(IMAGES_DIR), &referenced);
        }
    }

    /// A fresh non-zero incarnation id for a new start, distinct from
    /// every id this process handed out and from any adopted run's.
    fn fresh_incarnation(&mut self) -> u64 {
        loop {
            let id = self.next_incarnation;
            // Large odd step: successive ids differ widely, and the
            // sequence cannot revisit a value within any real uptime.
            self.next_incarnation = id.wrapping_add(0x9e37_79b9_7f4a_7c15);
            if id != 0 && !self.incarnations.values().any(|&live| live == id) {
                return id;
            }
        }
    }

    /// Persist the spec table atomically (write-then-rename), so a crash
    /// mid-write leaves the previous table, never a torn one.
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
                        layout_manifest_digest: self.layout_digests.get(key).map(String::as_str),
                        incarnation: self.incarnations.get(key).copied().filter(|&id| id != 0),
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
            rt: Arc::new(RwLock::new(rt)),
            specs: BTreeMap::new(),
            digests: BTreeMap::new(),
            layout_digests: BTreeMap::new(),
            incarnations: BTreeMap::new(),
            next_incarnation: incarnation_seed(),
            read: BTreeMap::new(),
            specs_path: None,
            state_dir: None,
            failed: BTreeMap::new(),
            transport: Arc::new(HttpTransport),
            pull: None,
            network: None,
            reservations: BTreeMap::new(),
        }
    }
}

/// One spec-table entry on disk: the container spec plus the manifest
/// digest it started with, for registry and `oci-layout:` images.
#[derive(serde::Serialize)]
struct PersistedSpec<'a> {
    spec: &'a Container,
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest_digest: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    layout_manifest_digest: Option<&'a str>,
    /// Per-run incarnation id (fleetr#254); absent in tables written
    /// before it was recorded, which list incarnation 0 (unknown).
    #[serde(skip_serializing_if = "Option::is_none")]
    incarnation: Option<u64>,
}

/// Read a persisted spec table, returning the specs and the started-with
/// manifest digests (registry and `oci-layout:`). Entries written before
/// digests were recorded are
/// bare container specs and load with no digest. Any failure (missing,
/// corrupt, an id that does not parse back into a key) yields what
/// could be recovered, down to an empty table; the placeholder path in
/// `list` then stops unknown containers instead of adopting them, which
/// is safe but not seamless.
/// The restored spec table: specs plus the per-container facts
/// persisted beside them (started-with digests, incarnation ids).
#[derive(Default)]
struct SpecTable {
    specs: BTreeMap<ContainerKey, Container>,
    digests: BTreeMap<ContainerKey, String>,
    layout_digests: BTreeMap<ContainerKey, String>,
    incarnations: BTreeMap<ContainerKey, u64>,
}

fn load_specs(path: &Path) -> SpecTable {
    let empty = SpecTable::default();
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
    let mut layout_digests = BTreeMap::new();
    let mut incarnations = BTreeMap::new();
    for (cid, entry) in by_id {
        let Some(key) = key_from_id(&cid) else {
            continue;
        };
        // New entries wrap the spec; old entries are the spec itself.
        let (spec_value, digest, layout_digest, incarnation) = match entry.get("spec") {
            Some(spec) => (
                spec.clone(),
                entry
                    .get("manifest_digest")
                    .and_then(|d| d.as_str())
                    .map(str::to_string),
                entry
                    .get("layout_manifest_digest")
                    .and_then(|d| d.as_str())
                    .map(str::to_string),
                entry
                    .get("incarnation")
                    .and_then(|i| i.as_u64())
                    .filter(|&id| id != 0),
            ),
            None => (entry, None, None, None),
        };
        let Ok(spec) = serde_json::from_value::<Container>(spec_value) else {
            continue;
        };
        if let Some(digest) = digest {
            digests.insert(key.clone(), digest);
        }
        if let Some(digest) = layout_digest {
            layout_digests.insert(key.clone(), digest);
        }
        if let Some(incarnation) = incarnation {
            incarnations.insert(key.clone(), incarnation);
        }
        specs.insert(key, spec);
    }
    SpecTable {
        specs,
        digests,
        layout_digests,
        incarnations,
    }
}

/// Decide how a start joins the network, from the record snapshot.
///
/// `hostNetwork` is [`Network::Host`] and consults nothing: a corrupt
/// record or a missing slice must not block a Pod that needs no Pod IP.
/// Otherwise the slice must be known -- without one the start fails
/// visibly rather than falling back to the host network -- and the
/// snapshot must be readable, because the allocated set is exactly the
/// records and guessing around a corrupt one could double-allocate.
///
/// A live sibling container of the Pod (record present, process alive,
/// holding a Pod IP) means [`Network::Join`] against the lowest container
/// name among the live siblings: one netns per Pod, whichever member
/// happens to restart. Only with no live sibling is it [`Network::New`],
/// with the Pod's retained address when records remain or the lowest free
/// one otherwise. The returned address, when present, is the reservation
/// the caller holds for the duration of the inner start.
fn choose_network(
    host_network: bool,
    snapshot: Result<Vec<RecordAllocation>, IpamError>,
    network: Option<&PodNetwork>,
    pod: &str,
    container: &str,
    reservations: &BTreeMap<String, Ipv4Addr>,
) -> Result<(Network, Option<Ipv4Addr>), String> {
    if host_network {
        return Ok((Network::Host, None));
    }
    let network = network.ok_or_else(|| {
        format!(
            "cannot start {pod}.{container}: no Pod network slice is assigned \
             and ensured for this Node yet (status.podCidr); \
             non-hostNetwork Pods do not fall back to host networking"
        )
    })?;
    let records =
        snapshot.map_err(|e| format!("cannot allocate a Pod IP for {pod}.{container}: {e}"))?;
    let allocated = ipam::allocated(&records)
        .map_err(|e| format!("cannot allocate a Pod IP for {pod}.{container}: {e}"))?;
    let sibling = records
        .iter()
        .filter(|r| r.pod == pod && r.live && r.pod_ip.is_some())
        .filter(|r| r.container.as_deref() != Some(container))
        .min_by(|a, b| {
            a.container
                .as_deref()
                .unwrap_or(&a.id)
                .cmp(b.container.as_deref().unwrap_or(&b.id))
        });
    if let Some(sibling) = sibling {
        let sibling_id = match &sibling.container {
            Some(name) => format!("{pod}.{name}"),
            None => sibling.id.clone(),
        };
        return Ok((Network::Join { sibling_id }, None));
    }
    let slice = Ipv4Net::new(network.slice, network.prefix_len).ok_or_else(|| {
        format!(
            "cannot start {pod}.{container}: slice {}/{} is not a usable Pod slice",
            network.slice, network.prefix_len
        )
    })?;
    let ip = ipam::lowest_free(slice, network.gateway, &allocated, reservations, pod)
        .map_err(|e| format!("cannot allocate a Pod IP for {pod}.{container}: {e}"))?;
    Ok((
        Network::New {
            ip,
            gateway: network.gateway,
            mtu: network.mtu,
            prefix_len: network.prefix_len,
        },
        Some(ip),
    ))
}

impl<R: InnerRuntime> ContainerRuntime for OciRuntime<R> {
    fn ensure_network(&mut self, network: Option<&PodNetwork>) -> Result<(), RuntimeError> {
        match network {
            None => {
                self.network = None;
                Ok(())
            }
            Some(net) => {
                // Stored before ensuring, and kept on failure: see the
                // `network` field docs.
                self.network = Some(*net);
                let slice = Ipv4Net::new(net.slice, net.prefix_len).ok_or_else(|| {
                    other(format!(
                        "slice {}/{} is not a usable Pod slice",
                        net.slice, net.prefix_len
                    ))
                })?;
                self.inner()
                    .ensure_bridge(slice, net.gateway, net.mtu)
                    .map_err(other)
            }
        }
    }

    fn sync_service_addresses(
        &mut self,
        cluster_ips: &BTreeSet<Ipv4Addr>,
    ) -> Result<BTreeSet<Ipv4Addr>, RuntimeError> {
        // The /32s live on the bridge ensure_network created; without a
        // slice there is no bridge to hold them, and the proxy must not
        // bind cluster IPs that are not local.
        if self.network.is_none() {
            return Err(other(
                "no Pod slice assigned: cluster IPs need the ensured bridge",
            ));
        }
        self.inner().sync_cluster_ips(cluster_ips).map_err(other)
    }

    fn sync_node_routes(
        &mut self,
        desired: &BTreeMap<(Ipv4Addr, u8), Ipv4Addr>,
        pod_cidr: (Ipv4Addr, u8),
        keep: &BTreeSet<(Ipv4Addr, u8)>,
    ) -> Result<Vec<String>, RuntimeError> {
        if self.network.is_none() {
            return Err(other(
                "no Pod slice assigned: cross-Node routes wait for the ensured bridge",
            ));
        }
        let desired: BTreeMap<Ipv4Net, Ipv4Addr> = desired
            .iter()
            .filter_map(|((addr, prefix), gw)| Ipv4Net::new(*addr, *prefix).map(|net| (net, *gw)))
            .collect();
        let pod_cidr = Ipv4Net::new(pod_cidr.0, pod_cidr.1)
            .ok_or_else(|| other(format!("bad Pod CIDR {}/{}", pod_cidr.0, pod_cidr.1)))?;
        let keep: BTreeSet<Ipv4Net> = keep
            .iter()
            .filter_map(|(addr, prefix)| Ipv4Net::new(*addr, *prefix))
            .collect();
        self.inner()
            .sync_node_routes(&desired, pod_cidr, &keep)
            .map_err(other)
    }

    fn sync_nat_egress(
        &mut self,
        pod_cidr: (Ipv4Addr, u8),
        service_cidr: (Ipv4Addr, u8),
        nat_enabled: bool,
    ) -> Result<(), RuntimeError> {
        // The forward chain names the bridge; without a slice there
        // is no bridge to scope it to (same gate as routes).
        if self.network.is_none() {
            return Err(other(
                "no Pod slice assigned: NAT egress waits for the ensured bridge",
            ));
        }
        let pod_cidr = Ipv4Net::new(pod_cidr.0, pod_cidr.1)
            .ok_or_else(|| other(format!("bad Pod CIDR {}/{}", pod_cidr.0, pod_cidr.1)))?;
        let service_cidr = Ipv4Net::new(service_cidr.0, service_cidr.1).ok_or_else(|| {
            other(format!(
                "bad Service CIDR {}/{}",
                service_cidr.0, service_cidr.1
            ))
        })?;
        self.inner()
            .sync_nat_egress(pod_cidr, service_cidr, nat_enabled)
            .map_err(other)
    }

    fn host_ipv4_addrs(&self) -> Result<Vec<(Ipv4Addr, u8)>, RuntimeError> {
        self.inner().local_ipv4_addrs().map_err(other)
    }

    fn stats(&self, key: &ContainerKey) -> Option<ContainerStats> {
        self.inner().stats(&id(key)).map(|s| ContainerStats {
            cpu_usage_usec: s.cpu_usage_usec,
            memory_bytes: s.memory_bytes,
        })
    }

    fn start(
        &mut self,
        key: &ContainerKey,
        spec: &Container,
        host_network: bool,
    ) -> Result<(), RuntimeError> {
        if self.specs.contains_key(key) || self.failed.contains_key(key) {
            return Err(RuntimeError::AlreadyExists(key.clone()));
        }
        // Every failure below is recorded the same way: a visible exited
        // listing under the wanted spec (CrashLoop backoff delays the
        // retry, the restart count moves) with the error returned once by
        // `take_output` into the Pod logs — never an absent container the
        // plan would retry every tick, re-unpacking the layout each time.
        // One fresh incarnation for this attempt, whichever way it
        // ends: a running container lists under it, and a failed start
        // lists exited under it instead of a previous run's id.
        let incarnation = self.fresh_incarnation();
        let fail = |this: &mut Self, error: String| {
            this.failed.insert(
                key.clone(),
                FailedStart {
                    spec: spec.clone(),
                    incarnation,
                    host_network,
                    error: error.clone(),
                    reported: false,
                },
            );
            Err(other(error))
        };
        let referenced =
            referenced_manifests(self.state_dir.as_deref(), &self.specs, &self.digests);
        let referenced_layouts: BTreeSet<String> = self.layout_digests.values().cloned().collect();
        let (mut run, digest, layout_digest) = match resolve_spec(
            self.state_dir.as_deref(),
            key,
            spec,
            &*self.transport,
            self.pull.as_ref(),
            &referenced,
            &referenced_layouts,
        ) {
            Ok(run) => run,
            Err(error) => return fail(self, error),
        };
        // Stamp the Pod grouping into the record (the id alone is
        // ambiguous when names contain dots) and decide the network mode
        // from the records on disk. A hostNetwork start consults no
        // records at all.
        run.pod = Some(key.pod.clone());
        run.container = Some(key.container.clone());
        let snapshot = if host_network {
            Ok(Vec::new())
        } else {
            self.inner().record_allocations()
        };
        let (network, reservation) = match choose_network(
            host_network,
            snapshot,
            self.network.as_ref(),
            &key.pod,
            &key.container,
            &self.reservations,
        ) {
            Ok(chosen) => chosen,
            Err(error) => return fail(self, error),
        };
        run.network = network;
        // Resolver injection (fleetr#122): non-hostNetwork containers
        // get the bridge gateway as their nameserver, written into
        // their own rootfs by the runtime on New and Join starts alike;
        // hostNetwork keeps the host resolver untouched.
        run.dns_server = if host_network {
            None
        } else {
            self.network.map(|net| net.gateway)
        };
        if let Some(ip) = reservation {
            self.reservations.insert(key.pod.clone(), ip);
        }
        // From here every exit path releases the reservation: on success
        // the container record holds the address, on failure no record
        // exists and the IP is immediately reusable.
        // Persist the spec before starting, mirroring the runtime's
        // record-before-release: a crash after the start must still find
        // the spec on restart, or the adopted container looks like an
        // unknown orphan and gets stopped. If the table cannot be
        // written, do not start a container we could not adopt back.
        self.specs.insert(key.clone(), spec.clone());
        self.incarnations.insert(key.clone(), incarnation);
        if let Some(digest) = digest {
            self.digests.insert(key.clone(), digest);
        }
        if let Some(digest) = layout_digest {
            self.layout_digests.insert(key.clone(), digest);
        }
        if let Err(e) = self.persist_specs() {
            self.specs.remove(key);
            self.digests.remove(key);
            self.layout_digests.remove(key);
            self.incarnations.remove(key);
            self.reservations.remove(&key.pod);
            return fail(self, format!("persist spec table: {e}"));
        }
        // Bind before matching so the write guard is dropped before
        // the `list` read below (the lock is not reentrant).
        let started = self.inner_mut().start(&id(key), &run);
        if let Err(e) = started {
            // fleetr-runtime registers a container only after setup
            // succeeds, so a refused start lists nothing there; record
            // the failure here instead. If some runtime did register it
            // despite the error, keep the spec so `list` reports that
            // container once, under its real spec, not twice.
            self.reservations.remove(&key.pod);
            if self.inner().list().iter().any(|info| info.id == id(key)) {
                return Err(other(e));
            }
            self.specs.remove(key);
            self.digests.remove(key);
            self.layout_digests.remove(key);
            self.incarnations.remove(key);
            // Best effort: a stale entry is pruned on the next startup
            // because the runtime does not list the container.
            if let Err(e) = self.persist_specs() {
                eprintln!("fleetr agent: spec table rewrite after failed start: {e}");
            }
            return fail(self, format!("start container: {e}"));
        }
        self.reservations.remove(&key.pod);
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
        let registered = self.inner().list().iter().any(|info| info.id == id(key));
        if !self.specs.contains_key(key) && !registered {
            return Err(RuntimeError::NotFound(key.clone()));
        }
        let stopped = self.inner_mut().stop(&id(key), Duration::from_secs(2));
        match stopped {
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
        self.layout_digests.remove(key);
        self.incarnations.remove(key);
        self.read.remove(key);
        self.remove_unpacked(key);
        self.prune_layouts();
        // Best effort: the container is already stopped, and a stale
        // entry is pruned on the next startup because the runtime no
        // longer lists it.
        if let Err(e) = self.persist_specs() {
            eprintln!("fleetr agent: spec table rewrite after stop: {e}");
        }
        Ok(())
    }

    fn list(&self) -> Vec<RunningContainer> {
        let infos: BTreeMap<String, Info> = self
            .inner()
            .list()
            .into_iter()
            .map(|i| (i.id.clone(), i))
            .collect();
        // A live non-hostNetwork container always holds a Pod IP (the
        // record is written before the workload runs), and a hostNetwork
        // or legacy pre-networking container never does, so the mode is
        // read off the address. An exited non-host container keeps its
        // recorded IP until the record is removed, which is also what
        // reserves the address against reuse.
        let mut out: Vec<RunningContainer> = self
            .specs
            .iter()
            .filter_map(|(key, spec)| {
                let info = infos.get(&id(key))?;
                let state = match info.state {
                    State::Running => ContainerState::Running,
                    State::Exited(code) => ContainerState::Exited { code },
                };
                Some(RunningContainer {
                    key: key.clone(),
                    spec: spec.clone(),
                    state,
                    pod_ip: info.pod_ip,
                    host_network: info.pod_ip.is_none(),
                    // The per-start id recorded at start (persisted
                    // for adoption); 0 only when none was recorded.
                    incarnation: self.incarnations.get(key).copied().unwrap_or(0),
                })
            })
            .collect();
        // Surface runtime containers with no spec entry (a lost or corrupt
        // spec table, or a container started outside this adapter) as
        // exited under a placeholder spec, so the divergence self-heals:
        // the placeholder never equals a wanted spec, so the sync plan
        // stops the orphan (which `stop` accepts) before any `Start`.
        let known: std::collections::BTreeSet<String> = self.specs.keys().map(id).collect();
        for (cid, info) in &infos {
            if known.contains(cid) {
                continue;
            }
            // Prefer the recorded Pod grouping; the id parse is the
            // best-effort fallback for legacy records without it. The
            // uid always comes from the id (the record carries none):
            // a previous incarnation's container must list under its
            // old uid, while a legacy id yields the empty uid the
            // planner adopts by name.
            let parsed = key_from_id(cid);
            let (pod, container, uid) = match (&info.pod, &info.container) {
                (Some(pod), Some(container)) => {
                    let uid = parsed
                        .filter(|k| k.pod == *pod && k.container == *container)
                        .map(|k| k.uid)
                        .unwrap_or_default();
                    (pod.clone(), container.clone(), uid)
                }
                _ => {
                    let Some(key) = parsed else {
                        continue;
                    };
                    (key.pod, key.container, key.uid)
                }
            };
            let code = match info.state {
                State::Exited(code) => code,
                // Still running, but its spec is unknown, so it cannot be
                // kept; -1 marks "no exit code" while forcing a stop.
                State::Running => -1,
            };
            out.push(RunningContainer {
                key: ContainerKey {
                    pod,
                    uid,
                    container: container.clone(),
                },
                spec: Container {
                    name: container,
                    ..Container::default()
                },
                state: ContainerState::Exited { code },
                pod_ip: info.pod_ip,
                host_network: info.pod_ip.is_none(),
                // Orphan: its start was never observed here, so the
                // run identity is genuinely unknown.
                incarnation: 0,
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
                pod_ip: None,
                host_network: failed.host_network,
                incarnation: failed.incarnation,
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
            .inner()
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
            uid: String::new(),
            container: "main".into(),
        };
        assert_eq!(id(&key), "web-1.main");
        // A legacy id parses back with an unknown (empty) uid, which
        // the planner adopts by name.
        assert_eq!(key_from_id("web-1.main"), Some(key));
    }

    /// fleetr#242: the uid rides in the runtime id, so incarnations of
    /// the same Pod name have distinct ids and each id parses back to
    /// its exact key. This fails if the id is name-only.
    #[test]
    fn container_ids_encode_the_pod_uid() {
        let old = ContainerKey {
            pod: "web-0".into(),
            uid: "Pod/web-0@7".into(),
            container: "main".into(),
        };
        let new = ContainerKey {
            uid: "Pod/web-0@9".into(),
            ..old.clone()
        };
        assert_eq!(id(&old), "web-0.main@7");
        assert_eq!(id(&new), "web-0.main@9");
        assert_ne!(id(&old), id(&new));
        assert_eq!(key_from_id(&id(&old)), Some(old));
        assert_eq!(key_from_id(&id(&new)), Some(new));
        // A uid that is not the server-assigned form still round-trips
        // exactly (hex-encoded), and never contains `/`.
        let odd = ContainerKey {
            pod: "web-0".into(),
            uid: "custom/uid@1".into(),
            container: "main".into(),
        };
        assert!(!id(&odd).contains('/'));
        assert_eq!(key_from_id(&id(&odd)), Some(odd));
        // Malformed ids do not parse.
        for bad in [
            "",
            "web-0",
            ".main",
            "web-0.",
            "web-0.main@",
            "web-0.main@xzz",
        ] {
            assert_eq!(key_from_id(bad), None, "{bad:?}");
        }
    }

    /// Recorded `exec` calls: (container id, argv, timeout) each.
    type ExecCalls = Arc<std::sync::Mutex<Vec<(String, Vec<String>, Duration)>>>;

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
        /// Record claims maintained from starts/stops, as the real
        /// runtime's record rescan would report them.
        records: Vec<RecordAllocation>,
        /// Scripted `record_allocations` failure (corrupt record).
        allocations_error: Option<IpamError>,
        /// Scripted `ensure_bridge` failure message.
        ensure_error: Option<String>,
        /// Cluster IPs currently on the fake bridge. Interior
        /// mutability: the real `sync_cluster_ips` takes `&self`.
        cluster_ips: std::sync::Mutex<BTreeSet<Ipv4Addr>>,
        /// Last NAT egress sync (Pod CIDR, Service CIDR, enabled);
        /// `&self` like the real runtime, hence interior mutability.
        nat_egress: std::sync::Mutex<Option<(Ipv4Net, Ipv4Net, bool)>>,
        /// Scripted cgroup usage by container id (fleetr#146).
        stats: BTreeMap<String, Stats>,
        /// Scripted `exec` results, replayed in order (fleetr#256);
        /// an empty script reports the container not running.
        exec_script: std::sync::Mutex<std::collections::VecDeque<Result<ExecOutput, ExecError>>>,
        /// Every `exec` call as (container id, argv, timeout).
        exec_calls: ExecCalls,
        /// When set, `exec` waits on this barrier before returning,
        /// so tests can hold an exec in flight.
        exec_barrier: Option<Arc<std::sync::Barrier>>,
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
            let pod_ip = match &spec.network {
                Network::Host => None,
                Network::New { ip, .. } => Some(*ip),
                Network::Join { sibling_id } => self
                    .records
                    .iter()
                    .find(|r| &r.id == sibling_id)
                    .and_then(|r| r.pod_ip),
            };
            self.records.push(RecordAllocation {
                id: id.to_string(),
                pod: spec.pod.clone().unwrap_or_else(|| id.to_string()),
                container: spec.container.clone(),
                pod_ip,
                live: true,
            });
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
            self.records.retain(|r| r.id != id);
            Ok(())
        }

        fn list(&self) -> Vec<Info> {
            self.containers
                .iter()
                .map(|(id, state)| {
                    let record = self.records.iter().find(|r| &r.id == id);
                    Info {
                        id: id.clone(),
                        pid: 0,
                        state: *state,
                        pod: record.and_then(|r| r.container.as_ref().map(|_| r.pod.clone())),
                        container: record.and_then(|r| r.container.clone()),
                        pod_ip: record.and_then(|r| r.pod_ip),
                    }
                })
                .collect()
        }

        fn stats(&self, id: &str) -> Option<Stats> {
            self.stats.get(id).copied()
        }

        fn log_path(&self, _id: &str) -> Option<PathBuf> {
            self.log.clone()
        }

        fn ensure_bridge(
            &self,
            slice: Ipv4Net,
            gateway: Ipv4Addr,
            mtu: u32,
        ) -> std::io::Result<()> {
            // The fake is shared by reference here, like the real
            // runtime; calls are recorded through the adapter tests'
            // own fields instead. Only the scripted failure matters.
            let _ = (slice, gateway, mtu);
            match &self.ensure_error {
                Some(e) => Err(std::io::Error::other(e.clone())),
                None => Ok(()),
            }
        }

        fn sync_cluster_ips(
            &self,
            desired: &BTreeSet<Ipv4Addr>,
        ) -> std::io::Result<BTreeSet<Ipv4Addr>> {
            let mut current = self.cluster_ips.lock().unwrap();
            let added: BTreeSet<Ipv4Addr> = desired.difference(&current).copied().collect();
            *current = desired.clone();
            Ok(added)
        }

        fn sync_node_routes(
            &self,
            _desired: &BTreeMap<Ipv4Net, Ipv4Addr>,
            _pod_cidr: Ipv4Net,
            _keep: &BTreeSet<Ipv4Net>,
        ) -> std::io::Result<Vec<String>> {
            Ok(Vec::new())
        }

        fn sync_nat_egress(
            &self,
            pod_cidr: Ipv4Net,
            service_cidr: Ipv4Net,
            nat_enabled: bool,
        ) -> std::io::Result<()> {
            *self.nat_egress.lock().unwrap() = Some((pod_cidr, service_cidr, nat_enabled));
            Ok(())
        }

        fn local_ipv4_addrs(&self) -> std::io::Result<Vec<(Ipv4Addr, u8)>> {
            Ok(Vec::new())
        }

        fn record_allocations(&self) -> Result<Vec<RecordAllocation>, IpamError> {
            match &self.allocations_error {
                Some(e) => Err(e.clone()),
                None => Ok(self.records.clone()),
            }
        }

        fn exec(
            &self,
            id: &str,
            argv: &[String],
            timeout: Duration,
        ) -> Result<ExecOutput, ExecError> {
            self.exec_calls
                .lock()
                .unwrap()
                .push((id.to_string(), argv.to_vec(), timeout));
            if let Some(barrier) = &self.exec_barrier {
                barrier.wait();
            }
            self.exec_script
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err(ExecError::NotRunning(id.to_string())))
        }
    }

    fn key() -> ContainerKey {
        ContainerKey {
            pod: "web-0".into(),
            uid: String::new(),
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
        rt.start(&key(), &spec(), true).unwrap();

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
            rt.start(&key(), &spec(), true),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The retry succeeds and the same key is startable again.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        rt.start(&key(), &spec(), true).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
    }

    /// fleetr#254: the listing reports a fresh non-zero incarnation
    /// per start, stable across listings of the same run. This fails
    /// if the listing fills a constant (or 0) instead of the per-start
    /// id, which is what probe state keying relies on.
    #[test]
    fn listing_reports_a_fresh_incarnation_per_start() {
        let mut rt = OciRuntime::from_inner(FakeRuntime::default());
        rt.start(&key(), &spec(), true).unwrap();
        let first = rt.list()[0].incarnation;
        assert_ne!(first, 0, "a started container lists a non-zero incarnation");
        assert_eq!(rt.list()[0].incarnation, first, "stable within one run");

        // Restart between listings: the next run must not reuse the id.
        rt.stop(&key()).unwrap();
        rt.start(&key(), &spec(), true).unwrap();
        let second = rt.list()[0].incarnation;
        assert_ne!(second, 0);
        assert_ne!(second, first, "restart must report a fresh incarnation");

        // Restart entirely between agent ticks (no listing in between)
        // is still a new run with a new id.
        rt.stop(&key()).unwrap();
        rt.start(&key(), &spec(), true).unwrap();
        let third = rt.list()[0].incarnation;
        assert_ne!(third, second);
        assert_ne!(third, first);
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
        rt.start(&key(), &limited, true).unwrap();
        assert_eq!(
            rt.inner().started_limits,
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
        rt.start(&key(), &spec(), true).unwrap();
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
        rt.start(&key(), &spec(), true).unwrap();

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
        first.start(&key(), &spec(), true).unwrap();
        let incarnation = first.list()[0].incarnation;
        assert_ne!(incarnation, 0);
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
        // The adopted run keeps its recorded incarnation (fleetr#254),
        // so probe state survives the agent restart with the container.
        assert_eq!(listed[0].incarnation, incarnation);
        assert!(
            matches!(
                restarted.start(&key(), &spec(), true),
                Err(RuntimeError::AlreadyExists(_))
            ),
            "adoption must not duplicate the container"
        );

        // Stopping the adopted container works and clears the table.
        restarted.stop(&key()).unwrap();
        assert!(restarted.list().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// fleetr#242: after an agent restart, a surviving container of a
    /// previous Pod incarnation lists under its old uid (from the id
    /// and the persisted spec table), so the planner stops it instead
    /// of adopting it for the recreated Pod; the new incarnation then
    /// starts under its own id. A legacy container with no uid in its
    /// id still lists with an empty uid (adopted by name).
    #[test]
    fn restarted_adapter_reports_the_old_incarnations_uid() {
        let dir = specs_dir("adopt-uid");
        let path = dir.join(SPECS_FILE);
        let old = ContainerKey {
            uid: "Pod/web-0@7".into(),
            ..key()
        };
        let new = ContainerKey {
            uid: "Pod/web-0@9".into(),
            ..key()
        };
        let mut first = OciRuntime::with_specs_path(FakeRuntime::default(), path.clone());
        first.start(&old, &spec(), true).unwrap();
        let mut surviving = FakeRuntime::default();
        surviving.containers.insert(id(&old), State::Running);
        drop(first);

        let mut restarted = OciRuntime::with_specs_path(surviving, path);
        let listed = restarted.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, old, "old uid reported, not the new Pod's");
        assert_eq!(listed[0].spec, spec());
        // The planner's stop of the old incarnation, then the new
        // incarnation's start, both work under their own ids.
        restarted.stop(&old).unwrap();
        restarted.start(&new, &spec(), true).unwrap();
        let listed = restarted.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].key, new);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn spec_table_entries_the_runtime_no_longer_lists_are_pruned() {
        let dir = specs_dir("prune");
        let path = dir.join(SPECS_FILE);
        // A leftover entry (crash between persisting and starting, or a
        // stop whose table rewrite failed) for a container that is gone.
        let mut first = OciRuntime::with_specs_path(FakeRuntime::default(), path.clone());
        first.start(&key(), &spec(), true).unwrap();
        drop(first);

        // Restarted agent, but the container died while it was down and
        // the runtime lists nothing: the key must be startable again, not
        // wedged by the stale entry.
        let mut restarted = OciRuntime::with_specs_path(FakeRuntime::default(), path);
        assert!(restarted.list().is_empty());
        restarted.start(&key(), &spec(), true).unwrap();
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
        rt.start(&key(), &wanted, true).unwrap();

        assert_eq!(rt.list()[0].state, ContainerState::Running);
        assert_eq!(rt.list()[0].spec, wanted, "listed under the wanted spec");
        let started = rt.inner().started[0].clone();
        assert_eq!(started.args, ["/w", "serve"], "Entrypoint+Cmd runs");
        assert_eq!(started.env["GREETING"], "from-spec", "spec env wins");
        assert_eq!(started.env["PATH"], "/usr/bin", "config env is the base");
        assert_eq!(started.working_dir, PathBuf::from("/srv"));
        // Unpacked once under the state dir, keyed by manifest digest,
        // layer content present.
        let digest = layout_manifest_digest(&layout).unwrap();
        assert_eq!(
            started.rootfs,
            dir.join(IMAGES_DIR)
                .join(&digest["sha256:".len()..])
                .join("rootfs")
        );
        assert_eq!(
            std::fs::read(started.rootfs.join("w")).unwrap(),
            b"binary-bytes"
        );

        // Stop keeps the cached tree for the next start of the same
        // image; no per-container tree exists.
        rt.stop(&key()).unwrap();
        assert!(started.rootfs.join("w").exists());
        assert!(!dir.join(IMAGES_DIR).join(id(&key())).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn key2() -> ContainerKey {
        ContainerKey {
            pod: "web-1".into(),
            uid: String::new(),
            container: "main".into(),
        }
    }

    #[test]
    fn oci_layout_second_start_reuses_the_cached_tree() {
        let dir = specs_dir("oci-cache-hit");
        let layout = layout_fixture(
            &dir,
            serde_json::json!({ "Entrypoint": ["/w"], "Cmd": ["serve"] }),
        );
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        let wanted = oci_spec(&layout);
        rt.start(&key(), &wanted, true).unwrap();
        let first_rootfs = rt.inner().started[0].rootfs.clone();

        // A second container from the same layout shares the one tree.
        rt.start(&key2(), &wanted, true).unwrap();
        assert_eq!(rt.inner().started[1].rootfs, first_rootfs);
        assert_eq!(rt.inner().started[1].args, ["/w", "serve"]);

        // Stopping one sharer leaves the tree and the other container.
        rt.stop(&key()).unwrap();
        assert_eq!(
            std::fs::read(first_rootfs.join("w")).unwrap(),
            b"binary-bytes"
        );
        rt.stop(&key2()).unwrap();

        // Corrupt the layout's layer blob: a restart must be a cache
        // hit (a re-unpack would fail digest verification), and the
        // image config still applies from the cache metadata.
        let blobs = layout.join("blobs/sha256");
        for entry in std::fs::read_dir(&blobs).unwrap() {
            let path = entry.unwrap().path();
            let mut data = std::fs::read(&path).unwrap();
            if data.windows(12).any(|w| w == b"binary-bytes") {
                let pos = data.windows(12).position(|w| w == b"binary-bytes").unwrap();
                data[pos] ^= 0xff;
                std::fs::write(&path, data).unwrap();
            }
        }
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(rt.inner().started[2].rootfs, first_rootfs);
        assert_eq!(rt.inner().started[2].args, ["/w", "serve"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_changed_digest_unpacks_fresh() {
        let dir = specs_dir("oci-cache-changed");
        let layout = layout_fixture(
            &dir,
            serde_json::json!({ "Entrypoint": ["/w"], "Cmd": ["v1"] }),
        );
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        rt.start(&key(), &oci_spec(&layout), true).unwrap();
        let first_rootfs = rt.inner().started[0].rootfs.clone();
        rt.stop(&key()).unwrap();

        // Same layout path, new content (config changed, so the manifest
        // digest changed): a fresh tree and the new config, never the
        // stale cached one.
        let changed_dir = dir.join("changed");
        std::fs::create_dir_all(&changed_dir).unwrap();
        let changed = layout_fixture(
            &changed_dir,
            serde_json::json!({ "Entrypoint": ["/w"], "Cmd": ["v2"] }),
        );
        std::fs::remove_dir_all(&layout).unwrap();
        std::fs::rename(&changed, &layout).unwrap();
        rt.start(&key(), &oci_spec(&layout), true).unwrap();
        assert_ne!(rt.inner().started[1].rootfs, first_rootfs);
        assert_eq!(rt.inner().started[1].args, ["/w", "v2"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_truncated_cached_tree_is_repaired_by_reunpack() {
        let dir = specs_dir("oci-cache-truncated");
        let layout = layout_fixture(&dir, serde_json::json!({ "Entrypoint": ["/w"] }));
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        let wanted = oci_spec(&layout);
        rt.start(&key(), &wanted, true).unwrap();
        let rootfs = rt.inner().started[0].rootfs.clone();
        rt.stop(&key()).unwrap();

        // Truncate a file in the cached tree (interrupted unpack or
        // partial removal): the next start detects the inventory
        // mismatch and re-unpacks instead of serving the damaged tree.
        std::fs::write(rootfs.join("w"), b"bin").unwrap();
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(rt.inner().started[1].rootfs, rootfs);
        assert_eq!(std::fs::read(rootfs.join("w")).unwrap(), b"binary-bytes");
        rt.stop(&key()).unwrap();

        // A missing metadata file (crash before it was written) is
        // likewise a miss, not a servable entry.
        std::fs::remove_file(rootfs.parent().unwrap().join(LAYOUT_METADATA_FILE)).unwrap();
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(std::fs::read(rootfs.join("w")).unwrap(), b"binary-bytes");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_repair_preserves_the_tree_of_a_running_container() {
        use std::os::unix::fs::MetadataExt;
        let dir = specs_dir("oci-cache-repair-in-use");
        let layout = layout_fixture(&dir, serde_json::json!({ "Entrypoint": ["/w"] }));
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        let wanted = oci_spec(&layout);
        rt.start(&key(), &wanted, true).unwrap();
        let rootfs = rt.inner().started[0].rootfs.clone();
        let running_inode = std::fs::metadata(rootfs.join("w")).unwrap().ino();

        // Damage the cache entry while the first container is still
        // running on its tree (corrupt metadata, as a crash during a
        // non-atomic stamp rewrite would leave). The second start
        // must repair by re-unpacking without deleting or replacing
        // the tree under the running container.
        std::fs::write(
            rootfs.parent().unwrap().join(LAYOUT_METADATA_FILE),
            "not json",
        )
        .unwrap();
        rt.start(&key2(), &wanted, true).unwrap();
        assert_eq!(rt.inner().started[1].rootfs, rootfs, "fresh tree in place");
        assert_eq!(std::fs::read(rootfs.join("w")).unwrap(), b"binary-bytes");
        // The damaged entry was renamed aside, inode preserved, not
        // deleted: the running container's lower layer is intact.
        let asides: Vec<PathBuf> = std::fs::read_dir(dir.join(IMAGES_DIR))
            .unwrap()
            .flatten()
            .map(|e| e.path())
            .filter(|path| {
                aside_manifest_hex(&path.file_name().unwrap().to_string_lossy()).is_some()
            })
            .collect();
        assert_eq!(asides.len(), 1, "one aside copy kept for the runner");
        let aside_w = asides[0].join("rootfs").join("w");
        assert_eq!(std::fs::metadata(&aside_w).unwrap().ino(), running_inode);
        assert_eq!(std::fs::read(&aside_w).unwrap(), b"binary-bytes");

        // Stopping the first container is not enough: the second
        // still references the digest, so the aside copy stays. Once
        // the last referrer stops, the prune removes it.
        rt.stop(&key()).unwrap();
        assert!(aside_w.exists(), "aside kept while digest referenced");
        rt.stop(&key2()).unwrap();
        assert!(!asides[0].exists(), "aside pruned once unreferenced");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn layout_metadata_write_is_atomic_and_leaves_no_temp() {
        let dir = specs_dir("oci-metadata-atomic");
        let entry = dir.join("entry");
        std::fs::create_dir_all(&entry).unwrap();
        let metadata = |last_used: u64| CachedLayoutMetadata {
            manifest_digest: format!("sha256:{}", "a".repeat(64)),
            entrypoint: vec!["/w".into()],
            cmd: Vec::new(),
            env: Vec::new(),
            working_dir: String::new(),
            skipped_special_files: 0,
            entries: 1,
            bytes: 2,
            last_used_unix_nanos: last_used,
        };
        write_layout_metadata(&entry, &metadata(1)).unwrap();
        // Overwriting (the last-used stamp refresh) replaces the file
        // whole and leaves no temp file behind.
        write_layout_metadata(&entry, &metadata(2)).unwrap();
        let text = std::fs::read_to_string(entry.join(LAYOUT_METADATA_FILE)).unwrap();
        let parsed: CachedLayoutMetadata = serde_json::from_str(&text).unwrap();
        assert_eq!(parsed.last_used_unix_nanos, 2);
        let names: Vec<String> = std::fs::read_dir(&entry)
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, [LAYOUT_METADATA_FILE]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_cache_prune_is_bounded_and_protects_in_use_trees() {
        let dir = specs_dir("oci-cache-prune");
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        // Start more distinct layouts than the bound, all at once: every
        // in-use tree must survive pruning.
        let total = MAX_CACHED_LAYOUT_IMAGES + 2;
        let mut keys = Vec::new();
        for i in 0..total {
            let sub = dir.join(format!("img{i}"));
            std::fs::create_dir_all(&sub).unwrap();
            let layout = layout_fixture(
                &sub,
                serde_json::json!({ "Entrypoint": ["/w"], "Cmd": [format!("v{i}")] }),
            );
            let k = ContainerKey {
                pod: format!("web-{i}"),
                uid: String::new(),
                container: "main".into(),
            };
            rt.start(&k, &oci_spec(&layout), true).unwrap();
            keys.push(k);
        }
        for started in &rt.inner().started {
            assert!(started.rootfs.join("w").exists(), "in-use tree evicted");
        }
        // Stop them all, then one more start prunes back to the bound,
        // evicting the least recently used (the first) trees.
        let first_rootfs = rt.inner().started[0].rootfs.clone();
        let last_rootfs = rt.inner().started[total - 1].rootfs.clone();
        for k in &keys {
            rt.stop(k).unwrap();
        }
        let sub = dir.join("img-final");
        std::fs::create_dir_all(&sub).unwrap();
        let layout = layout_fixture(
            &sub,
            serde_json::json!({ "Entrypoint": ["/w"], "Cmd": ["final"] }),
        );
        rt.start(&key(), &oci_spec(&layout), true).unwrap();
        let cached = std::fs::read_dir(dir.join(IMAGES_DIR))
            .unwrap()
            .flatten()
            .filter(|e| is_manifest_hex(&e.file_name().to_string_lossy()))
            .count();
        assert_eq!(cached, MAX_CACHED_LAYOUT_IMAGES);
        assert!(!first_rootfs.exists(), "oldest tree should be evicted");
        assert!(last_rootfs.join("w").exists(), "recent tree kept");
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
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(rt.inner().started[0].args, ["/w", "debug"]);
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
        let err = rt.start(&key(), &wanted, true).unwrap_err();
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
            rt.start(&key(), &wanted, true),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The plan's stop clears the failure; fixing the layout and
        // starting again (the backoff-delayed retry) succeeds.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        let fixed = layout_fixture(&dir, serde_json::json!({ "Entrypoint": ["/w"] }));
        rt.start(&key(), &oci_spec(&fixed), true).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oci_layout_without_entrypoint_or_command_fails_visibly() {
        let dir = specs_dir("oci-noentry");
        let layout = layout_fixture(&dir, serde_json::json!({}));
        let mut rt = OciRuntime::with_specs_path(FakeRuntime::default(), dir.join(SPECS_FILE));
        assert!(rt.start(&key(), &oci_spec(&layout), true).is_err());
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
        let err = rt.start(&key(), &wanted, true).unwrap_err();
        assert!(format!("{err:?}").contains("exec /missing"), "{err:?}");
        assert!(
            rt.inner().containers.is_empty(),
            "nothing registered inside"
        );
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
            rt.start(&key(), &wanted, true),
            Err(RuntimeError::AlreadyExists(_))
        ));

        // The plan's stop clears the failure; the cached tree stays for
        // the backoff-delayed retry, which then succeeds.
        rt.stop(&key()).unwrap();
        assert!(rt.list().is_empty());
        assert!(!dir.join(IMAGES_DIR).join(id(&key())).exists());
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        assert_eq!(rt.inner().started.len(), 1);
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
        let err = rt.start(&key(), &spec(), true).unwrap_err();
        assert!(format!("{err:?}").contains("persist spec table"), "{err:?}");
        let listed = rt.list();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].spec, spec());
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        let out = String::from_utf8(rt.take_output(&key()).unwrap()).unwrap();
        assert!(out.contains("persist spec table"), "{out}");
        assert!(matches!(
            rt.start(&key(), &spec(), true),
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
        rt.start(&key(), &wanted, true).unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let started = rt.inner().started[0].clone();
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
            uid: String::new(),
            container: "main".into(),
        };
        rt.start(&other, &wanted, true).unwrap();
        assert_eq!(
            fixture.count("/manifests/"),
            1,
            "second start served from cache"
        );
        assert_eq!(
            rt.inner().started[1].rootfs,
            started.rootfs,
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
        let err = rt.start(&key(), &wanted, true).unwrap_err();
        assert!(format!("{err:?}").contains("pull image"), "{err:?}");
        assert!(
            rt.inner().containers.is_empty(),
            "nothing registered inside"
        );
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
        rt.start(&key(), &wanted, true).unwrap();
        let v1_rootfs = rt.inner().started[0].rootfs.clone();
        assert_eq!(std::fs::read(v1_rootfs.join("w")).unwrap(), b"v1-bytes");
        // B starts after the tag moved: v2, and the ref index now
        // points at v2. Protecting only the reference's current digest
        // would leave A's v1 rootfs evictable from here on.
        let other_key = ContainerKey {
            pod: "web-1".into(),
            uid: String::new(),
            container: "main".into(),
        };
        rt.start(&other_key, &wanted, true).unwrap();
        let v2_rootfs = rt.inner().started[1].rootfs.clone();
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
            uid: String::new(),
            container: "main".into(),
        };
        let third = Container {
            name: "main".into(),
            image: "ghcr.io/owner/other".into(),
            ..Container::default()
        };
        rt.start(&third_key, &third, true).unwrap();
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
    fn record(
        id: &str,
        pod: &str,
        container: Option<&str>,
        ip: Option<&str>,
        live: bool,
    ) -> RecordAllocation {
        RecordAllocation {
            id: id.into(),
            pod: pod.into(),
            container: container.map(String::from),
            pod_ip: ip.map(|ip| ip.parse().unwrap()),
            live,
        }
    }

    fn slice() -> PodNetwork {
        PodNetwork::parse("10.244.0.0/24", 1500).unwrap()
    }

    #[test]
    fn choose_network_host_join_and_new() {
        let none = BTreeMap::new();
        // Host consults nothing: no slice and a corrupt snapshot do not
        // block a Pod that needs no Pod IP.
        let corrupt = Err(IpamError::CorruptRecord {
            id: "x.y".into(),
            reason: "bad".into(),
        });
        assert_eq!(
            choose_network(true, corrupt, None, "web", "main", &none).unwrap(),
            (Network::Host, None)
        );
        // No slice: visible failure, never a host-network fallback.
        let err = choose_network(false, Ok(vec![]), None, "web", "main", &none).unwrap_err();
        assert!(err.contains("no Pod network slice"), "{err}");
        // Fresh Pod: New with the lowest free address (.2; .0/.1 reserved).
        let (network, reservation) =
            choose_network(false, Ok(vec![]), Some(&slice()), "web", "main", &none).unwrap();
        assert_eq!(
            network,
            Network::New {
                ip: "10.244.0.2".parse().unwrap(),
                gateway: "10.244.0.1".parse().unwrap(),
                mtu: 1500,
                prefix_len: 24,
            }
        );
        assert_eq!(reservation, Some("10.244.0.2".parse().unwrap()));
        // Live sibling: Join it, no new allocation.
        let records = vec![record(
            "web.main",
            "web",
            Some("main"),
            Some("10.244.0.2"),
            true,
        )];
        assert_eq!(
            choose_network(false, Ok(records), Some(&slice()), "web", "side", &none).unwrap(),
            (
                Network::Join {
                    sibling_id: "web.main".into()
                },
                None
            )
        );
    }

    #[test]
    fn choose_network_joins_the_lowest_live_sibling() {
        let none = BTreeMap::new();
        // Two live siblings plus a dead one with a lower name: the lowest
        // *live* container name wins, deterministically.
        let records = vec![
            record("web.zed", "web", Some("zed"), Some("10.244.0.2"), true),
            record("web.alpha", "web", Some("alpha"), Some("10.244.0.2"), true),
            record("web.aaa", "web", Some("aaa"), Some("10.244.0.2"), false),
        ];
        assert_eq!(
            choose_network(false, Ok(records), Some(&slice()), "web", "main", &none)
                .unwrap()
                .0,
            Network::Join {
                sibling_id: "web.alpha".into()
            }
        );
        // A live record of the very container being started is not its own
        // sibling; with no other sibling it is New at the retained address
        // (and the inner start then refuses the duplicate id visibly).
        let records = vec![record(
            "web.main",
            "web",
            Some("main"),
            Some("10.244.0.2"),
            true,
        )];
        assert!(matches!(
            choose_network(false, Ok(records), Some(&slice()), "web", "main", &none)
                .unwrap()
                .0,
            Network::New { .. }
        ));
    }

    #[test]
    fn choose_network_retains_the_pod_address_and_skips_taken_ones() {
        let none = BTreeMap::new();
        // Dead records remain: the Pod keeps its address on restart even
        // though lower addresses are free, and another Pod does not get it.
        let records = vec![record(
            "web.main",
            "web",
            Some("main"),
            Some("10.244.0.7"),
            false,
        )];
        let (network, _) = choose_network(
            false,
            Ok(records.clone()),
            Some(&slice()),
            "web",
            "main",
            &none,
        )
        .unwrap();
        assert!(
            matches!(network, Network::New { ip, .. } if ip == "10.244.0.7".parse::<Ipv4Addr>().unwrap())
        );
        let (network, _) =
            choose_network(false, Ok(records), Some(&slice()), "db", "main", &none).unwrap();
        assert!(
            matches!(network, Network::New { ip, .. } if ip == "10.244.0.2".parse::<Ipv4Addr>().unwrap())
        );
        // An in-memory reservation counts as held exactly like a record.
        let reservations: BTreeMap<String, Ipv4Addr> =
            [("db".to_string(), "10.244.0.2".parse().unwrap())].into();
        let (network, _) = choose_network(
            false,
            Ok(vec![]),
            Some(&slice()),
            "cache",
            "main",
            &reservations,
        )
        .unwrap();
        assert!(
            matches!(network, Network::New { ip, .. } if ip == "10.244.0.3".parse::<Ipv4Addr>().unwrap())
        );
    }

    #[test]
    fn choose_network_exhaustion_and_corruption_fail_visibly() {
        let none = BTreeMap::new();
        // /30: .2 is the only Pod address and it is taken.
        let tiny = PodNetwork::parse("10.244.0.0/30", 1500).unwrap();
        let records = vec![record(
            "web.main",
            "web",
            Some("main"),
            Some("10.244.0.2"),
            true,
        )];
        let err = choose_network(false, Ok(records), Some(&tiny), "db", "main", &none).unwrap_err();
        assert!(err.contains("exhausted"), "{err}");
        assert!(err.contains("db.main"), "{err}");
        // A corrupt record blocks allocation and is named, so the operator
        // knows which directory to remove.
        let corrupt = Err(IpamError::CorruptRecord {
            id: "web.main".into(),
            reason: "unparseable".into(),
        });
        let err = choose_network(false, corrupt, Some(&slice()), "db", "main", &none).unwrap_err();
        assert!(err.contains("web.main"), "{err}");
        // Conflicting IPs inside one Pod are corruption too, not a choice.
        let records = vec![
            record("web.main", "web", Some("main"), Some("10.244.0.2"), true),
            record("web.side", "web", Some("side"), Some("10.244.0.9"), false),
        ];
        let err =
            choose_network(false, Ok(records), Some(&slice()), "db", "main", &none).unwrap_err();
        assert!(err.contains("conflicting"), "{err}");
    }

    #[test]
    fn non_host_start_allocates_joins_and_lists_the_pod_ip() {
        let mut rt = OciRuntime::from_inner(FakeRuntime::default());
        // Without an ensured slice the start fails visibly and lists
        // exited under its network mode, not running on the host network.
        let err = rt.start(&key(), &spec(), false).unwrap_err();
        assert!(
            format!("{err:?}").contains("no Pod network slice"),
            "{err:?}"
        );
        let listed = rt.list();
        assert_eq!(listed[0].state, ContainerState::Exited { code: -1 });
        assert!(!listed[0].host_network && listed[0].pod_ip.is_none());
        rt.stop(&key()).unwrap();

        rt.ensure_network(Some(&slice())).unwrap();
        rt.start(&key(), &spec(), false).unwrap();
        let inner = rt.inner();
        let started = &inner.started[0];
        assert_eq!(started.pod.as_deref(), Some("web-0"));
        assert_eq!(started.container.as_deref(), Some("main"));
        assert!(
            matches!(started.network, Network::New { ip, .. } if ip == "10.244.0.2".parse::<Ipv4Addr>().unwrap())
        );
        // Resolver injection: the gateway nameserver is stamped for
        // the runtime to write into the container's resolv.conf.
        assert_eq!(started.dns_server, Some("10.244.0.1".parse().unwrap()));
        drop(inner);
        assert!(
            rt.reservations.is_empty(),
            "record holds the IP after start"
        );
        let listed = rt.list();
        assert_eq!(listed[0].pod_ip, Some("10.244.0.2".parse().unwrap()));
        assert!(!listed[0].host_network);

        // A sibling container of the same Pod joins the same netns/IP.
        let side = ContainerKey {
            pod: "web-0".into(),
            uid: String::new(),
            container: "side".into(),
        };
        let mut side_spec = spec();
        side_spec.name = "side".into();
        rt.start(&side, &side_spec, false).unwrap();
        assert_eq!(
            rt.inner().started[1].network,
            Network::Join {
                sibling_id: "web-0.main".into()
            }
        );
        let listed = rt.list();
        assert!(listed
            .iter()
            .all(|c| c.pod_ip == Some("10.244.0.2".parse().unwrap())));

        // Another Pod gets the next address; a hostNetwork Pod gets none
        // and lists as host networking.
        let other = ContainerKey {
            pod: "db-0".into(),
            uid: String::new(),
            container: "main".into(),
        };
        rt.start(&other, &spec(), false).unwrap();
        assert!(
            matches!(rt.inner().started[2].network, Network::New { ip, .. } if ip == "10.244.0.3".parse::<Ipv4Addr>().unwrap())
        );
        let host = ContainerKey {
            pod: "hosty".into(),
            uid: String::new(),
            container: "main".into(),
        };
        rt.start(&host, &spec(), true).unwrap();
        assert_eq!(rt.inner().started[3].network, Network::Host);
        // hostNetwork keeps the host resolver: no injection stamped.
        assert_eq!(rt.inner().started[3].dns_server, None);
        // Join starts get the gateway too (own rootfs, shared netns).
        assert_eq!(
            rt.inner().started[1].dns_server,
            Some("10.244.0.1".parse().unwrap())
        );
        let listed = rt.list();
        let hosty = listed.iter().find(|c| c.key.pod == "hosty").unwrap();
        assert!(hosty.host_network && hosty.pod_ip.is_none());
    }

    #[test]
    fn failed_non_host_start_releases_the_reservation() {
        let mut rt = OciRuntime::from_inner(FakeRuntime {
            fail_starts: 1,
            ..FakeRuntime::default()
        });
        rt.ensure_network(Some(&slice())).unwrap();
        assert!(rt.start(&key(), &spec(), false).is_err());
        assert!(
            rt.reservations.is_empty(),
            "failed start must not hold the IP"
        );
        // The retry after the plan's stop reuses the same lowest address:
        // no record was written, so nothing reserves it.
        rt.stop(&key()).unwrap();
        rt.start(&key(), &spec(), false).unwrap();
        assert!(
            matches!(rt.inner().started[0].network, Network::New { ip, .. } if ip == "10.244.0.2".parse::<Ipv4Addr>().unwrap())
        );
    }

    #[test]
    fn ensure_network_failure_is_visible_and_the_slice_is_kept() {
        let mut rt = OciRuntime::from_inner(FakeRuntime {
            ensure_error: Some("bridge fleetr0 overlaps host route".into()),
            ..FakeRuntime::default()
        });
        let err = rt.ensure_network(Some(&slice())).unwrap_err();
        assert!(format!("{err:?}").contains("overlaps"), "{err:?}");
        // The slice is stored despite the failure, so a direct start is
        // attempted as New (and fails in the runtime on the missing
        // bridge) instead of claiming no slice was assigned.
        assert_eq!(rt.network, Some(slice()));
        // Clearing the slice forgets it; non-host starts fail visibly again.
        rt.ensure_network(None).unwrap();
        assert_eq!(rt.network, None);
        assert!(rt.start(&key(), &spec(), false).is_err());
    }

    #[test]
    fn sync_service_addresses_needs_a_slice_and_reports_readds() {
        let mut rt = OciRuntime::from_inner(FakeRuntime::default());
        let desired: BTreeSet<Ipv4Addr> = ["10.96.0.1".parse().unwrap()].into_iter().collect();
        // No slice: no bridge, so the sync fails visibly instead of
        // letting the proxy bind a non-local cluster IP.
        assert!(rt.sync_service_addresses(&desired).is_err());
        rt.ensure_network(Some(&slice())).unwrap();
        assert_eq!(rt.sync_service_addresses(&desired).unwrap(), desired);
        // Steady state reports nothing; deleting the Service (empty
        // sync) and recreating it reports the address again, which is
        // the proxy's rebind signal.
        assert!(rt.sync_service_addresses(&desired).unwrap().is_empty());
        assert!(rt
            .sync_service_addresses(&BTreeSet::new())
            .unwrap()
            .is_empty());
        assert_eq!(rt.sync_service_addresses(&desired).unwrap(), desired);
    }

    #[test]
    fn sync_nat_egress_needs_a_slice_and_delegates_the_flag() {
        let mut rt = OciRuntime::from_inner(FakeRuntime::default());
        let pod = ("10.244.0.0".parse().unwrap(), 16);
        let svc = ("10.96.0.0".parse().unwrap(), 16);
        // No slice: no bridge for the forward chain to name.
        assert!(rt.sync_nat_egress(pod, svc, true).is_err());
        assert_eq!(*rt.inner().nat_egress.lock().unwrap(), None);
        rt.ensure_network(Some(&slice())).unwrap();
        // --no-nat-egress flips only the enabled argument; the sync
        // itself still happens so a masquerading table is replaced.
        rt.sync_nat_egress(pod, svc, false).unwrap();
        assert_eq!(
            *rt.inner().nat_egress.lock().unwrap(),
            Some((
                Ipv4Net::new(pod.0, pod.1).unwrap(),
                Ipv4Net::new(svc.0, svc.1).unwrap(),
                false
            ))
        );
    }

    fn exec_output(exit_code: i32) -> ExecOutput {
        ExecOutput {
            exit_code,
            stdout: Vec::new(),
            stderr: Vec::new(),
            stdout_truncated: false,
            stderr_truncated: false,
        }
    }

    /// fleetr#256: the executor handle runs Exec probes through the
    /// inner runtime under the uid-encoded id, and every outcome maps
    /// to success / failure-with-code / failure-with-distinct-reason.
    /// On the old wiring (plain `NetProbeRunner`) every Exec probe
    /// failed unsupported, so the exit-0 case alone fails there.
    #[test]
    fn exec_executor_runs_probes_by_uid_encoded_id_and_maps_outcomes() {
        use fleetr_agent::{ExecProbeRunner, ProbeRunner};
        use fleetr_api::types::Probe;

        let fake = FakeRuntime::default();
        *fake.exec_script.lock().unwrap() = [
            Ok(exec_output(0)),
            Ok(exec_output(3)),
            Err(ExecError::NotRunning("web-0.main@7".into())),
            Err(ExecError::NamespaceEntry(
                "setns: Operation not permitted".into(),
            )),
            Err(ExecError::CommandNotFound("/bin/nope".into())),
            Err(ExecError::Timeout {
                timeout: Duration::from_millis(250),
                stdout: Vec::new(),
                stderr: Vec::new(),
                stdout_truncated: false,
                stderr_truncated: false,
            }),
            Err(ExecError::InvalidInput("empty argv".into())),
            Err(ExecError::Io(std::io::Error::other("fork failed"))),
        ]
        .into_iter()
        .collect();
        let rt = OciRuntime::from_inner(fake);
        let runner = ExecProbeRunner::new(rt.exec_executor_handle());
        let key = ContainerKey {
            pod: "web-0".into(),
            uid: "Pod/web-0@7".into(),
            container: "main".into(),
        };
        let probe = Probe::Exec {
            command: vec!["/bin/check".into(), "--ready".into()],
            period_ms: None,
            timeout_ms: None,
            success_threshold: None,
            failure_threshold: None,
        };
        let host: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let run = || runner.run(&key, host, &probe, 250);

        assert_eq!(run(), Ok(()), "exit 0 passes");
        let err = run().unwrap_err();
        assert!(
            err.contains("exit code 3"),
            "non-zero names the code: {err}"
        );
        let mut reasons = Vec::new();
        for (kind, preserved) in [
            ("not-running", "is not running"),
            ("namespace-entry refused", "Operation not permitted"),
            ("command-not-found", "/bin/nope"),
            ("timeout", "timed out"),
            ("invalid-input", "empty argv"),
            ("io", "fork failed"),
        ] {
            let err = run().unwrap_err();
            assert!(err.contains(kind), "reason names {kind}: {err}");
            assert!(err.contains(preserved), "reason preserves text: {err}");
            reasons.push(err);
        }
        reasons.sort();
        reasons.dedup();
        assert_eq!(reasons.len(), 6, "every ExecError kind is distinct");

        let calls = rt.inner().exec_calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 8);
        for (cid, argv, timeout) in &calls {
            assert_eq!(cid, "web-0.main@7", "uid-encoded runtime id");
            assert_eq!(argv, &["/bin/check".to_string(), "--ready".to_string()]);
            assert_eq!(*timeout, Duration::from_millis(250));
        }
    }

    /// fleetr#256 locking: an exec in flight holds only the read
    /// lock, so the tick's `list` (and a second exec) proceed while
    /// it runs instead of stalling behind the probe timeout. With an
    /// exclusive lock around exec this deadlocks at the barrier.
    #[test]
    fn exec_in_flight_does_not_block_list_or_other_execs() {
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let fake = FakeRuntime {
            exec_barrier: Some(barrier.clone()),
            ..FakeRuntime::default()
        };
        *fake.exec_script.lock().unwrap() = [Ok(exec_output(0)), Ok(exec_output(0))]
            .into_iter()
            .collect();
        let calls = fake.exec_calls.clone();
        let rt = OciRuntime::from_inner(fake);
        let executor = rt.exec_executor_handle();
        let key = ContainerKey {
            pod: "web-0".into(),
            uid: "Pod/web-0@7".into(),
            container: "main".into(),
        };
        let (tx, rx) = std::sync::mpsc::channel();
        for _ in 0..2 {
            let executor = executor.clone();
            let key = key.clone();
            let tx = tx.clone();
            std::thread::spawn(move || {
                let _ = tx.send(executor.exec(&key, &["/bin/check".into()], 250));
            });
        }
        // Wait until both execs are parked at the barrier (the third
        // party is this thread, below); listing must still return
        // while they are in flight.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while calls.lock().unwrap().len() < 2 {
            assert!(std::time::Instant::now() < deadline, "execs never started");
            std::thread::sleep(Duration::from_millis(1));
        }
        let (list_tx, list_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _ = list_tx.send(rt.list().len());
            });
            let listed = list_rx.recv_timeout(Duration::from_secs(5));
            barrier.wait();
            assert_eq!(listed, Ok(0), "list returned while execs were in flight");
        });
        for _ in 0..2 {
            assert_eq!(
                rx.recv_timeout(Duration::from_secs(10)).unwrap(),
                Ok(0),
                "concurrent execs both complete"
            );
        }
    }
}
