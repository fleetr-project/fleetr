//! The node agent: registers its Node, renews its lease, and keeps the containers of the
//! Pods bound to it running.
//!
//! The decisions are the pure functions of [`fleetr_agent`]
//! ([`fleetr_agent::plan_with_backoff`], [`fleetr_agent::LeaseRenewer`]); this module
//! reads and writes through the API and drives a [`ContainerRuntime`].
//!
//! Lease renewal writes the `Kind::Lease` object named after the Node, with
//! `renew_time_ms` stamped on the agent's clock; the leader's controller judges
//! expiry on its own clock from when the Lease's resourceVersion last changed, so
//! agent clock skew does not matter (see [`crate::controller`]). The Node object
//! itself is only written to register it, change its capacity, or move
//! `status.ready` to the desired value below.
//!
//! Pod networking (docs/networking.md): the controller assigns this Node a
//! slice of the cluster Pod CIDR in `status.podCidr`. Registration creates
//! the Node `ready=false` with no slice; only once the slice is known, the
//! runtime has ensured the bridge for it, and no running container's Pod IP
//! falls outside it does the agent set `ready=true`, so the scheduler never
//! binds a Pod to a Node that cannot address it. Every tick re-ensures the
//! bridge for the cached slice before syncing, and non-`hostNetwork` starts
//! are gated on that ensure (plus the mismatch check) succeeding; a slice
//! that differs from the addresses live containers already hold is an
//! operator problem: the Node goes NotReady, no new non-`hostNetwork` Pods
//! start, and nothing is reconfigured under the live containers. An ensure
//! failure after a restart that found the Node already Ready gates new
//! starts the same way but does not flap `ready` -- adopted Pods keep
//! running while the bridge is repaired.
//!
//! Pod status comes from [`fleetr_agent::ProbeTracker`]: a Pod is Running and ready only
//! while its containers run and its readiness probes pass, a failing liveness probe or an
//! exited container is restarted with CrashLoop backoff, and a Pod whose restart budget is
//! spent becomes Failed and its containers are stopped.
//!
//! Container output is captured into per-Pod log segments
//! ([`fleetr_agent::PodLogs`] under `AgentConfig::log_dir`, capped by
//! [`LOG_CAPS`] per container): every tick drains the runtime's output into
//! the segments before applying stop ops, so a stopping container's final
//! output is kept and sustained output rotates instead of growing without
//! bound. Every tick the shipper ([`crate::log_store`]) copies new records
//! into the node-local log store (`<log_dir>/.fleetr-store/`, versioned
//! records with a sparse time+label index, size+age retention), so logs
//! stay queryable after the Pod is gone. Once a Pod is deleted or no
//! longer assigned to this Node and its containers have stopped, its
//! source log directory is removed (unless unshipped backlog remains);
//! directories left by a previous agent process are reclaimed the same
//! way. A Failed Pod keeps its logs until it is deleted. The segments
//! are served to the API
//! servers on the log listener ([`crate::logs`]); its bound address is
//! registered in the Node's `status.logAddress` so `ctl logs` can reach it
//! through the API.
//!
//! Shutdown policy (fleetr#30): on SIGTERM/SIGINT the agent stops accepting
//! new work, drains container output into the log segments, stops every
//! container it started (the OCI adapter bounds each stop by its grace
//! period), and exits 0. Stopping rather than detaching is deliberate: a
//! detached container would keep serving a Pod the controller reschedules
//! once this Node's lease lapses. A container that survives anyway (agent
//! killed with SIGKILL, host crash) is re-adopted on the next start; see
//! the `oci_runtime` module (Linux only).
//!
//! NAT egress (fleetr#157): once the bridge is ensured and the lease
//! is fresh, every tick syncs the runtime's NAT table
//! (`sync_nat_egress`, fleetr-runtime#39) with the cluster Pod and
//! Service CIDRs; `--no-nat-egress` flips only the enabled argument,
//! so the table is replaced with the Pod-to-Pod-scoped variant rather
//! than left masquerading. A sync failure is logged every tick and
//! does not flap Node readiness.
//!
//! Service proxy (fleetr#121, [`crate::proxy`]): once the bridge is
//! ensured, every tick lists the Services and reconciles the proxy
//! listeners (cluster IP `/32`s on the bridge, round-robin to ready
//! endpoints with same-Node preference and remote fallback, fleetr#133,
//! accept-and-close when there are none anywhere). While
//! the network is not ready or the lease is fenced the listeners are
//! closed, so a partitioned or unaddressed Node refuses cluster-IP
//! connections promptly instead of serving stale endpoints. Cluster DNS
//! (fleetr#122, [`crate::dns`]) reconciles from the same Service list
//! onto the bridge gateway (`<slice>.1:53`, the nameserver injected
//! into non-`hostNetwork` Pods' `/etc/resolv.conf`) and clears with the
//! proxy, so a fenced or unaddressed Node stops answering from stale
//! Service state too. The Ingress controller (fleetr#123,
//! [`crate::ingress`]) listens on `0.0.0.0:--ingress-port` (default
//! 8080, `0` disables) -- plus `0.0.0.0:--ingress-tls-port` (default
//! 8443) for HTTPS termination when `--ingress-tls-cert` names SNI
//! certificates -- and reconciles from the same tick's Ingress and
//! Service lists, routing host/path to backend cluster IPs through the
//! proxy; it clears with the proxy and DNS. The proxy and Ingress
//! share one activity tracker (fleetr#141): every tick the agent
//! publishes its per-Service last-connection report in its own Node
//! status (`status.serviceActivity`, docs/scale-to-zero.md section
//! 2) -- immediately when new activity was recorded, otherwise as a
//! 1 s heartbeat, well under the 5 s minimum idle window -- and the
//! controller aggregates the reports into reconcile. A connection
//! held for an asleep backend's wake-up (fleetr#142,
//! docs/scale-to-zero.md section 3) raises the tracker's wake
//! signal, and the loop publishes the report out of tick rather
//! than up to one tick later, so the controller starts the wake
//! while the proxy holds the connection; the Deployment list each
//! tick also feeds the proxy and Ingress the asleep/waking state
//! the hold predicate needs. While fenced
//! or unaddressed nothing is published and the tracker is cleared,
//! so the report goes stale and fails awake instead of claiming
//! idleness nobody observed.
//!
//! Self-fencing: while [`LeaseRenewer::fenced`] is true (no renewal ever succeeded, or
//! the last one is older than `ttl - margin`) the agent stops every container and starts
//! none, without needing the API, so a partitioned Node does not keep running Pods the
//! controller rescheduled elsewhere. Pod-status writes are skipped while fenced: the
//! controller already treats the Node as NotReady from the lapsed lease, and a stale
//! status write from a partitioned agent could fight the replacement Pods' status.
//!
//! Hypothesis: the default margin (`ttl / 3`) may be shorter than the real runtime's
//! container stop grace period, so a slow stop could still overlap the replacement Pod.
//! Verify by measuring stop latency of the OCI runtime under load against `ttl / 3` for
//! the deployed `lease_ttl`; widen the margin via `LeaseRenewer::with_margin` if stops
//! regularly exceed it.
//!
//! Probes run on bounded worker threads inside `fleetr-agent`
//! (fleetr-agent#33): the tick dispatches due probes and collects results
//! on a later tick, so a slow probe cannot delay lease renewal.
//!
//! Migration dedupe (fleetr#291): the loop owns an
//! [`crate::migration_agent::AgentMigrationExecutor`], restored from
//! `<log_dir>/.fleetr-store/migration-dedupe.snapshot` at startup --
//! before any migration command could be handled -- and ticked every
//! iteration, so a step completing on a tick persists its dedupe
//! immediately and a failed save retries on the next tick. There is
//! no migration command transport yet (docs/live-migration.md); when
//! it lands it must deliver through that executor, not a bare
//! `fleetr_agent::MigrationExecutor`, or dedupe restarts empty.
//!
//! Pod certificates (fleetr#310): every unfenced tick the
//! [`PodCertManager`] feeds the Pods assigned to this Node to
//! `fleetr_agent::cert::PodCertPlanner`, generates a fresh keypair
//! and CSR on this Node (`fleetr_pki::generate_pod_csr`; the private
//! key never leaves it) for each Pod the planner returns, posts the
//! CSR to `POST /v1/Pod/{name}/csr` over the agent's authenticated
//! API client, and delivers the signed leaf plus key as mode-0400
//! files under `<log_dir>/.fleetr-certs/<pod>/` (see
//! [`POD_CERT_DIR`]). Renewal, failure backoff and in-flight
//! tracking are the planner's; a failed request or delivery leaves
//! any previously delivered pair untouched and backs off. When a
//! Pod leaves the assigned set its pair is removed; the first tick
//! after a restart also sweeps pairs left by a previous process for
//! Pods no longer assigned. Mounting the directory into the Pod's
//! containers (the tmpfs delivery docs/pod-mtls.md describes) is
//! separate runtime wiring, so until then the files live in the
//! agent's state area, owner-only, and are deleted with the Pod's
//! assignment.
//!
//! Service certificates (fleetr#312) mirror that wiring: every
//! unfenced tick the [`ServiceCertManager`] derives the (Service,
//! endpoint Pod incarnation) obligations from the Service status
//! endpoints naming Pods assigned to this Node, feeds them to
//! `fleetr_agent::cert::ServiceCertPlanner`, and for each key the
//! planner returns generates a fresh keypair and CSR on this Node
//! (`fleetr_pki::generate_service_csr`; the private key never
//! leaves it), posts the CSR to `POST /v1/Service/{name}/csr`
//! naming the endpoint Pod and its create revision, and delivers
//! the signed leaf plus key as mode-0400 files under
//! `<log_dir>/.fleetr-certs/<pod>/services/<service>/`. A failed
//! request or delivery leaves any previously delivered pair
//! untouched and backs off; when an obligation leaves the assigned
//! set (endpoint removed, Service deleted, Pod unassigned) its
//! pair is removed, and the first tick after a restart sweeps
//! stale pairs like Pod leaves. Mounting the directory into the
//! endpoint Pod's containers is the same later runtime wiring as
//! for Pod leaves.
//!
//! Hypothesis: renewing at one third of validity with the planner
//! backoff rides out an API outage shorter than that third, for
//! Pod and Service leaves alike. Verify by fault injection
//! against a real server (kill the CSR endpoint for a third of a
//! short-lived leaf's validity); not yet measured.

use crate::dns::ClusterDns;
use crate::indicators::IndicatorTracker;
use crate::ingress::{IngressController, TlsCertSpec, TlsListener};
use crate::log_store::{LogStore, STORE_DIR};
use crate::metrics::{ContainerSample, MetricsCollector};
use crate::migration_agent::AgentMigrationExecutor;
use crate::proxy::{ActivityTracker, ServiceProxy};
use crate::server::Tls;
use fleetr_agent::cert::{
    LeafValidity, PodCertInput, PodCertPlanner, PodKey, ServiceCertInput, ServiceCertPlanner,
    ServiceKey,
};
use fleetr_agent::cert_files::{
    remove_pod_leaf, remove_service_leaf, write_pod_leaf, write_service_leaf, SERVICES_DIR_NAME,
};
use fleetr_agent::net::PodNetwork;
use fleetr_agent::{
    apply, plan_with_backoff, BackoffConfig, Caps, ConditionConfig, ConditionPublisher,
    ContainerRuntime, ContainerState, ExecExecutor, ExecProbeRunner, LeaseRenewer, LogError, Op,
    PodLogs, ProbeConfig, ProbeRunner, ProbeTracker, ProcHostSampler, RestartTracker,
    RunningContainer, RuntimeError,
};
use fleetr_api::api::Error as ApiError;
use fleetr_api::http::{At, Client, ClientError, PodCsrResponse, ServiceCsrResponse};
use fleetr_api::types::{
    Deployment, Ingress, Lease, LeaseSpec, Node, NodeSpec, NodeStatus, ObjectMeta, Pod, PodPhase,
    PodSpec, PodStatus, Resources, Service,
};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct AgentConfig {
    /// Node name, also the certificate identity of the agent.
    pub node: String,
    /// API servers as (address, certificate identity); each call tries them in order.
    pub servers: Vec<(SocketAddr, String)>,
    pub capacity: Resources,
    pub tick: Duration,
    pub lease_ttl: Duration,
    /// Root of the per-Pod log segments (`<log_dir>/<pod>/<container>/`).
    pub log_dir: PathBuf,
    /// Address the Pod log listener binds and registers in the Node's
    /// `status.logAddress`. Port 0 picks an ephemeral port and registers the
    /// bound address; the address must be reachable from the API servers, so
    /// a multi-host deployment sets it to a routable address. An unspecified
    /// address (`0.0.0.0` / `[::]`) is never registered: it is not dialable
    /// from another host (see [`registered_log_address`]).
    pub log_addr: SocketAddr,
    /// MTU of the Pod bridge and veth interfaces (`--pod-mtu`).
    pub pod_mtu: u32,
    /// Port the Ingress controller listens on (`--ingress-port`,
    /// docs/networking.md); 0 disables plain-HTTP Ingress on this Node.
    pub ingress_port: u16,
    /// Port the Ingress TLS listener binds (`--ingress-tls-port`);
    /// 0 disables it. It binds only when `ingress_tls_certs` is
    /// non-empty.
    pub ingress_tls_port: u16,
    /// SNI certificates for Ingress TLS termination
    /// (`--ingress-tls-cert`, repeatable); empty means no HTTPS.
    pub ingress_tls_certs: Vec<TlsCertSpec>,
    /// Host address to register in `status.address` (`--node-address`,
    /// docs/cross-node-networking.md); `None` derives it from the local
    /// address of the route to the first API server. Verified assigned
    /// to a host interface and outside the Pod/Service CIDRs before
    /// registration; an address failing either check is not registered.
    pub node_address: Option<Ipv4Addr>,
    /// Cluster Pod CIDR (`--pod-cidr`, as on the server): bounds stale
    /// cross-Node route withdrawal and the address check above.
    pub pod_cidr: String,
    /// Service cluster-IP range (`--service-cidr`, as on the server).
    pub service_cidr: String,
    /// NAT egress for Pods (`--no-nat-egress` clears it, fleetr#157):
    /// true masquerades Pod traffic leaving the cluster; false still
    /// syncs the table, scoped to Pod-to-Pod with the rest dropped.
    pub nat_egress: bool,
    /// Whether the runtime assigns bridge addresses on this host
    /// (the slice gateway and the Service cluster-IP `/32`s): true
    /// for the OCI runtime, false for the fake runtime
    /// (`dev --with-agent`, `--runtime fake`), whose
    /// `ensure_network` is a no-op and which has no bridge. When
    /// false the agent attempts neither the gateway DNS bind nor
    /// the cluster-IP proxy binds -- the addresses do not exist
    /// here, so binding can only fail every tick (fleetr#287).
    /// Ingress still binds its `0.0.0.0` port, which is how dev
    /// serves it.
    pub bridge_addresses: bool,
    /// Cluster log aggregator endpoints as (address, certificate
    /// identity), tried in order (fleetr#293); empty disables
    /// shipping, and stored logs then live only on this Node.
    pub log_aggregators: Vec<(SocketAddr, String)>,
}

/// Default cluster Pod CIDR, as `fleetr server --pod-cidr`.
pub const DEFAULT_POD_CIDR: &str = "10.244.0.0/16";
/// Default Service CIDR, as `fleetr server --service-cidr`.
pub const DEFAULT_SERVICE_CIDR: &str = "10.96.0.0/16";

/// Default Ingress listen port (docs/networking.md): every agent serves
/// Ingress on `0.0.0.0:8080` unless `--ingress-port` says otherwise.
pub const DEFAULT_INGRESS_PORT: u16 = 8080;

/// Default Ingress TLS listen port (docs/networking.md): bound on
/// `0.0.0.0:8443` only when at least one `--ingress-tls-cert` is given.
pub const DEFAULT_INGRESS_TLS_PORT: u16 = 8443;

/// Default Pod interface MTU: no overlay, so no encapsulation overhead to
/// subtract from the usual Ethernet MTU (docs/networking.md).
pub const DEFAULT_POD_MTU: u32 = 1500;

/// Log retention per container: 1 MiB segments, 10 MiB in total. The pump
/// runs every tick, so a container spewing output rotates its oldest
/// segments away instead of filling the Node's disk.
pub const LOG_CAPS: Caps = Caps {
    segment_bytes: 1 << 20,
    total_bytes: 10 << 20,
};

/// Directory under `AgentConfig::log_dir` holding delivered Pod
/// leaf pairs (`<log_dir>/.fleetr-certs/<pod>/tls.crt|tls.key`,
/// fleetr#310). It lives in the agent's state area next to the log
/// store because that is the one per-agent directory the agent
/// already owns; the dot prefix keeps it out of the per-Pod log
/// namespace, and log reclaim keeps it explicitly. The runtime
/// mount into the Pod (tmpfs, docs/pod-mtls.md) is later wiring.
pub const POD_CERT_DIR: &str = ".fleetr-certs";

/// The agent's in-memory sync state: restart bookkeeping and probe results. Lost on an
/// agent restart, after which every probe starts again (a Pod is not ready until its
/// probe passes).
///
/// `terminal` remembers each Pod the agent decided is Failed or Succeeded
/// (fleetr-agent#43), with the spec it was decided for, until the API lists
/// that Pod in the decided phase. Without it a lost status write (conflict,
/// no leader) would show the Pod as Running again with its containers
/// already stopped, and the next plan would restart it.
#[derive(Debug)]
pub struct SyncState {
    pub restarts: RestartTracker,
    pub probes: ProbeTracker,
    /// Per-Pod log segments fed from the runtime's output every tick.
    pub logs: PodLogs,
    /// Node-local log store the shipper copies segments into every tick.
    pub store: LogStore,
    /// Node-local metrics TSDB fed by the collector on the tick
    /// (fleetr#146, [`crate::metrics`]); shared with the log listener,
    /// which serves the top query from it (fleetr#147).
    pub metrics: std::sync::Arc<std::sync::Mutex<MetricsCollector>>,
    /// This Node's capacity, for the node capacity series; set from
    /// `AgentConfig` by `run_until` (zero until then).
    pub capacity: Resources,
    /// Earliest local disk failure not yet handed to the Node
    /// conditions sampler (fleetr#273): log pump/ship/reclaim and
    /// metrics snapshot persist failures note here during the tick,
    /// and `sync_once` transfers it into
    /// `ProcHostSampler::note_disk_error` before publishing, so a
    /// failure on a fenced or unaddressed tick is not lost.
    /// Network/API failures (lease, publish, list) never note.
    pending_disk_error_ms: Option<u64>,
    terminal: BTreeMap<String, (PodSpec, PodPhase)>,
    /// Pod leaf request/renewal/delivery state (fleetr#310).
    pub pod_certs: PodCertManager,
    /// Service leaf request/renewal/delivery state (fleetr#312),
    /// sharing the Pod leaves' cert base directory.
    pub service_certs: ServiceCertManager,
}

impl SyncState {
    pub fn new(
        backoff: BackoffConfig,
        probes: ProbeConfig,
        logs: PodLogs,
        store: LogStore,
        cert_base: PathBuf,
    ) -> Self {
        SyncState {
            restarts: RestartTracker::new(backoff),
            probes: ProbeTracker::new(probes),
            logs,
            store,
            metrics: std::sync::Arc::new(std::sync::Mutex::new(MetricsCollector::new())),
            capacity: Resources::default(),
            pending_disk_error_ms: None,
            terminal: BTreeMap::new(),
            pod_certs: PodCertManager::new(cert_base.clone()),
            service_certs: ServiceCertManager::new(cert_base),
        }
    }

    /// Note a local disk failure at `now_ms`; the earliest pending
    /// time wins, matching `ProcHostSampler::note_disk_error`.
    fn note_disk_error(&mut self, now_ms: u64) {
        self.pending_disk_error_ms = Some(match self.pending_disk_error_ms {
            Some(prev) => prev.min(now_ms),
            None => now_ms,
        });
    }
}

/// Hand any pending disk failure to the conditions sampler so the
/// next published report carries `disk_error_since_ms`
/// (fleetr#273). Called on the tick before publishing; the
/// out-of-tick publish path (`conditions: None`) never reaches
/// here and leaves the pending note for the next tick.
fn note_pending_disk_error(
    state: &mut SyncState,
    conditions: &mut ConditionPublisher<ProcHostSampler>,
) {
    if let Some(at_ms) = state.pending_disk_error_ms.take() {
        conditions.sampler_mut().note_disk_error(at_ms);
    }
}

/// Pod leaf lifecycle in the agent shell (fleetr#310): the planner
/// decides when, this type does the I/O. Validity is tracked from
/// each successful response (`notAfterMs`, with the tick time as
/// the issue time); a Pod with no delivered leaf has no validity
/// and is requested immediately. State is in-memory only: after a
/// restart every assigned Pod is re-requested and its pair
/// overwritten, which is safe because the old key is replaced, not
/// reused.
#[derive(Debug)]
pub struct PodCertManager {
    planner: PodCertPlanner,
    /// Base directory of the per-Pod pairs (`<base>/<pod>/`).
    base: PathBuf,
    validity: BTreeMap<PodKey, LeafValidity>,
    /// Incarnations whose pair is delivered on disk, so departure
    /// removes exactly those (and a failed removal retries).
    delivered: BTreeSet<PodKey>,
    /// The first tick sweeps pairs a previous agent process left
    /// for Pods no longer assigned, whose keys would otherwise
    /// outlive their Pod on disk.
    swept: bool,
}

impl PodCertManager {
    pub fn new(base: PathBuf) -> Self {
        PodCertManager {
            planner: PodCertPlanner::default(),
            base,
            validity: BTreeMap::new(),
            delivered: BTreeSet::new(),
            swept: false,
        }
    }

    /// One tick: remove pairs of departed Pods, then request a
    /// fresh leaf for every Pod the planner returns. `request` is
    /// the transport seam: given the Pod name, its create revision
    /// and the CSR as PEM, it returns the signed leaf. Only the
    /// CSR crosses it; the generated private key stays here and is
    /// delivered to disk, never logged.
    pub async fn tick<F, Fut>(&mut self, node: &str, pods: &[Pod], now_ms: u64, request: F)
    where
        F: Fn(String, u64, String) -> Fut,
        Fut: std::future::Future<Output = Result<PodCsrResponse, ClientError>>,
    {
        // Assigned incarnations, deduplicated by key; the first
        // occurrence of a key decides its create revision.
        let mut assigned: BTreeMap<PodKey, u64> = BTreeMap::new();
        for pod in pods
            .iter()
            .filter(|p| p.spec.node_name.as_deref() == Some(node))
        {
            assigned
                .entry(PodKey {
                    pod: pod.metadata.name.clone(),
                    uid: pod.metadata.uid.clone(),
                })
                .or_insert(pod.metadata.create_revision);
        }
        self.remove_departed(&assigned);
        let inputs: Vec<PodCertInput> = assigned
            .keys()
            .map(|key| PodCertInput {
                key: key.clone(),
                leaf: self.validity.get(key).copied(),
            })
            .collect();
        for key in self.planner.plan(now_ms, &inputs) {
            let create_revision = assigned[&key];
            match self
                .request_one(&key, create_revision, now_ms, &request)
                .await
            {
                Ok(validity) => {
                    self.planner.record_success(&key);
                    self.validity.insert(key.clone(), validity);
                    // A same-name predecessor whose removal failed
                    // earlier is resolved by this delivery: the
                    // files on disk are this incarnation's now, so
                    // its tracking must not remove them later.
                    self.delivered
                        .retain(|k| k.pod != key.pod || k.uid == key.uid);
                    self.delivered.insert(key);
                }
                Err((class, detail)) => {
                    // Backoff applies to every failure class, and
                    // the previously delivered pair (if any) is
                    // untouched: nothing was written before the
                    // signed leaf was in hand and validated.
                    self.planner.record_failure(&key, now_ms);
                    eprintln!(
                        "fleetr agent: Pod cert request for {:?} failed ({class}): {detail}",
                        key.pod
                    );
                }
            }
        }
    }

    /// Generate a CSR, post it through `request`, validate the
    /// answer, and deliver the pair. The error is a failure class
    /// plus a detail line; neither ever carries key material.
    async fn request_one<F, Fut>(
        &self,
        key: &PodKey,
        create_revision: u64,
        now_ms: u64,
        request: &F,
    ) -> Result<LeafValidity, (&'static str, String)>
    where
        F: Fn(String, u64, String) -> Fut,
        Fut: std::future::Future<Output = Result<PodCsrResponse, ClientError>>,
    {
        let csr =
            fleetr_pki::generate_pod_csr().map_err(|e| ("csr-generation", format!("{e:?}")))?;
        let response = request(key.pod.clone(), create_revision, csr_pem(&csr.csr_der))
            .await
            .map_err(|e| (client_error_class(&e), format!("{e:?}")))?;
        // The answer must be the leaf that was asked for: a
        // mismatched identity, an empty certificate, or an expiry
        // already past is a broken response, not a delivery, and
        // must not clobber a working pair.
        let want_identity = format!("pod.{}.r{create_revision}", key.pod);
        if response.identity != want_identity
            || response.cert_pem.trim().is_empty()
            || response.not_after_ms <= now_ms
        {
            return Err((
                "invalid-response",
                format!(
                    "identity {:?} (want {want_identity:?}), notAfterMs {} at {now_ms}",
                    response.identity, response.not_after_ms
                ),
            ));
        }
        write_pod_leaf(
            &self.base,
            &key.pod,
            response.cert_pem.as_bytes(),
            csr.key_pem.as_bytes(),
        )
        .map_err(|e| ("delivery", e.to_string()))?;
        Ok(LeafValidity {
            issued_at_ms: now_ms,
            expires_at_ms: response.not_after_ms,
        })
    }

    /// Remove the pair of every delivered incarnation that left
    /// the assigned set, before any new request this tick (so a
    /// same-name recreation's fresh pair is never the one
    /// removed), and drop its tracked validity. A failed removal
    /// keeps the tracking entry so the next tick retries; a later
    /// same-name delivery resolves it (see `tick`).
    fn remove_departed(&mut self, assigned: &BTreeMap<PodKey, u64>) {
        if !self.swept {
            self.swept = true;
            self.sweep_stale(assigned);
        }
        let departed: Vec<PodKey> = self
            .delivered
            .iter()
            .filter(|k| !assigned.contains_key(*k))
            .cloned()
            .collect();
        for key in departed {
            match remove_pod_leaf(&self.base, &key.pod) {
                Ok(()) => {
                    self.delivered.remove(&key);
                    self.validity.remove(&key);
                }
                Err(e) => {
                    eprintln!(
                        "fleetr agent: removing Pod cert pair for {:?} failed: {e}",
                        key.pod
                    );
                }
            }
        }
        self.validity.retain(|k, _| assigned.contains_key(k));
    }

    /// First tick only: remove pairs under the base directory
    /// whose Pod is not assigned. This process delivered none of
    /// them, so they are a previous process's residue; an assigned
    /// Pod's pair is left for its re-request to overwrite.
    fn sweep_stale(&mut self, assigned: &BTreeMap<PodKey, u64>) {
        let assigned_names: BTreeSet<&str> = assigned.keys().map(|k| k.pod.as_str()).collect();
        let Ok(entries) = std::fs::read_dir(&self.base) else {
            return; // nothing delivered yet, by anyone
        };
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if assigned_names.contains(name.as_str()) {
                continue;
            }
            if let Err(e) = remove_pod_leaf(&self.base, &name) {
                eprintln!("fleetr agent: sweeping stale Pod cert pair for {name:?} failed: {e}");
            }
        }
    }
}

/// Service leaf lifecycle in the agent shell (fleetr#312), the
/// Service counterpart of [`PodCertManager`]: the planner decides
/// when, this type does the I/O. Obligations are the (Service,
/// endpoint Pod incarnation) pairs whose Pod is assigned to this
/// Node; validity is tracked from each successful response
/// (`notAfterMs`, with the tick time as the issue time), and an
/// obligation with no delivered leaf has no validity and is
/// requested immediately. State is in-memory only: after a
/// restart every obligation is re-requested and its pair
/// overwritten, which is safe because the old key is replaced,
/// not reused.
#[derive(Debug)]
pub struct ServiceCertManager {
    planner: ServiceCertPlanner,
    /// Base directory of the per-Pod pairs, shared with
    /// [`PodCertManager`]; a Service pair lives at
    /// `<base>/<pod>/services/<service>/`.
    base: PathBuf,
    validity: BTreeMap<ServiceKey, LeafValidity>,
    /// Obligations whose pair is delivered on disk, so departure
    /// removes exactly those (and a failed removal retries).
    delivered: BTreeSet<ServiceKey>,
    /// The first tick sweeps pairs a previous agent process left
    /// for obligations no longer assigned, whose keys would
    /// otherwise outlive their endpoint on disk.
    swept: bool,
}

impl ServiceCertManager {
    pub fn new(base: PathBuf) -> Self {
        ServiceCertManager {
            planner: ServiceCertPlanner::default(),
            base,
            validity: BTreeMap::new(),
            delivered: BTreeSet::new(),
            swept: false,
        }
    }

    /// One tick: remove pairs of departed obligations, then
    /// request a fresh leaf for every obligation the planner
    /// returns. Obligations derive from the Service status
    /// endpoints naming Pods assigned to `node`; the endpoint
    /// Pod's incarnation (uid, create revision) comes from the
    /// Pod object itself. `request` is the transport seam: given
    /// the Service name, the endpoint Pod name, its create
    /// revision and the CSR as PEM, it returns the signed leaf.
    /// Only the CSR crosses it; the generated private key stays
    /// here and is delivered to disk, never logged.
    pub async fn tick<F, Fut>(
        &mut self,
        node: &str,
        pods: &[Pod],
        services: &[Service],
        now_ms: u64,
        request: F,
    ) where
        F: Fn(String, String, u64, String) -> Fut,
        Fut: std::future::Future<Output = Result<ServiceCsrResponse, ClientError>>,
    {
        // Assigned Pod incarnations by name; the first occurrence
        // of a name decides its incarnation.
        let mut assigned: BTreeMap<&str, &Pod> = BTreeMap::new();
        for pod in pods
            .iter()
            .filter(|p| p.spec.node_name.as_deref() == Some(node))
        {
            assigned.entry(pod.metadata.name.as_str()).or_insert(pod);
        }
        // Obligations, deduplicated by key; the first occurrence
        // of a key decides its create revision.
        let mut obligations: BTreeMap<ServiceKey, u64> = BTreeMap::new();
        for service in services {
            for endpoint in &service.status.endpoints {
                if let Some(pod) = assigned.get(endpoint.pod.as_str()) {
                    obligations
                        .entry(ServiceKey {
                            service: service.metadata.name.clone(),
                            pod: PodKey {
                                pod: pod.metadata.name.clone(),
                                uid: pod.metadata.uid.clone(),
                            },
                        })
                        .or_insert(pod.metadata.create_revision);
                }
            }
        }
        self.remove_departed(&obligations);
        let inputs: Vec<ServiceCertInput> = obligations
            .keys()
            .map(|key| ServiceCertInput {
                key: key.clone(),
                leaf: self.validity.get(key).copied(),
            })
            .collect();
        for key in self.planner.plan(now_ms, &inputs) {
            let create_revision = obligations[&key];
            match self
                .request_one(&key, create_revision, now_ms, &request)
                .await
            {
                Ok(validity) => {
                    self.planner.record_success(&key);
                    self.validity.insert(key.clone(), validity);
                    // A same-name predecessor incarnation whose
                    // removal failed earlier is resolved by this
                    // delivery: the files on disk are this
                    // incarnation's now, so its tracking must not
                    // remove them later.
                    self.delivered.retain(|k| {
                        k.service != key.service
                            || k.pod.pod != key.pod.pod
                            || k.pod.uid == key.pod.uid
                    });
                    self.delivered.insert(key);
                }
                Err((class, detail)) => {
                    // Backoff applies to every failure class, and
                    // the previously delivered pair (if any) is
                    // untouched: nothing was written before the
                    // signed leaf was in hand and validated.
                    self.planner.record_failure(&key, now_ms);
                    eprintln!(
                        "fleetr agent: Service cert request for {:?} via Pod {:?} \
                         failed ({class}): {detail}",
                        key.service, key.pod.pod
                    );
                }
            }
        }
    }

    /// Generate a CSR, post it through `request`, validate the
    /// answer, and deliver the pair. The error is a failure class
    /// plus a detail line; neither ever carries key material.
    async fn request_one<F, Fut>(
        &self,
        key: &ServiceKey,
        create_revision: u64,
        now_ms: u64,
        request: &F,
    ) -> Result<LeafValidity, (&'static str, String)>
    where
        F: Fn(String, String, u64, String) -> Fut,
        Fut: std::future::Future<Output = Result<ServiceCsrResponse, ClientError>>,
    {
        let csr =
            fleetr_pki::generate_service_csr().map_err(|e| ("csr-generation", format!("{e:?}")))?;
        let response = request(
            key.service.clone(),
            key.pod.pod.clone(),
            create_revision,
            csr_pem(&csr.csr_der),
        )
        .await
        .map_err(|e| (client_error_class(&e), format!("{e:?}")))?;
        // The answer must be the leaf that was asked for: a
        // mismatched identity, an empty certificate, or an expiry
        // already past is a broken response, not a delivery, and
        // must not clobber a working pair.
        let want_identity = format!("svc.{}", key.service);
        if response.identity != want_identity
            || response.cert_pem.trim().is_empty()
            || response.not_after_ms <= now_ms
        {
            return Err((
                "invalid-response",
                format!(
                    "identity {:?} (want {want_identity:?}), notAfterMs {} at {now_ms}",
                    response.identity, response.not_after_ms
                ),
            ));
        }
        write_service_leaf(
            &self.base,
            &key.pod.pod,
            &key.service,
            response.cert_pem.as_bytes(),
            csr.key_pem.as_bytes(),
        )
        .map_err(|e| ("delivery", e.to_string()))?;
        Ok(LeafValidity {
            issued_at_ms: now_ms,
            expires_at_ms: response.not_after_ms,
        })
    }

    /// Remove the pair of every delivered obligation that left
    /// the assigned set, before any new request this tick (so a
    /// same-name recreation's fresh pair is never the one
    /// removed), and drop its tracked validity. A failed removal
    /// keeps the tracking entry so the next tick retries; a later
    /// same-name delivery resolves it (see `tick`).
    fn remove_departed(&mut self, obligations: &BTreeMap<ServiceKey, u64>) {
        if !self.swept {
            self.swept = true;
            self.sweep_stale(obligations);
        }
        let departed: Vec<ServiceKey> = self
            .delivered
            .iter()
            .filter(|k| !obligations.contains_key(*k))
            .cloned()
            .collect();
        for key in departed {
            match remove_service_leaf(&self.base, &key.pod.pod, &key.service) {
                Ok(()) => {
                    self.delivered.remove(&key);
                    self.validity.remove(&key);
                }
                Err(e) => {
                    eprintln!(
                        "fleetr agent: removing Service cert pair for {:?} via Pod {:?} \
                         failed: {e}",
                        key.service, key.pod.pod
                    );
                }
            }
        }
        self.validity.retain(|k, _| obligations.contains_key(k));
    }

    /// First tick only: remove Service pairs under the base
    /// directory whose (Pod, Service) is not an obligation. This
    /// process delivered none of them, so they are a previous
    /// process's residue; an obligation's pair is left for its
    /// re-request to overwrite.
    fn sweep_stale(&mut self, obligations: &BTreeMap<ServiceKey, u64>) {
        let live: BTreeSet<(&str, &str)> = obligations
            .keys()
            .map(|k| (k.pod.pod.as_str(), k.service.as_str()))
            .collect();
        let Ok(pod_entries) = std::fs::read_dir(&self.base) else {
            return; // nothing delivered yet, by anyone
        };
        for pod_entry in pod_entries.flatten() {
            let pod = pod_entry.file_name().to_string_lossy().into_owned();
            let services_dir = pod_entry.path().join(SERVICES_DIR_NAME);
            let Ok(service_entries) = std::fs::read_dir(&services_dir) else {
                continue;
            };
            for service_entry in service_entries.flatten() {
                let service = service_entry.file_name().to_string_lossy().into_owned();
                if live.contains(&(pod.as_str(), service.as_str())) {
                    continue;
                }
                if let Err(e) = remove_service_leaf(&self.base, &pod, &service) {
                    eprintln!(
                        "fleetr agent: sweeping stale Service cert pair for {service:?} \
                         via Pod {pod:?} failed: {e}"
                    );
                }
            }
        }
    }
}

/// The failure class logged for a CSR request error, so an
/// operator can tell a denial from an outage at a glance.
fn client_error_class(e: &ClientError) -> &'static str {
    match e {
        ClientError::Api(_) => "api",
        ClientError::BadRequest(_) => "bad-request",
        ClientError::Transport(_) => "transport",
        ClientError::Timeout(_) => "timeout",
        ClientError::Unavailable(_) => "unavailable",
        ClientError::Forbidden(_) => "denied",
        ClientError::TooManyRequests(_) => "rate-limited",
    }
}

/// PEM-encode a DER CSR as the one `CERTIFICATE REQUEST` block
/// the endpoint takes. Hand-rolled base64: no base64 crate is a
/// direct dependency, and this is the only encoding the agent
/// needs.
fn csr_pem(der: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut body = String::new();
    for chunk in der.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = u32::from(b[0]) << 16 | u32::from(b[1]) << 8 | u32::from(b[2]);
        for (i, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if i <= chunk.len() {
                body.push(ALPHABET[(n >> shift) as usize & 63] as char);
            } else {
                body.push('=');
            }
        }
    }
    let mut pem = String::from("-----BEGIN CERTIFICATE REQUEST-----\n");
    for line in body.as_bytes().chunks(64) {
        pem.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
        pem.push('\n');
    }
    pem.push_str("-----END CERTIFICATE REQUEST-----\n");
    pem
}

/// One decision pass over the Pods listed from the API, without any API I/O.
///
/// Runs the due probes, stores each changed Pod status into `pods` (so `plan` sees a
/// terminal Pod and stops its containers instead of restarting them), applies the stop
/// requests of failed liveness probes together with the backoff-aware plan, and returns the
/// Pods whose status must be written back. A terminal (`Failed`/`Succeeded`) decision is
/// remembered and its write is returned again on every pass until the API lists the Pod
/// in that phase.
pub fn decide<R: ContainerRuntime>(
    node: &str,
    pods: &mut [Pod],
    rt: &mut R,
    state: &mut SyncState,
    runner: &std::sync::Arc<dyn ProbeRunner>,
    network_ready: bool,
    now_ms: u64,
) -> Vec<Pod> {
    // Forget decisions the API has caught up with, or that no longer apply (Pod deleted
    // or its spec replaced).
    state.terminal.retain(|name, (spec, phase)| {
        pods.iter()
            .any(|p| p.metadata.name == *name && p.spec == *spec && p.status.phase != *phase)
    });
    let mut writes = Vec::new();
    for pod in pods.iter_mut() {
        if let Some((_, phase)) = state.terminal.get(&pod.metadata.name) {
            pod.status = PodStatus {
                phase: *phase,
                ready: false,
                container_statuses: Vec::new(),
                // Terminal phase: no Pod IP is reported (docs/networking.md).
                pod_ip: None,
            };
            writes.push(pod.clone());
        }
    }
    let out = state
        .probes
        .tick(node, pods, &rt.list(), &mut state.restarts, runner, now_ms);
    for pod in pods.iter_mut() {
        if state.terminal.contains_key(&pod.metadata.name) {
            continue;
        }
        if let Some(st) = out.status.get(&pod.metadata.name) {
            if *st != pod.status {
                pod.status = st.clone();
                if matches!(st.phase, PodPhase::Failed | PodPhase::Succeeded) {
                    state
                        .terminal
                        .insert(pod.metadata.name.clone(), (pod.spec.clone(), st.phase));
                }
                writes.push(pod.clone());
            }
        }
    }
    let mut ops = out.ops;
    for op in plan_with_backoff(
        node,
        pods,
        &rt.list(),
        &mut state.restarts,
        now_ms,
        network_ready,
    ) {
        // A liveness stop and the plan's own stop of the same container run once.
        if !matches!(&op, Op::Stop(_)) || !ops.contains(&op) {
            ops.push(op);
        }
    }
    // Drain output into the log segments before any Stop removes the
    // container (and with it the runtime's log file), so final output is
    // kept; ship it into the log store; then reclaim the source logs of
    // Pods that are gone from this Node (except any with unshipped
    // backlog, whose source must survive until it drains).
    pump_logs(state, rt, now_ms);
    let backlog = ship_logs(state, pods, now_ms);
    for (op, e) in apply(rt, ops) {
        eprintln!("fleetr agent: {op:?} failed: {e:?}");
    }
    reclaim_logs(node, pods, rt, state, &backlog, now_ms);
    collect_metrics(node, pods, rt, state, now_ms);
    writes
}

/// Sample every running container's cgroup usage into the node-local
/// metrics store (fleetr#146), gated to the collection interval
/// inside the collector. A container the runtime reports no stats
/// for still contributes its restart count; its CPU/memory series
/// get a gap, not a zero.
fn collect_metrics<R: ContainerRuntime>(
    node: &str,
    pods: &[Pod],
    rt: &R,
    state: &mut SyncState,
    now_ms: u64,
) {
    let samples: Vec<ContainerSample> = rt
        .list()
        .into_iter()
        .filter(|c| c.state == ContainerState::Running)
        .map(|c| ContainerSample {
            deployment: pods
                .iter()
                .find(|p| p.metadata.name == c.key.pod)
                .and_then(|p| p.metadata.labels.get("app").cloned()),
            stats: rt.stats(&c.key).unwrap_or_default(),
            restarts: state.restarts.restart_count(&c.key),
            pod: c.key.pod.clone(),
            container: c.key.container.clone(),
        })
        .collect();
    let mut metrics = state
        .metrics
        .lock()
        .expect("metrics collector lock poisoned");
    let persist_failed = match metrics.collect_if_due(now_ms, node, state.capacity, &samples) {
        Some(report) => {
            if report.rejected > 0 {
                eprintln!(
                    "fleetr agent: metrics collection rejected {} sample(s), {} total",
                    report.rejected,
                    metrics.rejected_total()
                );
            }
            report.persist_failed
        }
        None => false,
    };
    drop(metrics);
    if persist_failed {
        state.note_disk_error(now_ms);
    }
}

/// Whether a log pump/reclaim failure is a local disk failure
/// worth noting into the Node conditions sampler (fleetr#273).
/// `Io` is a segment read/write/sync failure; `Corrupt` and `Gap`
/// mean the on-disk segments themselves are damaged or missing,
/// the same storage-integrity class. `BadName` is a naming
/// problem, and `Runtime(NotFound)`/`AlreadyExists` mean the
/// container vanished (or appeared) between listing and draining
/// -- neither says anything about the disk, so neither notes.
/// `Runtime(Other)` does note: in the OCI runtime adapter it
/// wraps log-file I/O errors from `take_output` (open/metadata/
/// seek/read of the container log file).
fn log_error_is_disk_failure(e: &LogError) -> bool {
    match e {
        LogError::Io(_) | LogError::Corrupt { .. } | LogError::Gap { .. } => true,
        LogError::BadName(_) => false,
        LogError::Runtime(RuntimeError::Other(_)) => true,
        LogError::Runtime(RuntimeError::NotFound(_) | RuntimeError::AlreadyExists(_)) => false,
    }
}

/// Drain every listed container's new output into its log segments.
fn pump_logs<R: ContainerRuntime>(state: &mut SyncState, rt: &mut R, now_ms: u64) {
    for (key, e) in state.logs.pump(rt) {
        eprintln!("fleetr agent: log pump for {key:?} failed: {e:?}");
        if log_error_is_disk_failure(&e) {
            state.note_disk_error(now_ms);
        }
    }
}

/// Ship new source records into the log store; returns the Pods whose
/// source directory reclaim must keep this tick (backlog or failure).
fn ship_logs(state: &mut SyncState, pods: &[Pod], now_ms: u64) -> BTreeSet<String> {
    let labels: BTreeMap<String, BTreeMap<String, String>> = pods
        .iter()
        .map(|p| (p.metadata.name.clone(), p.metadata.labels.clone()))
        .collect();
    let report = state.store.ship(&labels, now_ms);
    for e in &report.errors {
        eprintln!("fleetr agent: log shipping failed: {e}");
        // Ship errors are all local filesystem failures (reading
        // source segments, writing the store), so all note.
        state.note_disk_error(now_ms);
    }
    report.backlog_pods
}

/// Remove the log directory of every Pod no longer assigned to this Node
/// whose containers have stopped. Pods still assigned (including Failed
/// ones, whose logs are the debugging record) and Pods with a container
/// still listed (a Stop that has not succeeded yet) keep theirs; the next
/// tick retries once the container is gone.
fn reclaim_logs<R: ContainerRuntime>(
    node: &str,
    pods: &[Pod],
    rt: &R,
    state: &mut SyncState,
    backlog: &BTreeSet<String>,
    now_ms: u64,
) {
    let mut keep: BTreeSet<String> = pods
        .iter()
        .filter(|p| p.spec.node_name.as_deref() == Some(node))
        .map(|p| p.metadata.name.clone())
        .collect();
    keep.extend(rt.list().into_iter().map(|c| c.key.pod));
    keep.extend(backlog.iter().cloned());
    // The log store lives inside the log dir; it is not a Pod directory.
    keep.insert(STORE_DIR.to_string());
    // Neither is the Pod cert base (fleetr#310); reclaiming it
    // would delete delivered leaf keys under running Pods.
    keep.insert(POD_CERT_DIR.to_string());
    for (pod, e) in state.logs.reclaim_except(&keep) {
        eprintln!("fleetr agent: log reclaim for {pod:?} failed: {e:?}");
        if log_error_is_disk_failure(&e) {
            state.note_disk_error(now_ms);
        }
    }
}

/// One agent tick's decision, including lease self-fencing.
///
/// While `lease.fenced(now_ms)` the fenced plan (stop everything, start nothing) is
/// applied and no Pod-status writes are returned; `pods` is not consulted, so the
/// caller can fence without a successful API list. Otherwise this is [`decide`].
// The tick inputs (lease, network readiness, clock) are distinct values
// the caller owns; bundling them into a struct would churn every caller
// for no measured benefit.
#[allow(clippy::too_many_arguments)]
pub fn decide_tick<R: ContainerRuntime>(
    node: &str,
    pods: &mut [Pod],
    rt: &mut R,
    state: &mut SyncState,
    runner: &std::sync::Arc<dyn ProbeRunner>,
    lease: &LeaseRenewer,
    network_ready: bool,
    now_ms: u64,
) -> Vec<Pod> {
    if lease.fenced(now_ms) {
        // Keep the final output of the containers fencing is about to stop.
        // No log reclaim here: without a Pod list, deletion is unknowable.
        pump_logs(state, rt, now_ms);
        ship_logs(state, &[], now_ms);
        for (op, e) in apply(rt, fleetr_agent::sync::plan_fenced(&rt.list())) {
            eprintln!("fleetr agent: {op:?} failed: {e:?}");
        }
        return Vec::new();
    }
    decide(node, pods, rt, state, runner, network_ready, now_ms)
}

/// The agent's view of its Node slice: the slice the controller assigned
/// (learned on lease renewal), whether the runtime last ensured the bridge
/// for it, and whether a live container's Pod IP disagrees with it.
///
/// `network_ready` gates non-`hostNetwork` starts; `desired_ready` is what
/// `status.ready` should say. They differ in one case: an ensure failure
/// on a Node that is already Ready (agent restart, bridge deleted under
/// adopted Pods) gates new starts but must not flap `ready`, while a
/// mismatch always clears it. Failures are logged on state change only:
/// the tick retries every few hundred milliseconds, and one line per tick
/// would bury the transition that matters.
#[derive(Debug, Default)]
pub struct NetworkState {
    slice: Option<PodNetwork>,
    /// A `status.podCidr` value that did not parse as a usable slice.
    invalid_slice: Option<String>,
    ensure_error: Option<String>,
    mismatch: Option<String>,
    /// The mismatch's `ready=false` write has landed; reset when the
    /// mismatch clears so a later one writes again.
    mismatch_ready_cleared: bool,
    /// Last node-address registration refusal, logged on change only.
    address_warning: Option<String>,
}

impl NetworkState {
    pub fn slice(&self) -> Option<PodNetwork> {
        self.slice
    }

    /// Whether new non-`hostNetwork` Pods may start: slice known, bridge
    /// ensured for it, and no live container outside it.
    pub fn network_ready(&self) -> bool {
        self.slice.is_some() && self.ensure_error.is_none() && self.mismatch.is_none()
    }

    /// What `status.ready` should be, given what it currently is. The
    /// ensure must have succeeded to *become* Ready; once Ready, an ensure
    /// failure alone does not clear it (see the type docs), but losing the
    /// slice or a mismatch does.
    pub fn desired_ready(&self, currently_ready: bool) -> bool {
        self.slice.is_some()
            && self.mismatch.is_none()
            && (self.ensure_error.is_none() || currently_ready)
    }

    /// Record the slice read from the Node object (`raw` is the stored
    /// `status.podCidr`, for the log line when it does not parse).
    fn learn_slice(&mut self, raw: Option<&str>, mtu: u32) {
        let parsed = raw.and_then(|cidr| PodNetwork::parse(cidr, mtu));
        let invalid = match (raw, parsed) {
            (Some(cidr), None) => Some(cidr.to_string()),
            _ => None,
        };
        if invalid != self.invalid_slice {
            if let Some(cidr) = &invalid {
                eprintln!(
                    "fleetr agent: status.podCidr {cidr:?} is not a usable Pod slice; \
                     staying NotReady and starting no non-hostNetwork Pods"
                );
            }
            self.invalid_slice = invalid;
        }
        if parsed != self.slice {
            if let Some(net) = parsed {
                eprintln!(
                    "fleetr agent: Pod slice {}/{} (gateway {})",
                    net.slice, net.prefix_len, net.gateway
                );
            }
            self.slice = parsed;
        }
    }

    /// The host address to register in `status.address` this renewal,
    /// recomputed so a DHCP/cabling change re-registers (peers replace
    /// their next hop next tick). Refusals log on change only.
    fn node_address<R: ContainerRuntime>(&mut self, cfg: &AgentConfig, rt: &R) -> Option<String> {
        let candidate = cfg.node_address.or_else(|| derived_node_address(cfg));
        let assigned = rt.host_ipv4_addrs().unwrap_or_default();
        match registered_node_address(candidate, &assigned, &cfg.pod_cidr, &cfg.service_cidr) {
            Ok(addr) => {
                self.address_warning = None;
                addr
            }
            Err(warning) => {
                if self.address_warning.as_deref() != Some(&warning) {
                    eprintln!("fleetr agent: WARNING: {warning}");
                    self.address_warning = Some(warning);
                }
                None
            }
        }
    }

    /// Ensure the bridge for the cached slice through the runtime and
    /// re-check live containers against it. Called every tick before sync
    /// (and on renewal, where the ready decision needs the outcome).
    fn refresh<R: ContainerRuntime>(&mut self, rt: &mut R) {
        let ensure_error = rt
            .ensure_network(self.slice.as_ref())
            .err()
            .map(|e| format!("{e:?}"));
        if ensure_error != self.ensure_error {
            match &ensure_error {
                Some(e) => eprintln!(
                    "fleetr agent: ensuring the Pod network failed: {e}; \
                     non-hostNetwork starts are gated until it succeeds"
                ),
                None => eprintln!("fleetr agent: Pod network ensured"),
            }
            self.ensure_error = ensure_error;
        }
        let mismatch = self.slice.and_then(|net| slice_mismatch(&net, &rt.list()));
        if mismatch != self.mismatch {
            match &mismatch {
                Some(m) => eprintln!(
                    "fleetr agent: {m}; marking the Node NotReady and starting \
                     no new non-hostNetwork Pods -- drain the Node to resolve"
                ),
                None => eprintln!("fleetr agent: Pod slice mismatch cleared"),
            }
            self.mismatch = mismatch;
        }
        if self.mismatch.is_none() {
            self.mismatch_ready_cleared = false;
        }
    }
}

/// The address the cluster DNS listener should bind this tick:
/// the bridge gateway, which exists only once the bridge is
/// ensured (`network_ready`) and only when the runtime assigns
/// bridge addresses at all. With the fake runtime there is no
/// gateway address on the host, so no bind is attempted
/// (fleetr#287).
fn dns_listen_addr(cfg: &AgentConfig, network: &NetworkState) -> Option<SocketAddr> {
    if !cfg.bridge_addresses || !network.network_ready() {
        return None;
    }
    network
        .slice()
        .map(|net| SocketAddr::from((net.gateway, 53)))
}

/// Why the slice disagrees with a live container, if it does: a running
/// container holding a Pod IP outside the slice, or a reserved address
/// inside it (network, gateway, broadcast). That is the signature of the
/// slice having changed under live Pods; the agent must not reconfigure
/// anything under them (docs/networking.md, Addressing).
fn slice_mismatch(slice: &PodNetwork, running: &[RunningContainer]) -> Option<String> {
    running
        .iter()
        .filter(|c| c.state == ContainerState::Running)
        .find_map(|c| {
            let ip = c.pod_ip?;
            slice.is_reserved(ip).then(|| {
                format!(
                    "container {}.{} holds Pod IP {ip}, which is not a usable \
                     address in the assigned slice {}/{}",
                    c.key.pod, c.key.container, slice.slice, slice.prefix_len
                )
            })
        })
}

/// Whether a failed call should fail over to the next server: the server
/// never answered (`Transport`, `Timeout`) or could not serve it
/// (`Unavailable`). An API refusal is an answer and does not fail over.
/// `Timeout` used to arrive as `Transport` (fleetr-api#104), so it must
/// fail over to keep the pre-#104 behavior.
fn fails_over(e: &ClientError) -> bool {
    matches!(
        e,
        ClientError::Transport(_) | ClientError::Unavailable(_) | ClientError::Timeout(_)
    )
}

struct Servers(Vec<Client>);

impl Servers {
    /// Try each server until one answers; a refusal by the API is an answer.
    async fn try_each<T, F, Fut>(&self, f: F) -> Result<T, ClientError>
    where
        F: Fn(Client) -> Fut,
        Fut: std::future::Future<Output = Result<T, ClientError>>,
    {
        let mut last = ClientError::Transport("no API server configured".into());
        for c in &self.0 {
            match f(c.clone()).await {
                Err(e) if fails_over(&e) => last = e,
                other => return other,
            }
        }
        Err(last)
    }
}

/// How many times one lease renewal re-reads and retries after a conflict.
/// The leader's own Node writes (a bind rewrites the Node, marking it not
/// ready rewrites it too) bump the Node's resourceVersion between the
/// agent's read and its write, so a conflict is an expected race,
/// not a failed lease: under CPU starvation the next agent tick can be
/// seconds away, past the lease TTL, and the controller then replaces the
/// Node's Pods even though the agent was alive and trying to renew
/// (fleetr#66). Retrying at once from a fresh read closes that window;
/// the bound keeps a Node under continuous writes from spinning here
/// instead of returning to the tick loop.
const RENEW_ATTEMPTS: usize = 5;

/// Run `attempt` until it succeeds, retrying only the errors a fresh read
/// can resolve: a resourceVersion conflict, or the Node appearing between
/// the read that missed it and the create. Any other error, and the last
/// conflict once `attempts` are spent, is returned as-is.
async fn retry_on_conflict<T, F, Fut>(attempts: usize, mut attempt: F) -> Result<T, ClientError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ClientError>>,
{
    let mut left = attempts.max(1);
    loop {
        match attempt().await {
            Err(ClientError::Api(ApiError::Conflict { .. } | ApiError::AlreadyExists))
                if left > 1 =>
            {
                left -= 1;
            }
            other => return other,
        }
    }
}

/// Outcome of one lease renewal. The Lease write and the Node write are
/// judged independently: a renewal whose Lease landed counts for fencing
/// (`lease_renewed`) even when the Node read/write or the bridge ensure
/// failed, because the controller judges expiry from the Lease alone --
/// recording it only on full success would fence a live agent whose Node
/// write keeps conflicting.
#[derive(Debug)]
pub struct RenewOutcome {
    pub lease_renewed: bool,
    pub error: Option<ClientError>,
}

/// Register the Node if needed, learn its Pod slice, ensure the bridge,
/// move `status.ready` to the desired value, and renew its Lease. The
/// Node write is registration, a changed capacity (spec), or a ready /
/// log-address change (status; a plain update keeps the stored status,
/// and create discards a submitted one). Registration creates the Node
/// `ready=false` with no slice and does not set it Ready: that waits for
/// the controller to assign `status.podCidr` and for the ensure to
/// succeed (see [`NetworkState`]). The renewal itself is the Lease write:
/// create the Lease named after the Node, or rewrite it with
/// `renew_time_ms` stamped on the agent's clock (`now_ms`). A conflict
/// with a concurrent write is retried from a fresh read (see
/// [`RENEW_ATTEMPTS`]).
async fn renew<R: ContainerRuntime>(
    servers: &Servers,
    cfg: &AgentConfig,
    log_address: Option<&str>,
    now_ms: u64,
    rt: &mut R,
    network: &mut NetworkState,
) -> RenewOutcome {
    let mut left = RENEW_ATTEMPTS.max(1);
    let mut lease_renewed = false;
    loop {
        let outcome = renew_once(servers, cfg, log_address, now_ms, rt, network).await;
        lease_renewed |= outcome.lease_renewed;
        match outcome.error {
            Some(ClientError::Api(ApiError::Conflict { .. } | ApiError::AlreadyExists))
                if left > 1 =>
            {
                left -= 1;
            }
            error => {
                return RenewOutcome {
                    lease_renewed,
                    error,
                }
            }
        }
    }
}

async fn renew_once<R: ContainerRuntime>(
    servers: &Servers,
    cfg: &AgentConfig,
    log_address: Option<&str>,
    now_ms: u64,
    rt: &mut R,
    network: &mut NetworkState,
) -> RenewOutcome {
    // Lease first, then the Node: between the two writes the Node is exactly as
    // live as it was before the renewal (not ready, or ready with the previous
    // Lease), never ready with an expired Lease, which a controller pass in
    // that window would mark NotReady and replace its Pods.
    if let Err(e) = renew_lease(servers, cfg, now_ms).await {
        return RenewOutcome {
            lease_renewed: false,
            error: Some(e),
        };
    }
    let mut outcome = RenewOutcome {
        lease_renewed: true,
        error: None,
    };
    let node = servers
        .try_each(|c| async move { c.get::<Node>(&cfg.node, At::Latest).await })
        .await;
    match node {
        Ok(mut n) => {
            // Learn the slice and ensure before deciding readiness, so the
            // desired value below reflects this read, not the last tick's.
            network.learn_slice(n.status.pod_cidr.as_deref(), cfg.pod_mtu);
            network.refresh(rt);
            let node_address = network.node_address(cfg, rt);
            let desired_ready = network.desired_ready(n.status.ready);
            if n.spec.capacity != cfg.capacity {
                n.spec.capacity = cfg.capacity;
                match servers
                    .try_each(|c| {
                        let n = n.clone();
                        async move { c.update(&n, Some("capacity")).await }
                    })
                    .await
                {
                    Ok(updated) => n = updated,
                    Err(e) => {
                        outcome.error = Some(e);
                        return outcome;
                    }
                }
            }
            if n.status.ready != desired_ready
                || n.status.log_address.as_deref() != log_address
                || n.status.address != node_address
            {
                // Mutate the read object: `status.podCidr` is the
                // controller's, and writing back what was read preserves
                // it (the API also restores it server-side).
                n.status.ready = desired_ready;
                n.status.log_address = log_address.map(String::from);
                n.status.address = node_address;
                if let Err(e) = servers
                    .try_each(|c| {
                        let n = n.clone();
                        async move { c.update_status(&n, Some("ready")).await }
                    })
                    .await
                {
                    outcome.error = Some(e);
                }
            }
        }
        Err(ClientError::Api(ApiError::NotFound)) => {
            network.learn_slice(None, cfg.pod_mtu);
            network.refresh(rt);
            let node_address = network.node_address(cfg, rt);
            let n = Node {
                metadata: ObjectMeta {
                    name: cfg.node.clone(),
                    ..Default::default()
                },
                spec: NodeSpec {
                    capacity: cfg.capacity,
                    unschedulable: false,
                },
                status: NodeStatus {
                    ready: false,
                    log_address: log_address.map(String::from),
                    pod_cidr: None,
                    address: node_address.clone(),
                    service_activity: None,
                    conditions: None,
                },
            };
            let created = servers
                .try_each(|c| {
                    let n = n.clone();
                    async move { c.create(&n, Some("register")).await }
                })
                .await;
            match created {
                Ok(mut created) => {
                    // Create discards the submitted status; write it back so
                    // the log address is registered even while the Node
                    // waits for its slice. Ready stays false.
                    created.status.ready = false;
                    created.status.log_address = log_address.map(String::from);
                    created.status.address = node_address;
                    if let Err(e) = servers
                        .try_each(|c| {
                            let n = created.clone();
                            async move { c.update_status(&n, Some("register")).await }
                        })
                        .await
                    {
                        outcome.error = Some(e);
                    }
                }
                Err(e) => outcome.error = Some(e),
            }
        }
        Err(e) => outcome.error = Some(e),
    }
    outcome
}

/// Clear `status.ready` after a slice mismatch was detected on a tick
/// between renewals, preserving `status.podCidr` from the read object.
/// Retried on conflict like a renewal; the caller retries on the next
/// tick if this still fails.
async fn clear_ready(
    servers: &Servers,
    cfg: &AgentConfig,
    log_address: Option<&str>,
) -> Result<(), ClientError> {
    retry_on_conflict(RENEW_ATTEMPTS, || async move {
        let mut n = servers
            .try_each(|c| async move { c.get::<Node>(&cfg.node, At::Latest).await })
            .await?;
        if n.status.ready || n.status.log_address.as_deref() != log_address {
            n.status.ready = false;
            n.status.log_address = log_address.map(String::from);
            servers
                .try_each(|c| {
                    let n = n.clone();
                    async move { c.update_status(&n, Some("ready")).await }
                })
                .await?;
        }
        Ok(())
    })
    .await
}

/// Create or rewrite this Node's Lease object. Only the agent writes its own
/// Lease (the API authorizes exactly that), so a conflict means a concurrent
/// renewal from a restarted agent process; the caller's retry re-reads.
async fn renew_lease(servers: &Servers, cfg: &AgentConfig, now_ms: u64) -> Result<(), ClientError> {
    let lease = servers
        .try_each(|c| async move { c.get::<Lease>(&cfg.node, At::Latest).await })
        .await;
    match lease {
        Ok(mut l) => {
            l.spec.renew_time_ms = now_ms;
            servers
                .try_each(|c| {
                    let l = l.clone();
                    async move { c.update(&l, Some("lease")).await }
                })
                .await
                .map(|_| ())
        }
        Err(ClientError::Api(ApiError::NotFound)) => {
            let l = Lease {
                metadata: ObjectMeta {
                    name: cfg.node.clone(),
                    ..Default::default()
                },
                spec: LeaseSpec {
                    renew_time_ms: now_ms,
                },
            };
            servers
                .try_each(|c| {
                    let l = l.clone();
                    async move { c.create(&l, Some("lease")).await }
                })
                .await
                .map(|_| ())
        }
        Err(e) => Err(e),
    }
}

/// Publish the due Node-status reports -- service activity
/// (fleetr#141) and latched Node conditions (fleetr-agent#27) --
/// in one status write, preserving the rest of the status. On
/// the tick `conditions` samples the host and a due conditions
/// report rides the same write as a due activity report; out of
/// tick (a held wake-up connection, fleetr#142) `conditions` is
/// `None` and only the activity report is considered, fetching
/// the Node fresh. `node` is the object carrying the CAS
/// revision when the caller already has one. A conflict (the
/// controller assigned a slice meanwhile) leaves both reports
/// unmarked and the next publish retries from a fresh read. A
/// publish failure never fails the caller: Pods keep running,
/// the reports go stale, and scale-to-zero fails awake while
/// condition freshness reads unknown -- except that a wake
/// publish failing delays the wake to the next tick's retry,
/// with the connection held meanwhile.
///
/// Local disk failures from the tick (log pump/ship/reclaim,
/// metrics snapshot persist) are noted into the sampler via
/// [`note_pending_disk_error`] before this publish (fleetr#273),
/// so `disk_error_since_ms` reflects real failures; network/API
/// failures (lease renewal, this publish) never note. Memory
/// pressure is sampled from `/proc/meminfo` on every tick.
async fn publish_node_reports(
    servers: &Servers,
    node: Option<Node>,
    proxy: &mut ServiceProxy,
    conditions: Option<&mut ConditionPublisher<ProcHostSampler>>,
    now_ms: u64,
) {
    let activity = proxy.activity_publish(now_ms);
    // Sample even when the Node object is missing, so the monitor
    // stays warm; the report stays unmarked and due.
    let mut conditions = conditions;
    let condition_report = conditions.as_deref_mut().and_then(|c| c.tick(now_ms));
    if activity.is_none() && condition_report.is_none() {
        return;
    }
    let Some(mut node) = node else {
        return; // Node not registered yet; nothing to publish into
    };
    if let Some((report, _)) = &activity {
        node.status.service_activity = Some(report.clone());
    }
    if let Some(report) = &condition_report {
        node.status.conditions = Some(*report);
    }
    let reason = if activity.is_some() {
        "activity"
    } else {
        "conditions"
    };
    match servers
        .try_each(|c| {
            let node = node.clone();
            async move { c.update_status(&node, Some(reason)).await }
        })
        .await
    {
        Ok(_) => {
            if let Some((report, generation)) = &activity {
                proxy.mark_activity_published(report.reported_at_ms, *generation);
            }
            if let (Some(publisher), Some(report)) = (conditions, &condition_report) {
                publisher.mark_published(report);
            }
        }
        Err(ClientError::Api(_)) => {}
        Err(e) => {
            eprintln!("fleetr agent: publishing Node reports failed: {e:?}")
        }
    }
}

/// One sync pass: containers first, then Pod statuses, then the Service
/// proxy reconcile. Errors are returned for the log; the next tick
/// starts over from fresh reads.
#[allow(clippy::too_many_arguments)] // see decide_tick
pub async fn sync_once<R: ContainerRuntime>(
    servers_cfg: &AgentConfig,
    clients: &[Client],
    rt: &mut R,
    state: &mut SyncState,
    runner: &std::sync::Arc<dyn ProbeRunner>,
    lease: &LeaseRenewer,
    network_ready: bool,
    proxy: &mut ServiceProxy,
    dns: &mut ClusterDns,
    dns_addr: Option<std::net::SocketAddr>,
    ingress: &mut IngressController,
    conditions: &mut ConditionPublisher<ProcHostSampler>,
    now_ms: u64,
) -> Result<(), ClientError> {
    if lease.fenced(now_ms) {
        // A fenced Node must not serve cluster IPs from stale endpoint
        // state; its containers are being stopped anyway.
        proxy.clear();
        dns.clear();
        ingress.clear();
        // Fence without the API: a partitioned agent cannot list Pods, and must still
        // stop its containers. No Pod-status writes while fenced (see module docs).
        decide_tick(
            &servers_cfg.node,
            &mut [],
            rt,
            state,
            runner,
            lease,
            network_ready,
            now_ms,
        );
        return Ok(());
    }
    let servers = Servers(clients.to_vec());
    let (mut pods, _) = servers
        .try_each(|c| async move { c.list::<Pod>(At::Latest).await })
        .await?;
    for pod in decide_tick(
        &servers_cfg.node,
        &mut pods,
        rt,
        state,
        runner,
        lease,
        network_ready,
        now_ms,
    ) {
        // A conflict means the Pod changed since the read; the next pass looks again.
        match servers
            .try_each(|c| {
                let pod = pod.clone();
                async move { c.update_status(&pod, Some("status")).await }
            })
            .await
        {
            Ok(_) | Err(ClientError::Api(_)) => {}
            Err(e) => return Err(e),
        }
    }
    // Pod certificates (fleetr#310): request/renew/deliver leaves
    // for the Pods assigned to this Node, over the same
    // authenticated client. Failures back off inside the manager
    // and never fail the tick. Fenced ticks returned above, so a
    // partitioned agent neither requests nor removes pairs.
    state
        .pod_certs
        .tick(
            &servers_cfg.node,
            &pods,
            now_ms,
            |pod, revision, csr_pem| {
                let servers = &servers;
                async move {
                    servers
                        .try_each(|c| {
                            let pod = pod.clone();
                            let csr_pem = csr_pem.clone();
                            async move { c.pod_csr(&pod, revision, &csr_pem).await }
                        })
                        .await
                }
            },
        )
        .await;
    // Service certificates (fleetr#312): request/renew/deliver
    // leaves for the Services this Node's Pods are endpoints for,
    // from the Service list this tick already needs for the proxy
    // below. The list runs on every unfenced tick so obligations
    // are tracked even before the bridge is ensured; a list
    // failure keeps the old behavior when the proxy needs the
    // list (report the tick error, listeners stay), and otherwise
    // only skips this tick's Service cert pass. Fenced ticks
    // returned above, so a partitioned agent neither requests nor
    // removes pairs.
    let services = match servers
        .try_each(|c| async move { c.list::<Service>(At::Latest).await })
        .await
    {
        Ok((services, _)) => {
            state
                .service_certs
                .tick(
                    &servers_cfg.node,
                    &pods,
                    &services,
                    now_ms,
                    |service, pod, revision, csr_pem| {
                        let servers = &servers;
                        async move {
                            servers
                                .try_each(|c| {
                                    let service = service.clone();
                                    let pod = pod.clone();
                                    let csr_pem = csr_pem.clone();
                                    async move {
                                        c.service_csr(&service, &pod, revision, &csr_pem).await
                                    }
                                })
                                .await
                        }
                    },
                )
                .await;
            Some(services)
        }
        Err(e) if network_ready => return Err(e),
        Err(e) => {
            eprintln!("fleetr agent: listing Services for cert delivery failed: {e:?}");
            None
        }
    };
    // Service proxy: only once the bridge is ensured (cluster IPs are
    // /32s on it; until then listeners stay absent and dials fail with
    // no route, docs/networking.md). A Service list failure leaves the
    // current listeners in place and is reported like any sync error;
    // the next tick retries.
    if network_ready {
        // NAT egress (fleetr#157): same gate as the bridge/routes --
        // slice assigned and ensured, lease fresh (fenced returned
        // above). Before the lists below, so a list failure does not
        // skip it; a sync failure is logged every tick and never
        // flaps readiness for Pod-to-Pod traffic that already works.
        if let Err(e) = sync_nat_egress(servers_cfg, rt) {
            eprintln!("fleetr agent: {e}");
        }
        // Listed above for Service cert delivery; a list failure
        // with the bridge ensured already returned as the tick
        // error, so the list is present here.
        let services = services.expect("Service list present when network_ready");
        // Deployments feed the wake-up hold predicate (asleep or
        // waking backends, fleetr#142); an Agent identity may list
        // them (docs/rbac.md agent row). A list failure leaves the
        // current listeners in place, like a Service list failure.
        let (deployments, _) = servers
            .try_each(|c| async move { c.list::<Deployment>(At::Latest).await })
            .await?;
        proxy
            .reconcile_at(&servers_cfg.node, &services, &deployments, rt, now_ms)
            .await;
        dns.reconcile(dns_addr, &services).await;
        // Ingress routes to cluster IPs through the proxy, so it
        // reconciles only in the same ensured state, from the live
        // Ingress list plus the Service list above.
        // Cross-Node routes from the live Node list. A list failure
        // leaves the installed routes in place (last known good) and
        // is reported like any sync error; the next tick retries.
        let (nodes, _) = servers
            .try_each(|c| async move { c.list::<Node>(At::Latest).await })
            .await?;
        let (desired, keep, warnings) = desired_node_routes(&nodes, &servers_cfg.node);
        for warning in &warnings {
            eprintln!("fleetr agent: {warning}");
        }
        match parse_cidr(&servers_cfg.pod_cidr) {
            Some(pod_cidr) => match rt.sync_node_routes(&desired, pod_cidr, &keep) {
                Ok(warnings) => {
                    for warning in warnings {
                        eprintln!("fleetr agent: {warning}");
                    }
                }
                Err(e) => eprintln!("fleetr agent: syncing cross-Node routes failed: {e:?}"),
            },
            None => eprintln!(
                "fleetr agent: --pod-cidr {:?} does not parse; cross-Node routes not synced",
                servers_cfg.pod_cidr
            ),
        }
        let (ingresses, _) = servers
            .try_each(|c| async move { c.list::<Ingress>(At::Latest).await })
            .await?;
        ingress.reconcile(&ingresses, &services, &deployments).await;
        // Publish the due activity (fleetr#141) and Node
        // conditions (fleetr-agent#27) reports into this Node's
        // status in one write, from the Node object the list
        // above carries. While fenced or unaddressed nothing is
        // sampled or published, so both reports go stale instead
        // of claiming state nobody observed.
        let node = nodes
            .iter()
            .find(|n| n.metadata.name == servers_cfg.node)
            .cloned();
        // Disk failures noted during this (or an earlier fenced /
        // unaddressed) tick reach the sampler before it samples,
        // so this publish can carry them (fleetr#273).
        note_pending_disk_error(state, conditions);
        publish_node_reports(&servers, node, proxy, Some(conditions), now_ms).await;
    } else {
        proxy.clear();
        dns.clear();
        ingress.clear();
    }
    Ok(())
}

/// Graceful shutdown on SIGTERM/SIGINT (policy in the module docs): drain
/// every container's output into its log segments, then stop every listed
/// container. Returns how many containers were stopped; a stop failure is
/// logged and does not block stopping the rest or exiting — the runtime
/// keeps such a container registered, and the next agent start re-adopts
/// and reconciles it. Bounded by the runtime's per-container stop grace.
pub fn shutdown<R: ContainerRuntime>(rt: &mut R, state: &mut SyncState) -> usize {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    // Disk failures here still note into the state, but no publish
    // follows shutdown, so they are only logged (fleetr#273).
    pump_logs(state, rt, now_ms);
    ship_logs(state, &[], now_ms);
    // Final metrics snapshot (fleetr#265), so history up to the stop
    // survives the restart instead of only up to the last cadence
    // write. A failure is logged and does not block exiting.
    if let Err(e) = state
        .metrics
        .lock()
        .expect("metrics collector lock poisoned")
        .persist()
    {
        eprintln!("fleetr agent: metrics snapshot persist on shutdown failed: {e}");
    }
    let mut stopped = 0;
    for container in rt.list() {
        match rt.stop(&container.key) {
            Ok(()) => stopped += 1,
            Err(e) => eprintln!(
                "fleetr agent: shutdown stop of {:?} failed: {e:?}",
                container.key
            ),
        }
    }
    stopped
}

/// Resolve when the process is asked to stop: SIGINT everywhere, SIGTERM
/// on Unix (what systemd and container runtimes send). The streams are
/// created once, before the loop, so a signal arriving mid-tick is queued
/// and acted on at the next loop iteration instead of killing the process
/// with the default disposition.
#[cfg(unix)]
async fn stop_signal(
    sigint: &mut tokio::signal::unix::Signal,
    sigterm: &mut tokio::signal::unix::Signal,
) {
    tokio::select! {
        _ = sigint.recv() => {}
        _ = sigterm.recv() => {}
    }
}

/// The probe runner the agent loop uses: always the exec-capable
/// [`ExecProbeRunner`] (fleetr#256). With an executor (the OCI
/// runtime's handle) `Exec` probes run inside the container; without
/// one (the fake runtime, which has no container to enter) they fail
/// explicitly instead of silently succeeding. `Tcp`/`Http` probes
/// behave the same either way.
fn probe_runner(exec: Option<std::sync::Arc<dyn ExecExecutor>>) -> std::sync::Arc<dyn ProbeRunner> {
    match exec {
        Some(exec) => std::sync::Arc::new(ExecProbeRunner::new(exec)),
        None => std::sync::Arc::new(ExecProbeRunner::without_executor()),
    }
}

/// Run the agent until SIGTERM/SIGINT, then shut down gracefully (see
/// [`shutdown`]) and return, so the process exits 0. `exec` is the
/// runtime's Exec probe executor handle, if it has one.
pub async fn run<R: ContainerRuntime>(
    cfg: AgentConfig,
    tls: Tls,
    rt: R,
    exec: Option<std::sync::Arc<dyn ExecExecutor>>,
    now_ms: impl Fn() -> u64,
) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let (mut sigint, mut sigterm) = match (
            signal(SignalKind::interrupt()),
            signal(SignalKind::terminate()),
        ) {
            (Ok(sigint), Ok(sigterm)) => (sigint, sigterm),
            // Without handlers SIGTERM keeps its default disposition and
            // orphans containers; refuse to run that way.
            (Err(e), _) | (_, Err(e)) => {
                eprintln!("fleetr agent: cannot install signal handlers: {e}");
                return;
            }
        };
        run_until(
            cfg,
            tls,
            rt,
            exec,
            now_ms,
            stop_signal(&mut sigint, &mut sigterm),
        )
        .await;
    }
    #[cfg(not(unix))]
    run_until(cfg, tls, rt, exec, now_ms, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await;
}

/// The address to register in the Node's `status.logAddress` for a log
/// listener bound at `bound`, or why nothing may be registered.
///
/// An unspecified bind address (`0.0.0.0` / `[::]`, the natural bind-all
/// choice) is not dialable: an API server on another host dialing it reaches
/// itself, so `ctl logs` would fail even though the agent is up. Refusing to
/// register makes `ctl logs` report the missing address instead, and the
/// returned warning tells the operator to set `--log-addr` to a routable
/// address. The listener itself keeps serving; only registration is refused.
fn registered_log_address(bound: SocketAddr) -> Result<String, String> {
    if bound.ip().is_unspecified() {
        Err(format!(
            "--log-addr {bound} is unspecified and cannot be dialed from the \
             API servers; not registering it in status.logAddress, so ctl \
             logs will not work -- set --log-addr to a routable address"
        ))
    } else {
        Ok(bound.to_string())
    }
}

/// Sync the NAT egress table through the runtime (fleetr#157): the
/// cluster Pod/Service CIDRs and the `--no-nat-egress` flag, which
/// only flips `nat_enabled` -- the sync itself is never skipped, so
/// turning NAT off replaces a masquerading table with the scoped
/// accept-plus-drop one instead of leaving it installed. Whole-table
/// replace in the runtime makes a steady-state tick a no-op.
fn sync_nat_egress<R: ContainerRuntime>(cfg: &AgentConfig, rt: &mut R) -> Result<(), String> {
    let pod_cidr = parse_cidr(&cfg.pod_cidr).ok_or_else(|| {
        format!(
            "--pod-cidr {:?} does not parse; NAT egress not synced",
            cfg.pod_cidr
        )
    })?;
    let service_cidr = parse_cidr(&cfg.service_cidr).ok_or_else(|| {
        format!(
            "--service-cidr {:?} does not parse; NAT egress not synced",
            cfg.service_cidr
        )
    })?;
    rt.sync_nat_egress(pod_cidr, service_cidr, cfg.nat_egress)
        .map_err(|e| format!("syncing NAT egress failed: {e:?}"))
}

/// Parse `"10.244.0.0/16"` into `(network, prefix_len)`; host bits masked.
fn parse_cidr(cidr: &str) -> Option<(Ipv4Addr, u8)> {
    let (addr, prefix) = cidr.split_once('/')?;
    let addr: Ipv4Addr = addr.parse().ok()?;
    let prefix: u8 = prefix.parse().ok()?;
    if prefix > 32 {
        return None;
    }
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    Some((Ipv4Addr::from(u32::from(addr) & mask), prefix))
}

fn cidr_contains(cidr: (Ipv4Addr, u8), ip: Ipv4Addr) -> bool {
    let mask = if cidr.1 == 0 {
        0
    } else {
        u32::MAX << (32 - cidr.1)
    };
    u32::from(ip) & mask == u32::from(cidr.0)
}

/// The address to register in `status.address`, or why nothing may be
/// registered (docs/cross-node-networking.md): never unspecified or
/// loopback, must be assigned to a host interface, and must lie outside
/// the Pod and Service CIDRs -- a wrong next hop black-holes this
/// Node's slice cluster-wide, worse than no route.
fn registered_node_address(
    candidate: Option<Ipv4Addr>,
    assigned: &[(Ipv4Addr, u8)],
    pod_cidr: &str,
    service_cidr: &str,
) -> Result<Option<String>, String> {
    let Some(addr) = candidate else {
        return Err(
            "no node address: --node-address unset and none derivable from the              route to the first API server; not registering status.address, so              this Node's Pods are unreachable cross-Node"
                .into(),
        );
    };
    if addr.is_unspecified() || addr.is_loopback() {
        return Err(format!(
            "node address {addr} is unspecified/loopback and cannot be a next hop;              not registering status.address -- set --node-address to the host's              LAN address"
        ));
    }
    if !assigned.iter().any(|(a, _)| *a == addr) {
        return Err(format!(
            "node address {addr} is not assigned to any host interface;              not registering status.address"
        ));
    }
    for (name, cidr) in [("Pod", pod_cidr), ("Service", service_cidr)] {
        if let Some(net) = parse_cidr(cidr) {
            if cidr_contains(net, addr) {
                return Err(format!(
                    "node address {addr} lies inside the {name} CIDR {cidr};                      not registering status.address"
                ));
            }
        }
    }
    Ok(Some(addr.to_string()))
}

/// Local address of the route to the first API server (a UDP `connect`
/// sends nothing; it only makes the kernel pick a source address).
fn derived_node_address(cfg: &AgentConfig) -> Option<Ipv4Addr> {
    let (server, _) = cfg.servers.first()?;
    let sock = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    sock.connect(server).ok()?;
    match sock.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(ip) => Some(ip),
        std::net::IpAddr::V6(_) => None,
    }
}

/// Desired cross-Node routes from the Node list (docs/
/// cross-node-networking.md): one `slice -> host address` per other
/// Node with both `status.podCidr` and `status.address`. Pure. Returns
/// `(desired, keep, warnings)`: a slice claimed by two Nodes goes in
/// `keep` (no route installed, existing one not withdrawn) rather than
/// flapping the next hop; a Node missing either field contributes a
/// warning naming what is missing.
#[allow(clippy::type_complexity)]
fn desired_node_routes(
    nodes: &[Node],
    own: &str,
) -> (
    BTreeMap<(Ipv4Addr, u8), Ipv4Addr>,
    BTreeSet<(Ipv4Addr, u8)>,
    Vec<String>,
) {
    let mut desired = BTreeMap::new();
    let mut keep = BTreeSet::new();
    let mut warnings = Vec::new();
    for node in nodes {
        if node.metadata.name == own {
            continue;
        }
        let (Some(cidr), Some(address)) = (&node.status.pod_cidr, &node.status.address) else {
            let missing = match (&node.status.pod_cidr, &node.status.address) {
                (None, None) => "status.podCidr and status.address",
                (None, Some(_)) => "status.podCidr",
                _ => "status.address",
            };
            warnings.push(format!(
                "Node {} has no {missing}; its Pods are unreachable cross-Node",
                node.metadata.name
            ));
            continue;
        };
        let (Some(slice), Ok(gateway)) = (parse_cidr(cidr), address.parse::<Ipv4Addr>()) else {
            warnings.push(format!(
                "Node {} has unparsable status.podCidr {cidr:?} or status.address {address:?};                  no route installed",
                node.metadata.name
            ));
            continue;
        };
        if keep.contains(&slice) {
            continue;
        }
        if desired.insert(slice, gateway).is_some() {
            desired.remove(&slice);
            keep.insert(slice);
            warnings.push(format!(
                "Pod slice {}/{} is claimed by two Nodes; installing no route for it                  and keeping any existing one",
                slice.0, slice.1
            ));
        }
    }
    (desired, keep, warnings)
}

/// Run the agent until `stop` resolves, then shut down gracefully (see
/// [`shutdown`]) and return. This is [`run`] without the process signal
/// handlers, for an agent embedded in another process (`fleetr dev
/// --with-agent`), whose owner decides when to stop it; a signal handler
/// installed here would also fire for the owner's own shutdown.
pub async fn run_until<R: ContainerRuntime>(
    cfg: AgentConfig,
    tls: Tls,
    mut rt: R,
    exec: Option<std::sync::Arc<dyn ExecExecutor>>,
    now_ms: impl Fn() -> u64,
    stop: impl std::future::Future<Output = ()>,
) {
    tokio::pin!(stop);
    let mut state = SyncState::new(
        BackoffConfig::default(),
        ProbeConfig::default(),
        PodLogs::new(cfg.log_dir.clone(), LOG_CAPS),
        LogStore::new(cfg.log_dir.clone()),
        cfg.log_dir.join(POD_CERT_DIR),
    );
    state.capacity = cfg.capacity;
    // Restore the metrics snapshot from the log directory's store
    // area (fleetr#265) before the log listener shares the collector:
    // `ctl top` history survives the restart, marked stale by its
    // original timestamps until fresh collections land. A missing or
    // corrupt snapshot starts empty and logs why, never blocks.
    state.metrics = std::sync::Arc::new(std::sync::Mutex::new(MetricsCollector::restore_from(
        crate::metrics::snapshot_path(&cfg.log_dir),
    )));
    // Restore completed-step migration dedupe (fleetr#291) before
    // the loop -- hence before any migration command handling -- so
    // a re-delivered completed step dedupes after a restart instead
    // of re-executing. A missing file is a fresh start; a corrupt
    // one logs inside `open` and starts empty, never blocks.
    let mut migration = AgentMigrationExecutor::open(&cfg.log_dir);
    // One indicator tracker for Ingress + Service proxy recording
    // and the log listener's snapshot fetch (fleetr#236, fleetr#245).
    let indicators = std::sync::Arc::new(IndicatorTracker::new());
    // The Pod log listener: bind first so the registered address is the bound
    // one (port 0 is ephemeral). A bind failure is not fatal to the agent --
    // Pods still run -- but `ctl logs` then reports no registered address.
    let (log_task, log_address) = match tokio::net::TcpListener::bind(cfg.log_addr).await {
        Ok(listener) => {
            let bound = listener.local_addr().ok();
            let task = tokio::spawn(crate::logs::serve(
                listener,
                tls.server.clone(),
                cfg.log_dir.clone(),
                cfg.node.clone(),
                state.metrics.clone(),
                indicators.clone(),
            ));
            let registered = bound.and_then(|a| match registered_log_address(a) {
                Ok(addr) => Some(addr),
                Err(warning) => {
                    eprintln!("fleetr agent: WARNING: {warning}");
                    None
                }
            });
            (Some(task), registered)
        }
        Err(e) => {
            eprintln!(
                "fleetr agent: cannot bind the Pod log listener on {}: {e}; ctl logs will not work",
                cfg.log_addr
            );
            (None, None)
        }
    };
    // Cluster log shipping (fleetr#293): its own task, bounded per
    // pass, so a slow or dead aggregator never blocks the tick that
    // pumps container output. The node store's retention is the
    // backpressure while shipping falls behind.
    let ship_task = if cfg.log_aggregators.is_empty() {
        None
    } else {
        let (log_dir, endpoints, client_tls, tick) = (
            cfg.log_dir.clone(),
            cfg.log_aggregators.clone(),
            tls.client.clone(),
            cfg.tick,
        );
        Some(tokio::spawn(async move {
            let mut every = tokio::time::interval(tick);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let report =
                    crate::log_aggregator::ship_once(&log_dir, &endpoints, &client_tls, 4).await;
                for e in &report.errors {
                    eprintln!("fleetr agent: log aggregator shipping failed: {e}");
                }
            }
        }))
    };
    let clients: Vec<Client> = cfg
        .servers
        .iter()
        .filter_map(|(addr, name)| {
            Client::new(*addr, name, tls.client.clone())
                .map_err(|e| eprintln!("fleetr agent: ignoring server {addr}: {e:?}"))
                .ok()
        })
        .collect();
    let servers = Servers(clients.clone());
    let mut lease = LeaseRenewer::new(cfg.lease_ttl.as_millis() as u64);
    let runner = probe_runner(exec);
    let mut network = NetworkState::default();
    // One activity tracker for proxy + Ingress (fleetr#141); the
    // indicator tracker is shared by proxy, Ingress and the log
    // listener (fleetr#245).
    let activity = std::sync::Arc::new(ActivityTracker::new());
    let mut proxy = ServiceProxy::with_shared(activity.clone(), indicators.clone());
    // Fake runtime: no bridge, so no cluster-IP binds (fleetr#287).
    proxy.set_bind_listeners(cfg.bridge_addresses);
    let mut dns = ClusterDns::new();
    // Node conditions (disk error, memory pressure) for
    // evacuation risk scoring (fleetr-agent#27), published into
    // the Node status on the tick alongside the activity report.
    let mut conditions =
        ConditionPublisher::new(ProcHostSampler::new(), ConditionConfig::default());
    // Ingress TLS certificates load at startup and rotate on the tick
    // when their PEM files change (fleetr#136). The CLI validates them
    // before starting (a typo is a startup error there); a load failure
    // here -- a file removed since -- logs and serves plain HTTP only,
    // because Pods must keep running.
    let ingress_tls = if cfg.ingress_tls_port == 0 || cfg.ingress_tls_certs.is_empty() {
        None
    } else {
        match TlsListener::load(
            std::net::SocketAddr::from(([0, 0, 0, 0], cfg.ingress_tls_port)),
            &cfg.ingress_tls_certs,
        ) {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("fleetr agent: {e}; Ingress TLS disabled on this Node");
                None
            }
        }
    };
    let mut ingress = IngressController::with_shared(
        (cfg.ingress_port != 0)
            .then(|| std::net::SocketAddr::from(([0, 0, 0, 0], cfg.ingress_port))),
        ingress_tls,
        activity.clone(),
        indicators.clone(),
    );
    let mut every = tokio::time::interval(cfg.tick);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut was_fenced = false;
    loop {
        tokio::select! {
            _ = every.tick() => {}
            // A connection held for an asleep backend's wake-up:
            // publish the activity report (the wake signal) now,
            // not at the next tick (fleetr#142). While fenced or
            // unaddressed nothing is published, as on the tick;
            // the held connection times out visibly instead of
            // waking from a partitioned Node.
            _ = activity.wake_notify().notified() => {
                if !lease.fenced(now_ms()) && network.network_ready() {
                    let node = servers
                        .try_each(|c| {
                            let name = cfg.node.clone();
                            async move { c.get::<Node>(&name, At::Latest).await }
                        })
                        .await
                        .ok();
                    publish_node_reports(&servers, node, &mut proxy, None, now_ms()).await;
                }
                continue;
            }
            _ = &mut stop => {
                if let Some(task) = &log_task {
                    task.abort();
                }
                if let Some(task) = &ship_task {
                    task.abort();
                }
                proxy.clear();
                dns.clear();
                ingress.clear();
                eprintln!("fleetr agent: stop signal; stopping containers");
                // Final dedupe save retry (fleetr#291): completions
                // already persisted as they happened, so this only
                // lands a save that was failing.
                migration.persist();
                let stopped = shutdown(&mut rt, &mut state);
                eprintln!("fleetr agent: stopped {stopped} container(s); exiting");
                return;
            }
        }
        if lease.due(now_ms()) {
            // Stamp the renewal with the time the attempt began, not when the response
            // arrived (see fleetr_agent::lease module docs). The Lease write
            // counts on its own: a Node-write or ensure failure after it
            // landed must not fence this agent (see RenewOutcome).
            let started = now_ms();
            let outcome = renew(
                &servers,
                &cfg,
                log_address.as_deref(),
                started,
                &mut rt,
                &mut network,
            )
            .await;
            if outcome.lease_renewed {
                lease.renewed(started);
            }
            if let Some(e) = outcome.error {
                eprintln!("fleetr agent: lease renewal failed: {e:?}");
            }
        }
        // Re-ensure the bridge for the cached slice and re-check live
        // containers against it before planning any start this tick.
        // Idempotent, so the renewal tick ensuring twice is harmless.
        network.refresh(&mut rt);
        if network.mismatch.is_some() && !network.mismatch_ready_cleared {
            match clear_ready(&servers, &cfg, log_address.as_deref()).await {
                Ok(()) => network.mismatch_ready_cleared = true,
                Err(e) => {
                    eprintln!("fleetr agent: clearing ready on slice mismatch failed: {e:?}")
                }
            }
        }
        let now = now_ms();
        let fenced = lease.fenced(now);
        if fenced != was_fenced {
            if fenced {
                eprintln!("fleetr agent: lease fenced; stopping containers and starting none");
            } else {
                eprintln!("fleetr agent: lease renewed; resuming normal sync");
            }
            was_fenced = fenced;
        }
        if let Err(e) = sync_once(
            &cfg,
            &clients,
            &mut rt,
            &mut state,
            &runner,
            &lease,
            network.network_ready(),
            &mut proxy,
            &mut dns,
            dns_listen_addr(&cfg, &network),
            &mut ingress,
            &mut conditions,
            now,
        )
        .await
        {
            eprintln!("fleetr agent: sync failed: {e:?}");
        }
        // Tick the migration executor (fleetr#291): a drain deadline
        // completing here persists its dedupe before this returns,
        // and a previously failed dedupe save retries. No lease
        // proof is claimed: `lease.fenced` says renewals stopped,
        // not that a specific writer is provably stopped, and
        // claiming proof from it could report `SourceFenced`
        // falsely once commands flow. The outcome is dropped until
        // a command transport exists to report events through; a
        // completed step's event is re-reported on duplicate
        // re-delivery, which the persisted dedupe makes safe.
        let _ = migration.tick(now, fleetr_agent::LeaseProof::default());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_agent::sync::fake::FakeRuntime;
    use fleetr_agent::{ContainerKey, ContainerState};
    use fleetr_api::types::{Container, PodPhase, PodSpec, PodStatus, Probe, RestartPolicy};
    use std::collections::VecDeque;
    use std::sync::Arc;

    const NODE: &str = "n1";

    /// Probe results scripted in order; `default` after the script ends.
    /// Shared interior: probes run on worker threads (fleetr-agent#33), so
    /// every clone draws from the same scripted sequence.
    #[derive(Clone)]
    struct Script {
        inner: Arc<std::sync::Mutex<(VecDeque<bool>, bool)>>,
    }

    impl Script {
        fn new(results: VecDeque<bool>, default: bool) -> Self {
            Script {
                inner: Arc::new(std::sync::Mutex::new((results, default))),
            }
        }

        fn arc(&self) -> Arc<dyn ProbeRunner> {
            Arc::new(self.clone())
        }
    }

    impl ProbeRunner for Script {
        fn run(
            &self,
            _: &ContainerKey,
            _: std::net::IpAddr,
            _: &Probe,
            _: u64,
        ) -> fleetr_agent::ProbeResult {
            let mut inner = self.inner.lock().unwrap();
            if inner.0.pop_front().unwrap_or(inner.1) {
                Ok(())
            } else {
                Err("scripted failure".into())
            }
        }
    }

    /// fleetr#256: the runner the agent loop constructs is the
    /// exec-capable one -- with an executor an Exec probe runs
    /// through it, without one it fails explicitly (never silently
    /// succeeds, and never via a plain net-only runner).
    #[test]
    fn probe_runner_is_exec_capable() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = seen.clone();
        let exec: Arc<dyn ExecExecutor> = Arc::new(
            move |key: &ContainerKey, command: &[String], timeout_ms: u64| {
                recorded
                    .lock()
                    .unwrap()
                    .push((key.clone(), command.to_vec(), timeout_ms));
                Ok(0)
            },
        );
        let key = ContainerKey {
            pod: "web-0".into(),
            uid: "Pod/web-0@7".into(),
            container: "main".into(),
        };
        let probe = Probe::Exec {
            command: vec!["/bin/check".into()],
            period_ms: None,
            timeout_ms: None,
            success_threshold: None,
            failure_threshold: None,
        };
        let host: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        assert_eq!(
            probe_runner(Some(exec)).run(&key, host, &probe, 250),
            Ok(())
        );
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            [(key.clone(), vec!["/bin/check".to_string()], 250)]
        );
        let err = probe_runner(None).run(&key, host, &probe, 250).unwrap_err();
        assert!(err.contains("no exec executor"), "{err}");
    }

    fn pod(name: &str, node: Option<&str>) -> Pod {
        Pod {
            metadata: ObjectMeta {
                name: name.into(),
                resource_version: 3,
                ..Default::default()
            },
            spec: PodSpec {
                containers: vec![Container {
                    name: "c".into(),
                    image: "img".into(),
                    readiness: Some(Probe::Tcp {
                        port: 80,
                        period_ms: None,
                        timeout_ms: None,
                        success_threshold: None,
                        failure_threshold: None,
                    }),
                    ..Default::default()
                }],
                node_name: node.map(String::from),
                ..Default::default()
            },
            status: PodStatus::default(),
        }
    }

    /// Conditions publisher sampling a scripted meminfo file
    /// (fleetr-agent#27): `available_kib` of 1000 kB total, so
    /// 500 is healthy and 50 is 95% used (pressured). The latch
    /// and clear windows are 0 so one tick latches/clears.
    fn conditions_publisher(name: &str, available_kib: u64) -> ConditionPublisher<ProcHostSampler> {
        let dir = log_root(name);
        std::fs::create_dir_all(&dir).unwrap();
        let meminfo = dir.join("meminfo");
        std::fs::write(
            &meminfo,
            format!("MemTotal: 1000 kB\nMemAvailable: {available_kib} kB\n"),
        )
        .unwrap();
        ConditionPublisher::new(
            ProcHostSampler::with_meminfo_path(meminfo),
            ConditionConfig {
                memory_pressure_permille: 900,
                memory_latch_ms: 0,
                clear_window_ms: 0,
                ..Default::default()
            },
        )
    }

    /// A fresh, empty log root unique to this call.
    fn log_root(name: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let d = std::env::temp_dir().join(format!(
            "fleetr-agent-logs-{}-{name}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    fn state() -> SyncState {
        state_with_logs(log_root("state"), LOG_CAPS)
    }

    fn state_with_logs(root: PathBuf, caps: Caps) -> SyncState {
        SyncState::new(
            BackoffConfig {
                base_ms: 1_000,
                cap_ms: 1_000,
                stable_ms: 600_000,
            },
            ProbeConfig {
                period_ms: 100,
                timeout_ms: 50,
                max_restarts: 1,
                ..ProbeConfig::default()
            },
            PodLogs::new(root.clone(), caps),
            LogStore::new(root.clone()),
            root.join(POD_CERT_DIR),
        )
    }

    /// Run `decide` and apply its status writes to `pods`, like the API round trip does.
    fn pass(
        pods: &mut [Pod],
        rt: &mut FakeRuntime,
        st: &mut SyncState,
        r: &Script,
        now: u64,
    ) -> Vec<Pod> {
        // The fake runtime allocates Pod IPs from the ensured slice, like
        // the real one; ensure it the way run_until does each tick.
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        // Probes run on worker threads and land on a later tick
        // (fleetr-agent#33). Wait for the previous pass's workers so this
        // pass deterministically collects their results; probes dispatched
        // by this pass land on the next one.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while st.probes.probes_running() > 0 {
            assert!(std::time::Instant::now() < deadline, "probe worker stuck");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let writes = decide(NODE, pods, rt, st, &r.arc(), true, now);
        for w in &writes {
            let p = pods.iter_mut().find(|p| p.metadata.name == w.metadata.name);
            p.unwrap().status = w.status.clone();
        }
        writes
    }

    fn key() -> ContainerKey {
        ContainerKey {
            pod: "a".into(),
            uid: String::new(),
            container: "c".into(),
        }
    }

    #[test]
    fn running_pod_metrics_are_collected_into_the_store() {
        // fleetr#146 acceptance: a running Pod produces queryable
        // CPU/memory series through the agent tick.
        use fleetr_agent::ContainerStats;
        use fleetr_metrics::SeriesKey;
        let mut pods = vec![pod("web-0", Some(NODE))];
        pods[0].metadata.labels.insert("app".into(), "web".into());
        let mut rt = FakeRuntime::default();
        let mut st = state();
        st.capacity = Resources {
            cpu_millis: 2_000,
            memory_bytes: 4_000_000,
        };
        let r = Script::new(VecDeque::new(), true);
        let key = ContainerKey {
            pod: "web-0".into(),
            uid: String::new(),
            container: "c".into(),
        };
        rt.set_stats(
            &key,
            ContainerStats {
                cpu_usage_usec: Some(1_000_000),
                memory_bytes: Some(1_024),
            },
        );
        pass(&mut pods, &mut rt, &mut st, &r, 1_000);
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        rt.set_stats(
            &key,
            ContainerStats {
                cpu_usage_usec: Some(2_500_000),
                memory_bytes: Some(2_048),
            },
        );
        // Inside the 15 s interval: gated, no second point yet.
        pass(&mut pods, &mut rt, &mut st, &r, 2_000);
        pass(&mut pods, &mut rt, &mut st, &r, 16_000);
        let labels = |name: &str| {
            SeriesKey::new(
                name,
                vec![
                    ("pod".into(), "web-0".into()),
                    ("container".into(), "c".into()),
                    ("node".into(), NODE.into()),
                    ("deployment".into(), "web".into()),
                ],
            )
            .unwrap()
        };
        let metrics = st.metrics.lock().unwrap();
        let store = metrics.store();
        // 1.5 CPU-seconds over the 15 s between collections.
        let rate = store
            .rate(&labels("pod_cpu_seconds_total"), 0, 20_000)
            .expect("cpu series queryable");
        assert!((rate - 0.1).abs() < 1e-9, "rate {rate}");
        assert_eq!(
            store.gauge_mean(&labels("pod_memory_bytes"), 0, 20_000),
            Some(1_536.0)
        );
        assert_eq!(metrics.rejected_total(), 0);
    }

    #[test]
    fn unspecified_log_addr_is_not_registered() {
        // Bind-all is not dialable from another host: registering it would
        // send the API servers to themselves. The refusal must name the
        // flag and the fix so the operator can act on the warning.
        for bound in ["0.0.0.0:7443", "[::]:7443"] {
            let warning = registered_log_address(bound.parse().unwrap())
                .expect_err("unspecified address must not be registered");
            assert!(
                warning.contains("--log-addr") && warning.contains("routable"),
                "warning names the problem and the fix: {warning}"
            );
            assert!(
                warning.contains(bound),
                "warning names the offending address: {warning}"
            );
        }
        // Specific addresses register verbatim, loopback included (the
        // single-host and dev deployments rely on it).
        for bound in ["127.0.0.1:7443", "192.168.1.10:7443", "[::1]:7443"] {
            assert_eq!(
                registered_log_address(bound.parse().unwrap()).unwrap(),
                bound
            );
        }
    }

    #[test]
    fn desired_node_routes_join_leave_missing_and_duplicate() {
        let node = |name: &str, cidr: Option<&str>, addr: Option<&str>| Node {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            status: NodeStatus {
                pod_cidr: cidr.map(String::from),
                address: addr.map(String::from),
                ..Default::default()
            },
            ..Default::default()
        };
        let nodes = vec![
            node("n1", Some("10.244.0.0/24"), Some("192.168.1.10")), // own: excluded
            node("n2", Some("10.244.1.0/24"), Some("192.168.1.11")),
            node("n3", Some("10.244.2.0/24"), None), // missing address
            node("n4", None, Some("192.168.1.13")),  // missing slice
        ];
        let (desired, keep, warnings) = desired_node_routes(&nodes, "n1");
        assert_eq!(
            desired,
            BTreeMap::from([(
                ("10.244.1.0".parse().unwrap(), 24),
                "192.168.1.11".parse().unwrap()
            )])
        );
        assert!(keep.is_empty());
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(warnings[0].contains("n3") && warnings[0].contains("status.address"));
        assert!(warnings[1].contains("n4") && warnings[1].contains("status.podCidr"));
        // Duplicate slice: no route, slice kept (existing route survives),
        // never flapping between the two claimants.
        let nodes = vec![
            node("n2", Some("10.244.1.0/24"), Some("192.168.1.11")),
            node("n3", Some("10.244.1.0/24"), Some("192.168.1.12")),
        ];
        let (desired, keep, warnings) = desired_node_routes(&nodes, "n1");
        assert!(desired.is_empty(), "{desired:?}");
        assert_eq!(keep, BTreeSet::from([("10.244.1.0".parse().unwrap(), 24)]));
        assert!(warnings[0].contains("claimed by two Nodes"), "{warnings:?}");
    }

    #[test]
    fn node_address_registration_refuses_unusable_addresses() {
        let assigned = vec![
            ("192.168.1.10".parse().unwrap(), 24),
            ("10.244.0.1".parse().unwrap(), 24),
        ];
        let ok = registered_node_address(
            Some("192.168.1.10".parse().unwrap()),
            &assigned,
            DEFAULT_POD_CIDR,
            DEFAULT_SERVICE_CIDR,
        );
        assert_eq!(ok.unwrap().as_deref(), Some("192.168.1.10"));
        for (candidate, why) in [
            (None, "no node address"),
            (Some("127.0.0.1".parse().unwrap()), "loopback"),
            (Some("0.0.0.0".parse().unwrap()), "unspecified"),
            (Some("192.168.1.99".parse().unwrap()), "not assigned"),
            (Some("10.244.0.1".parse().unwrap()), "inside the Pod CIDR"),
        ] {
            let err = registered_node_address(
                candidate,
                &assigned,
                DEFAULT_POD_CIDR,
                DEFAULT_SERVICE_CIDR,
            )
            .unwrap_err();
            assert!(err.contains(why), "{candidate:?}: {err}");
        }
    }

    #[test]
    fn shutdown_drains_output_and_stops_every_container() {
        let mut pods = vec![pod("a", Some(NODE)), pod("b", Some(NODE))];
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        assert_eq!(rt.list().len(), 2);
        rt.emit(&key(), b"final words\n");

        // SIGTERM policy: no container is left running (orphaned), and
        // output written since the last tick is drained before the stop.
        assert_eq!(shutdown(&mut rt, &mut st), 2);
        assert!(rt.list().is_empty(), "shutdown must stop every container");
        assert_eq!(
            st.logs.read(&key(), 0).unwrap(),
            vec![(0, b"started img\nfinal words\n".to_vec())]
        );
        // Idempotent: a second signal during shutdown stops nothing more.
        assert_eq!(shutdown(&mut rt, &mut st), 0);
    }

    /// Clean shutdown flushes the metrics snapshot (fleetr#265):
    /// even with the cadence copy removed, shutdown rewrites it, and
    /// a collector restored from it answers top for the Pod that was
    /// running -- history survives the restart.
    #[test]
    fn shutdown_persists_the_metrics_snapshot() {
        let root = log_root("metrics-shutdown");
        let mut pods = vec![pod("a", Some(NODE))];
        let mut rt = FakeRuntime::default();
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let snapshot = crate::metrics::snapshot_path(&root);
        st.metrics = std::sync::Arc::new(std::sync::Mutex::new(
            crate::metrics::MetricsCollector::restore_from(snapshot.clone()),
        ));
        let r = Script::new(VecDeque::new(), true);
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        pass(&mut pods, &mut rt, &mut st, &r, 15_000);
        // Remove the cadence-written copy so only the shutdown flush
        // can recreate it.
        std::fs::remove_file(&snapshot).unwrap();
        assert_eq!(shutdown(&mut rt, &mut st), 1);
        let restored = crate::metrics::MetricsCollector::restore_from(snapshot);
        let report = restored.top(NODE, 15_000, 60_000);
        assert_eq!(report.pods.len(), 1, "{report:?}");
        assert_eq!(report.pods[0].pod, "a");
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A local disk failure in the tick (here the metrics snapshot
    /// persist, aimed under a regular file so it cannot succeed)
    /// is noted and reaches the published conditions report as
    /// `disk_error_since_ms` (fleetr#273).
    #[test]
    fn disk_failure_in_tick_reaches_conditions_report() {
        let root = log_root("disk-error-note");
        std::fs::create_dir_all(&root).unwrap();
        let blocker = root.join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let mut pods = vec![pod("a", Some(NODE))];
        let mut rt = FakeRuntime::default();
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        st.metrics = std::sync::Arc::new(std::sync::Mutex::new(
            crate::metrics::MetricsCollector::restore_from(blocker.join("snapshot")),
        ));
        let r = Script::new(VecDeque::new(), true);
        pass(&mut pods, &mut rt, &mut st, &r, 7_000);
        assert_eq!(st.pending_disk_error_ms, Some(7_000));
        // Earliest pending time wins, like the sampler itself.
        st.note_disk_error(9_000);
        assert_eq!(st.pending_disk_error_ms, Some(7_000));
        let mut conditions = conditions_publisher("disk-error-note", 500);
        note_pending_disk_error(&mut st, &mut conditions);
        assert_eq!(st.pending_disk_error_ms, None);
        let report = conditions.tick(7_000).expect("conditions report due");
        assert_eq!(report.disk_error_since_ms, Some(7_000));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A log shipping/store failure in the tick notes a disk
    /// error that reaches the published conditions report
    /// (fleetr#273): the store root is a regular file, so shipping
    /// the seeded source record cannot create its directory.
    #[test]
    fn ship_failure_in_tick_reaches_conditions_report() {
        let root = log_root("ship-disk-error");
        let source = root.join("a").join("c");
        let mut writer = fleetr_agent::SegmentWriter::open(&source, LOG_CAPS).unwrap();
        writer.append(b"hello\n").unwrap();
        writer.sync().unwrap();
        drop(writer);
        std::fs::write(root.join(STORE_DIR), b"not a directory").unwrap();
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let pods = vec![pod("a", Some(NODE))];
        ship_logs(&mut st, &pods, 7_000);
        assert_eq!(st.pending_disk_error_ms, Some(7_000));
        let mut conditions = conditions_publisher("ship-disk-error", 500);
        note_pending_disk_error(&mut st, &mut conditions);
        let report = conditions.tick(7_000).expect("conditions report due");
        assert_eq!(report.disk_error_since_ms, Some(7_000));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A container vanishing between listing and draining
    /// (`Runtime(NotFound)` from `take_output`) is not a disk
    /// failure and must not latch `disk_error_since_ms`
    /// (fleetr#273 review). The classification of every other
    /// variant is pinned alongside.
    #[test]
    fn pump_not_found_does_not_note_disk_error() {
        /// Lists a container, then reports it gone on drain, like
        /// the OCI runtime when the log path has vanished.
        #[derive(Default)]
        struct VanishedRuntime {
            inner: FakeRuntime,
        }
        impl ContainerRuntime for VanishedRuntime {
            fn start(
                &mut self,
                key: &ContainerKey,
                spec: &Container,
                host_network: bool,
            ) -> Result<(), RuntimeError> {
                self.inner.start(key, spec, host_network)
            }
            fn ensure_network(&mut self, network: Option<&PodNetwork>) -> Result<(), RuntimeError> {
                self.inner.ensure_network(network)
            }
            fn stop(&mut self, key: &ContainerKey) -> Result<(), RuntimeError> {
                self.inner.stop(key)
            }
            fn list(&self) -> Vec<RunningContainer> {
                self.inner.list()
            }
            fn take_output(&mut self, key: &ContainerKey) -> Result<Vec<u8>, RuntimeError> {
                Err(RuntimeError::NotFound(key.clone()))
            }
        }
        let root = log_root("pump-not-found");
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let mut rt = VanishedRuntime::default();
        let spec = pod("a", Some(NODE)).spec.containers[0].clone();
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        rt.start(&key(), &spec, false).unwrap();
        pump_logs(&mut st, &mut rt, 7_000);
        assert_eq!(st.pending_disk_error_ms, None);
        // The rest of the classification, variant by variant.
        assert!(log_error_is_disk_failure(&LogError::Io(
            std::io::Error::from(std::io::ErrorKind::Other)
        )));
        assert!(log_error_is_disk_failure(&LogError::Corrupt {
            segment: root.join("seg"),
            pos: 0,
        }));
        assert!(log_error_is_disk_failure(&LogError::Gap {
            expected: 1,
            found: 2,
        }));
        assert!(log_error_is_disk_failure(&LogError::Runtime(
            RuntimeError::Other("log file io".into())
        )));
        assert!(!log_error_is_disk_failure(&LogError::BadName(
            "../evil".into()
        )));
        assert!(!log_error_is_disk_failure(&LogError::Runtime(
            RuntimeError::NotFound(key())
        )));
        assert!(!log_error_is_disk_failure(&LogError::Runtime(
            RuntimeError::AlreadyExists(key())
        )));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A non-disk failure -- publishing Node reports to an
    /// unreachable API server -- must not note a disk error
    /// (fleetr#273): lease/publish failures are network failures.
    #[test]
    fn publish_failure_does_not_note_disk_error() {
        use std::time::SystemTime;
        let ca =
            fleetr_pki::Ca::generate("fleetr-ca", SystemTime::now(), Duration::from_secs(3600))
                .unwrap();
        let agent_leaf = ca
            .issue("agent-a", SystemTime::now(), Duration::from_secs(3600))
            .unwrap();
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());
        // Port 1 on loopback: nothing listens, the publish fails.
        let servers = Servers(vec![Client::new(
            "127.0.0.1:1".parse().unwrap(),
            "node-1",
            agent_tls,
        )
        .unwrap()]);
        let node = Node {
            metadata: ObjectMeta {
                name: "agent-a".into(),
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: Resources::default(),
                unschedulable: false,
            },
            status: NodeStatus::default(),
        };
        let mut proxy = ServiceProxy::new();
        let mut conditions = conditions_publisher("publish-failure", 500);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(publish_node_reports(
            &servers,
            Some(node),
            &mut proxy,
            Some(&mut conditions),
            7_000,
        ));
        assert_eq!(conditions.conditions().disk_error, None);
    }

    #[test]
    fn readiness_gates_ready_and_a_spent_restart_budget_fails_the_pod() {
        let mut pods = vec![
            pod("a", Some(NODE)),
            pod("other", Some("n2")),
            pod("u", None),
        ];
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new([false, true].into(), true);

        // Pass 1 starts the container; nothing is Running yet, so no status change.
        assert!(pass(&mut pods, &mut rt, &mut st, &r, 0).is_empty());
        assert_eq!(rt.list().len(), 1);
        // The readiness probe is dispatched and fails: Running but not
        // ready (the old shortcut said ready). Probe results land on a
        // later pass (fleetr-agent#33), so readiness flips one pass after
        // the dispatch that earned it.
        let w = pass(&mut pods, &mut rt, &mut st, &r, 100);
        assert_eq!(w.len(), 1);
        assert_eq!(w[0].metadata.name, "a");
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: false,
                container_statuses: Vec::new(),
                pod_ip: Some("10.244.0.2".into()),
            }
        );
        // The failure lands and the next probe is dispatched; still not
        // ready, and the unchanged status is not written again.
        assert!(pass(&mut pods, &mut rt, &mut st, &r, 200).is_empty());
        // It passes: ready.
        let w = pass(&mut pods, &mut rt, &mut st, &r, 300);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: true,
                container_statuses: Vec::new(),
                pod_ip: Some("10.244.0.2".into()),
            }
        );
        // Unchanged status is not written again; Pods of other nodes are never touched.
        assert!(pass(&mut pods, &mut rt, &mut st, &r, 350).is_empty());
        assert_eq!(pods[1].status, PodStatus::default());

        // First crash: within budget, restarted after the backoff, not ready meanwhile.
        // No container is running, so no Pod IP is reported until the restart.
        rt.exit(&key(), 1);
        let w = pass(&mut pods, &mut rt, &mut st, &r, 400);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Running,
                ready: false,
                container_statuses: Vec::new(),
                pod_ip: None,
            }
        );
        assert!(pass(&mut pods, &mut rt, &mut st, &r, 1_500).is_empty());
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        // Second crash: budget (1) is spent, the Pod fails and the container is removed.
        rt.exit(&key(), 1);
        let w = pass(&mut pods, &mut rt, &mut st, &r, 1_600);
        assert_eq!(w.len(), 1);
        assert_eq!(
            w[0].status,
            PodStatus {
                phase: PodPhase::Failed,
                ready: false,
                container_statuses: Vec::new(),
                pod_ip: None,
            }
        );
        assert!(rt.list().is_empty(), "Failed Pod's containers are stopped");
        // Stays failed and is never started again, even long after the backoff.
        assert!(pass(&mut pods, &mut rt, &mut st, &r, 100_000).is_empty());
        assert!(rt.list().is_empty());
        assert_eq!(pods[0].status.phase, PodPhase::Failed);
    }

    #[test]
    fn a_lost_failed_write_does_not_resurrect_the_pod() {
        let mut pods = vec![pod("a", Some(NODE))];
        pods[0].spec.containers[0].readiness = None;
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        pass(&mut pods, &mut rt, &mut st, &r, 100);
        rt.exit(&key(), 1);
        pass(&mut pods, &mut rt, &mut st, &r, 200);
        pass(&mut pods, &mut rt, &mut st, &r, 1_300);
        rt.exit(&key(), 1);
        // decide says Failed, but the API write is lost: later lists still say Running.
        let listed = pods.clone();
        let mut tick = listed.clone();
        let w = decide(NODE, &mut tick, &mut rt, &mut st, &r.arc(), true, 1_400);
        assert_eq!(w[0].status.phase, PodPhase::Failed);
        assert!(rt.list().is_empty());
        for t in [1_500u64, 1_600, 5_000, 100_000] {
            let mut tick = listed.clone();
            let w = decide(NODE, &mut tick, &mut rt, &mut st, &r.arc(), true, t);
            assert!(rt.list().is_empty(), "restarted at {t}: {w:?}");
            // The Failed write is re-emitted, exactly once per Pod.
            assert_eq!(w.len(), 1, "at {t}: {w:?}");
            assert_eq!(w[0].status.phase, PodPhase::Failed);
        }
        // Once the API lists it Failed the memory is dropped and nothing is written.
        let mut landed = listed.clone();
        landed[0].status.phase = PodPhase::Failed;
        assert!(decide(NODE, &mut landed, &mut rt, &mut st, &r.arc(), true, 100_100).is_empty());
        assert!(st.terminal.is_empty());
        // A replaced spec is a new Pod: the old decision does not apply and it starts.
        let mut again = listed.clone();
        again[0].spec.containers[0].image = "img2".into();
        st.terminal
            .insert("a".into(), (listed[0].spec.clone(), PodPhase::Failed));
        let w = decide(NODE, &mut again, &mut rt, &mut st, &r.arc(), true, 200_000);
        assert!(w.is_empty(), "{w:?}");
        assert_eq!(rt.list().len(), 1);
    }

    /// fleetr-agent#43: a `Never` Pod that exits 0 is Succeeded, and a
    /// lost Succeeded write does not resurrect it (the decision is
    /// remembered like a Failed one).
    #[test]
    fn a_lost_succeeded_write_does_not_resurrect_the_pod() {
        let mut pods = vec![pod("a", Some(NODE))];
        pods[0].spec.containers[0].readiness = None;
        pods[0].spec.restart_policy = RestartPolicy::Never;
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        pass(&mut pods, &mut rt, &mut st, &r, 100);
        assert_eq!(pods[0].status.phase, PodPhase::Running);
        rt.exit(&key(), 0);
        // decide says Succeeded, but the API write is lost: later lists
        // still say Running.
        let listed = pods.clone();
        let mut tick = listed.clone();
        let w = decide(NODE, &mut tick, &mut rt, &mut st, &r.arc(), true, 200);
        assert_eq!(w.len(), 1);
        assert_eq!(w[0].status.phase, PodPhase::Succeeded);
        assert!(
            rt.list().is_empty(),
            "Succeeded Pod's containers are stopped"
        );
        for t in [300u64, 5_000, 100_000] {
            let mut tick = listed.clone();
            let w = decide(NODE, &mut tick, &mut rt, &mut st, &r.arc(), true, t);
            assert!(rt.list().is_empty(), "restarted at {t}: {w:?}");
            assert_eq!(w.len(), 1, "at {t}: {w:?}");
            assert_eq!(w[0].status.phase, PodPhase::Succeeded);
        }
        // Once the API lists it Succeeded the memory is dropped.
        let mut landed = listed.clone();
        landed[0].status.phase = PodPhase::Succeeded;
        assert!(decide(NODE, &mut landed, &mut rt, &mut st, &r.arc(), true, 100_100).is_empty());
        assert!(st.terminal.is_empty());
    }

    #[test]
    fn a_failing_liveness_probe_restarts_once_then_fails_the_pod() {
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        p.spec.containers[0].liveness = Some(Probe::Tcp {
            port: 80,
            period_ms: None,
            timeout_ms: None,
            success_threshold: None,
            failure_threshold: None,
        });
        let mut pods = vec![p];
        let mut rt = FakeRuntime::default();
        let root = log_root("liveness");
        let mut st = SyncState::new(
            BackoffConfig {
                base_ms: 100,
                cap_ms: 100,
                stable_ms: 600_000,
            },
            ProbeConfig {
                period_ms: 100,
                timeout_ms: 50,
                liveness_failure_threshold: 1,
                max_restarts: 1,
                ..ProbeConfig::default()
            },
            PodLogs::new(root.clone(), LOG_CAPS),
            LogStore::new(root.clone()),
            root.join(POD_CERT_DIR),
        );
        let r = Script::new(VecDeque::new(), false);
        let mut now = 0;
        let mut last = Vec::new();
        let mut max_restarts = 0;
        for _ in 0..40 {
            last = pass(&mut pods, &mut rt, &mut st, &r, now);
            now += 100;
            max_restarts = max_restarts.max(st.restarts.restart_count(&key()));
            if pods[0].status.phase == PodPhase::Failed {
                break;
            }
        }
        assert_eq!(pods[0].status.phase, PodPhase::Failed, "{last:?}");
        assert!(rt.list().is_empty());
        // The one allowed restart happened before the Pod gave up.
        assert_eq!(max_restarts, 1);
    }

    /// A runtime whose containers exit immediately after every start, counting starts.
    #[derive(Default)]
    struct InstantExitRuntime {
        inner: FakeRuntime,
        starts: usize,
    }

    impl ContainerRuntime for InstantExitRuntime {
        fn start(
            &mut self,
            key: &ContainerKey,
            spec: &Container,
            host_network: bool,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.start(key, spec, host_network)?;
            self.starts += 1;
            self.inner.exit(key, 1);
            Ok(())
        }

        fn ensure_network(
            &mut self,
            network: Option<&PodNetwork>,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.ensure_network(network)
        }

        fn stop(&mut self, key: &ContainerKey) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.stop(key)
        }

        fn list(&self) -> Vec<fleetr_agent::RunningContainer> {
            self.inner.list()
        }

        fn take_output(
            &mut self,
            key: &ContainerKey,
        ) -> Result<Vec<u8>, fleetr_agent::sync::RuntimeError> {
            self.inner.take_output(key)
        }
    }

    #[test]
    fn an_instantly_exiting_container_restarts_only_after_the_backoff_delay() {
        // Regression test for fleetr#40: with plain `plan` the container below is
        // restarted on every 200 ms tick; `plan_with_backoff` with the tracker kept
        // in `SyncState` across ticks must withhold the restart until the delay
        // (base 1_000 ms here, capped at 1_000 ms) has elapsed since the exit was
        // observed, then restart it.
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        let mut pods = vec![p];
        let mut rt = InstantExitRuntime::default();
        let root = log_root("backoff");
        let mut st = SyncState::new(
            BackoffConfig {
                base_ms: 1_000,
                cap_ms: 1_000,
                stable_ms: 600_000,
            },
            ProbeConfig {
                max_restarts: 100,
                ..ProbeConfig::default()
            },
            PodLogs::new(root.clone(), LOG_CAPS),
            LogStore::new(root.clone()),
            root.join(POD_CERT_DIR),
        );
        let r = Script::new(VecDeque::new(), true);
        // (tick time, starts expected after that tick). The first start is at 0 and
        // exits at once; the exit is observed at 200, so the restart is due at
        // 1_200. That run also exits at once, is observed at 1_400, and the next
        // restart is due at 2_400: the tracker survived across all these ticks.
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        for (now, starts) in [
            (0, 1),
            (200, 1),
            (400, 1),
            (600, 1),
            (800, 1),
            (1_000, 1),
            (1_199, 1),
            (1_200, 2),
            (1_400, 2),
            (2_000, 2),
            (2_399, 2),
            (2_400, 3),
        ] {
            decide(NODE, &mut pods, &mut rt, &mut st, &r.arc(), true, now);
            assert_eq!(rt.starts, starts, "wrong start count after tick at {now}");
        }
        assert_eq!(st.restarts.restart_count(&key()), 2);
    }

    fn tick(
        pods: &mut [Pod],
        rt: &mut FakeRuntime,
        st: &mut SyncState,
        r: &Script,
        lease: &LeaseRenewer,
        now: u64,
    ) -> Vec<Pod> {
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        let writes = decide_tick(NODE, pods, rt, st, &r.arc(), lease, true, now);
        for w in &writes {
            let p = pods.iter_mut().find(|p| p.metadata.name == w.metadata.name);
            p.unwrap().status = w.status.clone();
        }
        writes
    }

    #[test]
    fn never_renewed_agent_starts_no_container() {
        let mut pods = vec![pod("a", Some(NODE))];
        pods[0].spec.containers[0].readiness = None;
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        // No renewal ever succeeded: fenced from boot, at any time.
        let lease = LeaseRenewer::new(3_000);
        for now in [0u64, 1_000, 100_000] {
            assert!(tick(&mut pods, &mut rt, &mut st, &r, &lease, now).is_empty());
            assert!(
                rt.list().is_empty(),
                "started a container at {now} with no lease"
            );
        }
    }

    #[test]
    fn agent_past_ttl_minus_margin_stops_all_containers_and_starts_none() {
        let mut pods = vec![pod("a", Some(NODE))];
        pods[0].spec.containers[0].readiness = None;
        let mut rt = FakeRuntime::default();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        // ttl 3000, default margin ttl/3 = 1000: fenced from 0 + 3000 - 1000 = 2000.
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        tick(&mut pods, &mut rt, &mut st, &r, &lease, 0);
        assert_eq!(
            rt.list().len(),
            1,
            "wanted container runs while the lease is fresh"
        );
        tick(&mut pods, &mut rt, &mut st, &r, &lease, 1_999);
        assert_eq!(
            rt.list().len(),
            1,
            "still unfenced just before ttl - margin"
        );
        // At the deadline every listed container is stopped and no status is written.
        let w = tick(&mut pods, &mut rt, &mut st, &r, &lease, 2_000);
        assert!(w.is_empty(), "no Pod-status writes while fenced: {w:?}");
        assert!(
            rt.list().is_empty(),
            "fenced agent kept a container running"
        );
        // It stays fenced and starts nothing on later ticks.
        assert!(tick(&mut pods, &mut rt, &mut st, &r, &lease, 10_000).is_empty());
        assert!(rt.list().is_empty());
        // A later renewal unfences it and the wanted container starts again.
        lease.renewed(10_000);
        tick(&mut pods, &mut rt, &mut st, &r, &lease, 10_000);
        assert_eq!(
            rt.list().len(),
            1,
            "renewal did not restart the wanted container"
        );
        assert_eq!(rt.list()[0].state, ContainerState::Running);
    }

    #[tokio::test]
    async fn fenced_sync_once_stops_containers_without_a_reachable_api() {
        // The partitioned-agent path: sync_once must fence before any API I/O, so an
        // agent that cannot list Pods still stops its containers. An empty clients
        // slice makes every API call fail with "no API server configured".
        let cfg = AgentConfig {
            node: NODE.into(),
            servers: Vec::new(),
            capacity: Resources {
                cpu_millis: 1_000,
                memory_bytes: 1_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("cfg"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let mut rt = FakeRuntime::default();
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        rt.start(&key(), &pod("a", Some(NODE)).spec.containers[0], false)
            .unwrap();
        assert_eq!(rt.list()[0].state, ContainerState::Running);
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);

        // Unfenced, the same unreachable API is an error and nothing is stopped:
        // only the early-fence branch makes the fenced call below succeed.
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        let mut conditions = conditions_publisher("fenced", 500);
        let res = sync_once(
            &cfg,
            &[],
            &mut rt,
            &mut st,
            &r.arc(),
            &lease,
            true,
            &mut ServiceProxy::new(),
            &mut ClusterDns::new(),
            None,
            &mut IngressController::new(None, None),
            &mut conditions,
            0,
        )
        .await;
        assert!(res.is_err(), "unfenced sync without an API must fail");
        assert_eq!(rt.list().len(), 1, "unfenced sync stopped a container");

        // Never renewed (fenced from boot): Ok despite no API, container stopped.
        let lease = LeaseRenewer::new(3_000);
        let res = sync_once(
            &cfg,
            &[],
            &mut rt,
            &mut st,
            &r.arc(),
            &lease,
            true,
            &mut ServiceProxy::new(),
            &mut ClusterDns::new(),
            None,
            &mut IngressController::new(None, None),
            &mut conditions,
            100_000,
        )
        .await;
        assert!(res.is_ok(), "fenced sync must not need the API: {res:?}");
        assert!(
            rt.list().is_empty(),
            "fenced agent kept a container running"
        );
    }

    fn script() -> Script {
        Script::new(VecDeque::new(), true)
    }

    fn dir_bytes(dir: &std::path::Path) -> u64 {
        let mut total = 0;
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for entry in std::fs::read_dir(&d).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    stack.push(entry.path());
                } else {
                    total += entry.metadata().unwrap().len();
                }
            }
        }
        total
    }

    #[test]
    fn container_output_lands_in_segments_and_stays_within_caps() {
        let root = log_root("caps");
        let caps = Caps {
            segment_bytes: 64,
            total_bytes: 128,
        };
        let mut st = state_with_logs(root.clone(), caps);
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        let mut pods = vec![p];
        let mut rt = FakeRuntime::default();
        let r = script();
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        rt.emit(&key(), b"hello\n");
        pass(&mut pods, &mut rt, &mut st, &r, 100);
        assert_eq!(
            st.logs.read(&key(), 0).unwrap(),
            vec![(0, b"started img\nhello\n".to_vec())],
            "output must be readable from the segment store"
        );
        // Sustained output far beyond the cap rotates oldest segments away
        // instead of growing the Pod's log directory without bound.
        for round in 0..10 {
            rt.emit(&key(), &vec![b'x'; 1_000]);
            pass(&mut pods, &mut rt, &mut st, &r, 200 + round * 100);
            let total = dir_bytes(&root.join("a"));
            assert!(total <= caps.total_bytes, "total {total} in round {round}");
        }
        let got = st.logs.read(&key(), 0).unwrap();
        assert!(!got.is_empty());
        for pair in got.windows(2) {
            assert_eq!(pair[1].0, pair[0].0 + 1, "offsets must stay gapless");
        }
    }

    #[test]
    fn deleted_pod_logs_are_reclaimed_and_recreate_starts_fresh() {
        let root = log_root("delete");
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let mut rt = FakeRuntime::default();
        let r = script();
        for cycle in 0..3 {
            let mut p = pod("a", Some(NODE));
            p.spec.containers[0].readiness = None;
            let mut pods = vec![p];
            pass(&mut pods, &mut rt, &mut st, &r, cycle * 1_000);
            rt.emit(&key(), format!("cycle {cycle}\n").as_bytes());
            pass(&mut pods, &mut rt, &mut st, &r, cycle * 1_000 + 100);
            assert!(root.join("a").is_dir(), "cycle {cycle}: logs captured");
            assert_eq!(
                st.logs.read(&key(), 0).unwrap(),
                vec![(0, format!("started img\ncycle {cycle}\n").into_bytes())],
                "cycle {cycle}: a recreated Pod must not inherit old records"
            );
            // The Pod is deleted: its container stops and, in the same pass,
            // its log directory is removed. No orphan dirs accumulate.
            let mut none: Vec<Pod> = Vec::new();
            pass(&mut none, &mut rt, &mut st, &r, cycle * 1_000 + 200);
            assert!(rt.list().is_empty());
            assert!(!root.join("a").exists(), "cycle {cycle}: logs reclaimed");
            // Only the log store remains under the root, and the deleted
            // Pod's logs are still queryable from it (fleetr#144).
            let remaining: Vec<String> = std::fs::read_dir(&root)
                .map(|d| {
                    d.flatten()
                        .map(|e| e.file_name().to_string_lossy().into_owned())
                        .collect()
                })
                .unwrap_or_default();
            assert_eq!(remaining, vec![STORE_DIR.to_string()], "cycle {cycle}");
            let stored = st.store.read_pod("a").unwrap().unwrap();
            assert!(
                stored.contains(&format!("cycle {cycle}\n")),
                "cycle {cycle}: stored logs queryable after deletion: {stored:?}"
            );
        }
    }

    /// fleetr#242: a Pod deleted and recreated under the same name and
    /// spec (new uid) between ticks does not inherit the old
    /// container: the old incarnation's container is stopped and a
    /// fresh one started under the new uid. This fails on name-only
    /// keying, which would keep the old container running.
    #[test]
    fn recreated_pod_replaces_the_old_incarnations_container() {
        let mut st = state();
        let mut rt = FakeRuntime::default();
        let r = script();
        let mut old = pod("a", Some(NODE));
        old.spec.containers[0].readiness = None;
        old.metadata.uid = "Pod/a@1".into();
        old.metadata.create_revision = 1;
        let mut pods = vec![old];
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        let listed = rt.list();
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert_eq!(listed[0].key.uid, "Pod/a@1");
        assert_eq!(listed[0].state, ContainerState::Running);

        // Deleted and recreated between ticks: same name, same spec,
        // new uid. No delete pass in between.
        let mut new = pod("a", Some(NODE));
        new.spec.containers[0].readiness = None;
        new.metadata.uid = "Pod/a@2".into();
        new.metadata.create_revision = 2;
        let mut pods = vec![new];
        pass(&mut pods, &mut rt, &mut st, &r, 100);
        let listed = rt.list();
        assert_eq!(
            listed.len(),
            1,
            "old container replaced, not kept: {listed:?}"
        );
        assert_eq!(listed[0].key.pod, "a");
        assert_eq!(listed[0].key.uid, "Pod/a@2");
        assert_eq!(listed[0].state, ContainerState::Running);
        assert!(listed[0].pod_ip.is_some());
    }

    #[test]
    fn unshipped_backlog_keeps_source_until_it_drains() {
        // Small source segments make one pump produce many records; a
        // 1-byte ship budget drains one record per tick, so deleting the
        // Pod must not reclaim its source until the store has it all.
        let root = log_root("backlog");
        let caps = Caps {
            segment_bytes: 64,
            total_bytes: 1 << 20,
        };
        let mut st = state_with_logs(root.clone(), caps);
        st.store = LogStore::with_caps(
            root.clone(),
            crate::log_store::StoreCaps {
                ship_bytes_per_tick: 1,
                ..crate::log_store::STORE_CAPS
            },
        );
        let mut rt = FakeRuntime::default();
        let r = script();
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        let mut pods = vec![p];
        pass(&mut pods, &mut rt, &mut st, &r, 0);
        rt.emit(&key(), &[b'x'; 200]);
        pass(&mut pods, &mut rt, &mut st, &r, 100);
        // Delete the Pod: backlog keeps the source directory alive
        // across ticks, then reclaim proceeds once drained.
        let mut none: Vec<Pod> = Vec::new();
        pass(&mut none, &mut rt, &mut st, &r, 200);
        assert!(
            root.join("a").is_dir(),
            "backlog source must survive reclaim"
        );
        for t in 0..20 {
            pass(&mut none, &mut rt, &mut st, &r, 300 + t * 100);
            if !root.join("a").exists() {
                break;
            }
        }
        assert!(!root.join("a").exists(), "source reclaimed after drain");
        let stored = st.store.read_pod("a").unwrap().unwrap();
        assert_eq!(
            stored.matches('x').count(),
            200,
            "no output lost: {stored:?}"
        );
    }

    #[test]
    fn agent_restart_resumes_segments_and_reclaims_orphans() {
        let root = log_root("restart");
        let mut rt = FakeRuntime::default();
        let r = script();
        let mut p = pod("a", Some(NODE));
        p.spec.containers[0].readiness = None;
        {
            let mut st = state_with_logs(root.clone(), LOG_CAPS);
            let mut pods = vec![p.clone()];
            pass(&mut pods, &mut rt, &mut st, &r, 0);
            rt.emit(&key(), b"before restart\n");
            pass(&mut pods, &mut rt, &mut st, &r, 100);
            assert_eq!(st.logs.read(&key(), 0).unwrap().len(), 1);
        }
        // Agent restart: fresh sync state and runtime over the same log
        // root. The Pod is still assigned, so its segments resume: old
        // records are neither duplicated nor resurrected as new ones, and
        // new output continues the offset sequence.
        let mut rt = FakeRuntime::default();
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let mut pods = vec![p];
        pass(&mut pods, &mut rt, &mut st, &r, 200);
        rt.emit(&key(), b"after restart\n");
        pass(&mut pods, &mut rt, &mut st, &r, 300);
        assert_eq!(
            st.logs.read(&key(), 0).unwrap(),
            vec![
                (0, b"started img\nbefore restart\n".to_vec()),
                (1, b"started img\nafter restart\n".to_vec()),
            ]
        );
        // A Pod deleted while the agent was down leaves an orphan directory
        // (no writer, no container): the first pass that lists Pods without
        // it reclaims the directory.
        let mut st = state_with_logs(root.clone(), LOG_CAPS);
        let mut rt = FakeRuntime::default();
        let mut none: Vec<Pod> = Vec::new();
        pass(&mut none, &mut rt, &mut st, &r, 400);
        assert!(!root.join("a").exists(), "orphan log dir must be reclaimed");
    }

    /// A request timeout fails over to the next server like the transport
    /// error it used to be (fleetr-api#104); an API refusal does not.
    /// Fails if `Timeout` is dropped from `fails_over`.
    #[test]
    fn timeout_fails_over_to_the_next_server() {
        assert!(fails_over(&ClientError::Timeout(Duration::from_secs(5))));
        assert!(fails_over(&ClientError::Transport("x".into())));
        assert!(fails_over(&ClientError::Unavailable("x".into())));
        assert!(!fails_over(&ClientError::Api(ApiError::NotFound)));
        assert!(!fails_over(&ClientError::Forbidden("x".into())));
    }

    /// A lease renewal that loses the resourceVersion race to a concurrent
    /// Node write (a bind, a not-ready mark) must re-read and retry at once,
    /// not wait for the next tick: under CPU starvation that tick can land
    /// past the lease TTL and the controller replaces the Pods of a live
    /// agent (fleetr#66). Scripted attempts pin the retry policy: conflicts
    /// and an already-exists race are retried, other errors are not, and
    /// the bound returns the last conflict instead of spinning.
    #[test]
    fn renew_retries_conflicts_from_a_fresh_read() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let script = std::cell::RefCell::new(VecDeque::from([
            Err(ClientError::Api(ApiError::Conflict { actual: 16 })),
            Err(ClientError::Api(ApiError::AlreadyExists)),
            Ok(()),
        ]));
        let calls = std::cell::Cell::new(0);
        rt.block_on(retry_on_conflict(RENEW_ATTEMPTS, || {
            calls.set(calls.get() + 1);
            let next = script.borrow_mut().pop_front().unwrap();
            async move { next }
        }))
        .unwrap();
        assert_eq!(calls.get(), 3, "two lost races, then the renewal lands");

        // A refusal a fresh read cannot resolve is returned at once.
        let calls = std::cell::Cell::new(0);
        let err = rt
            .block_on(retry_on_conflict(RENEW_ATTEMPTS, || {
                calls.set(calls.get() + 1);
                async { Err::<(), _>(ClientError::Api(ApiError::NotFound)) }
            }))
            .unwrap_err();
        assert!(matches!(err, ClientError::Api(ApiError::NotFound)));
        assert_eq!(calls.get(), 1, "non-conflict errors are not retried");

        // Continuous contention spends the bound and surfaces the conflict,
        // so the tick loop (and its fencing decision) still runs.
        let calls = std::cell::Cell::new(0usize);
        let err = rt
            .block_on(retry_on_conflict(RENEW_ATTEMPTS, || {
                calls.set(calls.get() + 1);
                async {
                    Err::<(), _>(ClientError::Api(ApiError::Conflict {
                        actual: calls.get() as u64,
                    }))
                }
            }))
            .unwrap_err();
        assert_eq!(calls.get(), RENEW_ATTEMPTS);
        assert!(
            matches!(
                err,
                ClientError::Api(ApiError::Conflict { actual }) if actual == RENEW_ATTEMPTS as u64
            ),
            "the last conflict is returned: {err:?}"
        );
    }

    /// Lease renewal against a real API server enforcing the spec/status split
    /// and identity authorization: renewal writes the Lease object named after
    /// the Node (created, then rewritten with the new agent-stamped
    /// `renew_time_ms`) and does not rewrite an already-ready Node; readiness
    /// must land through the status route (a plain update keeps the stored
    /// status, so `ready` would stay false), a changed capacity through the
    /// spec route without resetting readiness, and a fresh Node must stay
    /// NotReady until the controller assigns its Pod slice, then become
    /// Ready on the next renewal without losing the assigned slice.
    #[test]
    fn renew_writes_the_lease_and_ready_as_status_and_capacity_as_spec() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::Server;
        use std::time::SystemTime;

        let mut api = Api::new();
        api.create(
            Node {
                metadata: ObjectMeta {
                    name: "agent-a".into(),
                    ..Default::default()
                },
                spec: NodeSpec {
                    capacity: Resources {
                        cpu_millis: 1_000,
                        memory_bytes: 1_000_000,
                    },
                    unschedulable: false,
                },
                status: NodeStatus {
                    ready: false,
                    log_address: None,
                    pod_cidr: None,
                    address: None,
                    service_activity: None,
                    conditions: None,
                },
            },
            Audit::new("admin", None),
        )
        .unwrap();
        // The controller has assigned this Node its slice (create discards
        // a submitted status, so it lands through the status route).
        let mut seeded = api.get::<Node>("agent-a", None).unwrap();
        seeded.status.pod_cidr = Some("10.244.0.0/24".into());
        api.update_status(seeded, Audit::new("admin", None))
            .unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));

        let cfg = AgentConfig {
            node: "agent-a".into(),
            servers: vec![(addr, "node-1".into())],
            capacity: Resources {
                cpu_millis: 4_000,
                memory_bytes: 4_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("cfg"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let servers = Servers(vec![Client::new(addr, "node-1", agent_tls).unwrap()]);
        let mut fake = FakeRuntime::default();
        let mut network = NetworkState::default();
        let outcome = rt.block_on(renew(
            &servers,
            &cfg,
            Some("127.0.0.1:7443"),
            1_000,
            &mut fake,
            &mut network,
        ));
        assert!(outcome.lease_renewed, "{outcome:?}");
        assert!(outcome.error.is_none(), "{outcome:?}");
        assert!(network.network_ready(), "slice learned and ensured");

        let get = |name: &'static str| {
            rt.block_on(servers.try_each(|c| async move { c.get::<Node>(name, At::Latest).await }))
                .unwrap()
        };
        let get_lease = |name: &'static str| {
            rt.block_on(servers.try_each(|c| async move { c.get::<Lease>(name, At::Latest).await }))
                .unwrap()
        };
        let node = get("agent-a");
        assert!(node.status.ready, "ready must land via update_status");
        assert_eq!(
            node.status.pod_cidr.as_deref(),
            Some("10.244.0.0/24"),
            "the agent's status write preserves the assigned slice"
        );
        assert_eq!(
            node.status.log_address.as_deref(),
            Some("127.0.0.1:7443"),
            "the log address is registered with readiness"
        );
        assert_eq!(node.spec.capacity, cfg.capacity);
        let lease = get_lease("agent-a");
        assert_eq!(lease.spec.renew_time_ms, 1_000, "renewal creates the Lease");

        // A second renewal rewrites only the Lease: the Node object (already
        // ready, capacity unchanged) keeps its resourceVersion, so Node
        // rewrites no longer carry the lease.
        let outcome = rt.block_on(renew(
            &servers,
            &cfg,
            Some("127.0.0.1:7443"),
            2_000,
            &mut fake,
            &mut network,
        ));
        assert!(
            outcome.lease_renewed && outcome.error.is_none(),
            "{outcome:?}"
        );
        assert_eq!(
            get("agent-a").metadata.resource_version,
            node.metadata.resource_version,
            "renewal must not rewrite an already-ready Node"
        );
        let lease2 = get_lease("agent-a");
        assert_eq!(lease2.spec.renew_time_ms, 2_000);
        assert_ne!(
            lease2.metadata.resource_version, lease.metadata.resource_version,
            "renewal rewrites the Lease"
        );

        // A spec write does not reset the stored status.
        let mut spec_write = node.clone();
        spec_write.spec.capacity.cpu_millis = 2_000;
        spec_write.status.ready = false;
        rt.block_on(servers.try_each(|c| {
            let n = spec_write.clone();
            async move { c.update(&n, Some("capacity")).await }
        }))
        .unwrap();
        let node = get("agent-a");
        assert_eq!(node.spec.capacity.cpu_millis, 2_000);
        assert!(node.status.ready, "spec write must keep stored status");

        // Fresh registration: the Node is created NotReady with no slice
        // and renew must not set it Ready -- the scheduler must not bind
        // Pods to a Node that cannot address them yet. An agent may only
        // create its own Node, so an admin deletes it first.
        let admin_leaf = ca.issue("admin", now, validity).unwrap();
        let admin_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &admin_leaf).unwrap());
        let admin = Client::new(addr, "node-1", admin_tls).unwrap();
        rt.block_on(admin.delete::<Node>("agent-a", None, Some("test")))
            .unwrap();
        let mut network = NetworkState::default();
        let outcome = rt.block_on(renew(
            &servers,
            &cfg,
            Some("127.0.0.1:7443"),
            3_000,
            &mut fake,
            &mut network,
        ));
        assert!(
            outcome.lease_renewed && outcome.error.is_none(),
            "{outcome:?}"
        );
        let node = get("agent-a");
        assert!(!node.status.ready, "fresh Node waits for its slice");
        assert_eq!(node.status.pod_cidr, None);
        assert_eq!(
            node.status.log_address.as_deref(),
            Some("127.0.0.1:7443"),
            "the log address registers even while NotReady"
        );
        assert!(!network.network_ready());
        assert_eq!(get_lease("agent-a").spec.renew_time_ms, 3_000);

        // The controller assigns the slice; the next renewal ensures it
        // and only then sets Ready, preserving the slice.
        let mut assigned = node;
        assigned.status.pod_cidr = Some("10.244.1.0/24".into());
        rt.block_on(admin.update_status(&assigned, Some("controller")))
            .unwrap();
        let outcome = rt.block_on(renew(
            &servers,
            &cfg,
            Some("127.0.0.1:7443"),
            4_000,
            &mut fake,
            &mut network,
        ));
        assert!(
            outcome.lease_renewed && outcome.error.is_none(),
            "{outcome:?}"
        );
        let node = get("agent-a");
        assert!(node.status.ready, "assigned + ensured slice becomes Ready");
        assert_eq!(node.status.pod_cidr.as_deref(), Some("10.244.1.0/24"));
        assert!(network.network_ready());
    }

    /// A runtime whose bridge ensure can be scripted to fail, delegating
    /// everything else to the fake.
    #[derive(Default)]
    struct EnsureFailRuntime {
        inner: FakeRuntime,
        fail_ensure: bool,
    }

    impl ContainerRuntime for EnsureFailRuntime {
        fn start(
            &mut self,
            key: &ContainerKey,
            spec: &Container,
            host_network: bool,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.start(key, spec, host_network)
        }
        fn ensure_network(
            &mut self,
            network: Option<&PodNetwork>,
        ) -> Result<(), fleetr_agent::sync::RuntimeError> {
            if self.fail_ensure {
                return Err(fleetr_agent::sync::RuntimeError::Other(
                    "bridge fleetr0 overlaps host route".into(),
                ));
            }
            self.inner.ensure_network(network)
        }
        fn stop(&mut self, key: &ContainerKey) -> Result<(), fleetr_agent::sync::RuntimeError> {
            self.inner.stop(key)
        }
        fn list(&self) -> Vec<fleetr_agent::RunningContainer> {
            self.inner.list()
        }
        fn take_output(
            &mut self,
            key: &ContainerKey,
        ) -> Result<Vec<u8>, fleetr_agent::sync::RuntimeError> {
            self.inner.take_output(key)
        }
    }

    #[test]
    fn network_state_gates_starts_and_ready_on_slice_ensure_and_mismatch() {
        let mut network = NetworkState::default();
        let mut rt = EnsureFailRuntime::default();
        // No slice yet: nothing starts, never Ready.
        network.refresh(&mut rt);
        assert!(!network.network_ready());
        assert!(!network.desired_ready(false));
        assert!(
            !network.desired_ready(true),
            "losing the slice clears ready"
        );

        // Slice known but the bridge ensure fails: starts stay gated and a
        // NotReady Node stays NotReady, but an already-Ready Node (agent
        // restart over adopted Pods) does not flap.
        network.learn_slice(Some("10.244.0.0/24"), DEFAULT_POD_MTU);
        rt.fail_ensure = true;
        network.refresh(&mut rt);
        assert!(!network.network_ready());
        assert!(!network.desired_ready(false));
        assert!(
            network.desired_ready(true),
            "ensure failure must not flap ready"
        );

        // Ensure succeeds: starts allowed, Ready.
        rt.fail_ensure = false;
        network.refresh(&mut rt);
        assert!(network.network_ready());
        assert!(network.desired_ready(false));

        // A live container outside the slice is a mismatch: starts gated
        // and ready cleared even though the ensure succeeds.
        rt.inner
            .ensure_network(Some(
                &PodNetwork::parse("10.244.9.0/24", DEFAULT_POD_MTU).unwrap(),
            ))
            .unwrap();
        rt.inner
            .start(&key(), &pod("a", Some(NODE)).spec.containers[0], false)
            .unwrap();
        network.refresh(&mut rt);
        assert!(!network.network_ready(), "mismatch gates starts");
        assert!(!network.desired_ready(true), "mismatch clears ready");
        assert!(
            network
                .mismatch
                .as_deref()
                .is_some_and(|m| m.contains("10.244.9.2")),
            "{:?}",
            network.mismatch
        );

        // The mismatched container stops: the gate lifts again.
        rt.inner.stop(&key()).unwrap();
        network.refresh(&mut rt);
        assert!(network.network_ready());
        assert!(network.desired_ready(false));
    }

    #[test]
    fn slice_mismatch_names_reserved_and_outside_addresses_only_when_running() {
        let net = PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap();
        let running = |ip: &str, state: ContainerState| fleetr_agent::RunningContainer {
            key: key(),
            spec: Container::default(),
            state,
            pod_ip: Some(ip.parse().unwrap()),
            host_network: false,
            incarnation: 0,
        };
        assert!(slice_mismatch(&net, &[running("10.244.0.2", ContainerState::Running)]).is_none());
        for bad in ["10.244.0.0", "10.244.0.1", "10.244.0.255", "10.244.1.2"] {
            assert!(
                slice_mismatch(&net, &[running(bad, ContainerState::Running)]).is_some(),
                "{bad}"
            );
        }
        // An exited container's retained address is IPAM's concern, not a
        // live mismatch; host-network containers hold no Pod IP at all.
        assert!(slice_mismatch(
            &net,
            &[running("10.244.1.2", ContainerState::Exited { code: 1 })]
        )
        .is_none());
        let mut host = running("10.244.1.2", ContainerState::Running);
        host.pod_ip = None;
        host.host_network = true;
        assert!(slice_mismatch(&net, &[host]).is_none());
    }

    #[test]
    fn decide_gates_non_host_starts_until_the_network_is_ready() {
        let mut host_pod = pod("h", Some(NODE));
        host_pod.spec.host_network = true;
        host_pod.spec.containers[0].readiness = None;
        let mut net_pod = pod("a", Some(NODE));
        net_pod.spec.containers[0].readiness = None;
        let mut pods = vec![net_pod, host_pod];
        let mut rt = FakeRuntime::default();
        rt.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        let mut st = state();
        let r = script();
        // Slice not ready: the hostNetwork Pod starts, the other waits --
        // it is not started on the host network as a fallback.
        decide(NODE, &mut pods, &mut rt, &mut st, &r.arc(), false, 0);
        let listed = rt.list();
        assert_eq!(listed.len(), 1, "{listed:?}");
        assert_eq!(listed[0].key.pod, "h");
        assert!(listed[0].host_network && listed[0].pod_ip.is_none());
        // Once ready, the waiting Pod starts in its own netns with an IP.
        decide(NODE, &mut pods, &mut rt, &mut st, &r.arc(), true, 100);
        let listed = rt.list();
        assert_eq!(listed.len(), 2, "{listed:?}");
        let a = listed.iter().find(|c| c.key.pod == "a").unwrap();
        assert_eq!(a.pod_ip, Some("10.244.0.2".parse().unwrap()));
    }

    #[test]
    fn nat_egress_sync_flips_only_the_flag_and_reports_failures() {
        let mut cfg = AgentConfig {
            node: "agent-a".into(),
            servers: Vec::new(),
            capacity: Resources {
                cpu_millis: 1_000,
                memory_bytes: 1_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("nat"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: false,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let mut fake = FakeRuntime::default();
        // --no-nat-egress still syncs, with nat_enabled=false.
        sync_nat_egress(&cfg, &mut fake).unwrap();
        assert_eq!(fake.nat_egress().map(|(_, _, on)| on), Some(false));
        // A steady-state tick re-syncs (whole-table replace in the
        // runtime is the no-op), it does not skip.
        sync_nat_egress(&cfg, &mut fake).unwrap();
        assert_eq!(fake.nat_egress_syncs(), 2);
        // A runtime failure is reported for the tick log, not hidden.
        fake.set_nat_egress_error(Some("nfnetlink refused".into()));
        let err = sync_nat_egress(&cfg, &mut fake).unwrap_err();
        assert!(err.contains("nfnetlink refused"), "{err}");
        fake.set_nat_egress_error(None);
        // An unparseable CIDR never reaches the runtime.
        cfg.service_cidr = "not-a-cidr".into();
        let before = fake.nat_egress_syncs();
        assert!(sync_nat_egress(&cfg, &mut fake).is_err());
        assert_eq!(fake.nat_egress_syncs(), before);
    }

    /// Pod status against a real API server enforcing identity authorization
    /// (fleetr#49): an Agent identity may write Pod status only through the
    /// status route, so `sync_once` must report Running/ready that way. A
    /// plain spec-route update is refused with `Forbidden` (asserted below),
    /// so this fails if the status write regresses to `update`, which would
    /// also keep the stored status instead of landing the new one.
    #[test]
    fn sync_once_reports_pod_status_through_the_status_route() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::Server;
        use std::time::SystemTime;

        let mut p = pod("a", Some("agent-a"));
        p.spec.containers[0].readiness = None;
        let mut api = Api::new();
        api.create(p.clone(), Audit::new("admin", None)).unwrap();
        // A Service with an allocated cluster IP and this Pod as its
        // ready local endpoint, as the controller would have written it:
        // the same pass must reconcile the proxy (sync the cluster IP
        // onto the runtime), not just report Pod status. The endpoint
        // is a closed loopback port, not the Pod IP: nothing listens
        // there in this test either way, but a Pod IP's refusal depends
        // on the host's routing (instant EPERM/no-route locally, a
        // blackholed SYN on CI runners), and a blackhole makes the
        // proxy burn its whole 5 s connect bound before the Ingress
        // can answer 502 -- the fleetr#172 flake. Loopback refusal is
        // immediate and deterministic.
        let closed_port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let svc = Service {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: fleetr_api::types::ServiceSpec {
                selector: [("app".into(), "web".into())].into_iter().collect(),
                ports: vec![fleetr_api::types::ServicePort {
                    name: "http".into(),
                    port: 18080,
                    target_port: closed_port,
                    protocol: fleetr_api::types::Protocol::Tcp,
                }],
            },
            status: Default::default(),
        };
        let mut svc = api.create(svc, Audit::new("admin", None)).unwrap();
        svc.status.cluster_ip = Some("127.0.0.1".into());
        svc.status.endpoints = vec![fleetr_api::types::Endpoint {
            pod: "a".into(),
            ip: "127.0.0.1".into(),
            node: Some("agent-a".into()),
        }];
        api.update_status(svc, Audit::new("admin", None)).unwrap();
        // An Ingress routing shop.example.com to that Service: the same
        // pass must list it (an Agent identity may read Ingresses) and
        // reconcile the controller.
        let ing = Ingress {
            metadata: ObjectMeta {
                name: "shop".into(),
                ..Default::default()
            },
            spec: fleetr_api::types::IngressSpec {
                rules: vec![fleetr_api::types::IngressRule {
                    host: "shop.example.com".into(),
                    path: "/".into(),
                    backend_service: "web".into(),
                    backend_port: 18080,
                }],
            },
        };
        api.create(ing, Audit::new("admin", None)).unwrap();
        // This agent's Node object: the same pass must publish the
        // activity report into its status (fleetr#141), as the
        // agent identity.
        let node = Node {
            metadata: ObjectMeta {
                name: "agent-a".into(),
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: Resources {
                    cpu_millis: 1_000,
                    memory_bytes: 1_000_000,
                },
                unschedulable: false,
            },
            status: NodeStatus::default(),
        };
        api.create(node, Audit::new("admin", None)).unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));

        let cfg = AgentConfig {
            node: "agent-a".into(),
            servers: vec![(addr, "node-1".into())],
            capacity: Resources {
                cpu_millis: 1_000,
                memory_bytes: 1_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("cfg"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let clients = vec![Client::new(addr, "node-1", agent_tls).unwrap()];
        // The container is already running, so one pass must report it.
        let mut fake = FakeRuntime::default();
        fake.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        fake.start(&key(), &p.spec.containers[0], false).unwrap();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(0);
        let mut proxy = ServiceProxy::new();
        let mut dns = ClusterDns::new();
        let mut ingress = IngressController::new(Some("127.0.0.1:0".parse().unwrap()), None);
        // 95% memory used: the conditions report must latch and
        // ride the same Node status write (fleetr-agent#27).
        let mut conditions = conditions_publisher("conditions", 50);
        rt.block_on(sync_once(
            &cfg,
            &clients,
            &mut fake,
            &mut st,
            &r.arc(),
            &lease,
            true,
            &mut proxy,
            &mut dns,
            // Port 0 stands in for gateway:53 (binding 53 needs root).
            Some("127.0.0.1:0".parse().unwrap()),
            &mut ingress,
            &mut conditions,
            0,
        ))
        .unwrap();
        // NAT egress synced in the same pass (fleetr#157): cluster
        // CIDRs, NAT on by default.
        assert_eq!(
            fake.nat_egress(),
            Some((
                ("10.244.0.0".parse().unwrap(), 16),
                ("10.96.0.0".parse().unwrap(), 16),
                true
            ))
        );
        // The proxy reconciled against the live Service list: the
        // cluster IP was synced onto the runtime (the /32 on a real
        // Node), so its listener could bind.
        assert_eq!(
            fake.service_addresses(),
            &["127.0.0.1".parse().unwrap()].into_iter().collect()
        );
        // Ingress reconciled from the live Ingress list: the matched
        // host routes to the Service cluster IP (the proxy accepts, the
        // fake endpoint refuses, so the visible answer is 502), while an
        // unmatched host is a 404 -- the two must not collapse.
        let ingress_addr = ingress.bound_addr().expect("Ingress bound by sync_once");
        let answer = |host: &str| {
            rt.block_on(async {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut stream = tokio::net::TcpStream::connect(ingress_addr).await.unwrap();
                stream
                    .write_all(
                        format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n")
                            .as_bytes(),
                    )
                    .await
                    .unwrap();
                let mut out = String::new();
                // The bound must exceed the documented worst case on
                // this path, not race it: Ingress backend connect
                // (5 s) plus the proxy's endpoint connect (5 s) before
                // the 502 is written. A 5 s bound here equalled the
                // proxy's own bound and flaked (fleetr#172).
                tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    stream.read_to_string(&mut out),
                )
                .await
                .expect("Ingress answer must not hang")
                .unwrap();
                out
            })
        };
        assert!(answer("shop.example.com").contains("502"), "matched host");
        assert!(
            answer("other.example.com").contains("404"),
            "unmatched host"
        );
        // Activity report published into the Node status on the
        // first tick (fleetr#141): web is reported from observed
        // 0 with no connection yet, heartbeat at the tick time.
        let stored_node = rt
            .block_on(clients[0].get::<Node>("agent-a", At::Latest))
            .unwrap();
        let report = stored_node
            .status
            .service_activity
            .clone()
            .expect("activity report published");
        assert_eq!(report.reported_at_ms, 0);
        assert_eq!(report.services["web"].last_connection_ms, 0);
        assert_eq!(report.services["web"].observed_since_ms, 0);
        // Conditions report published in the same write: memory
        // pressure latched at the tick, no disk error source yet.
        let condition_report = stored_node
            .status
            .conditions
            .expect("conditions report published");
        assert_eq!(condition_report.reported_at_ms, 0);
        assert_eq!(condition_report.memory_pressure_since_ms, Some(0));
        assert_eq!(condition_report.disk_error_since_ms, None);
        // Publish cadence across ticks:
        let tick = |proxy: &mut ServiceProxy,
                    dns: &mut ClusterDns,
                    ingress: &mut IngressController,
                    fake: &mut FakeRuntime,
                    st: &mut SyncState,
                    r: &Script,
                    conditions: &mut ConditionPublisher<ProcHostSampler>,
                    now_ms: u64| {
            rt.block_on(sync_once(
                &cfg,
                &clients,
                fake,
                st,
                &r.arc(),
                &lease,
                true,
                proxy,
                dns,
                Some("127.0.0.1:0".parse().unwrap()),
                ingress,
                conditions,
                now_ms,
            ))
            .unwrap();
        };
        // The Ingress request above dialled the cluster IP, so the
        // proxy recorded a connection: that new activity publishes
        // on this tick, heartbeat or not (the wake path).
        tick(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
            200,
        );
        let after_connection = rt
            .block_on(clients[0].get::<Node>("agent-a", At::Latest))
            .unwrap();
        assert!(
            after_connection.metadata.resource_version > stored_node.metadata.resource_version,
            "new activity must publish before the heartbeat"
        );
        assert!(
            after_connection
                .status
                .service_activity
                .as_ref()
                .is_some_and(|r| r.services["web"].last_connection_ms > 0),
            "proxy connection recorded in the published report"
        );
        // A further unchanged tick inside the heartbeat interval
        // does not rewrite the Node status.
        tick(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
            400,
        );
        let after_quiet = rt
            .block_on(clients[0].get::<Node>("agent-a", At::Latest))
            .unwrap();
        assert_eq!(
            after_quiet.metadata.resource_version, after_connection.metadata.resource_version,
            "unchanged activity must not churn the Node status"
        );
        // And recorded activity publishes again on the next tick.
        proxy.activity().record_connection("web", 600);
        tick(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
            600,
        );
        let after_activity = rt
            .block_on(clients[0].get::<Node>("agent-a", At::Latest))
            .unwrap();
        let report = after_activity
            .status
            .service_activity
            .expect("activity report republished");
        assert_eq!(report.reported_at_ms, 600);
        assert!(
            after_activity.metadata.resource_version > after_quiet.metadata.resource_version,
            "recorded activity republishes on the next tick"
        );
        // The activity-only rewrite preserved the conditions
        // report instead of dropping it.
        assert_eq!(
            after_activity.status.conditions,
            Some(condition_report),
            "conditions report preserved across activity publish"
        );
        ingress.clear();
        proxy.clear();
        // Cluster DNS reconciled from the same Service list: the
        // Service name resolves to its cluster IP on the bound listener.
        let dns_addr = dns.bound_addr().expect("DNS bound by sync_once");
        // Over TCP: the dev VM's firewall rejects unconnected UDP, and
        // the UDP path is covered in crate::dns tests where it can run.
        let answer = rt.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = tokio::net::TcpStream::connect(dns_addr).await.unwrap();
            // A minimal A query for "web" (id 1, RD, one question).
            let query: &[u8] = &[
                0, 1, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 3, b'w', b'e', b'b', 0, 0, 1, 0, 1,
            ];
            stream
                .write_all(&(query.len() as u16).to_be_bytes())
                .await
                .unwrap();
            stream.write_all(query).await.unwrap();
            let mut len = [0u8; 2];
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                stream.read_exact(&mut len),
            )
            .await
            .expect("DNS answer must not hang")
            .unwrap();
            let mut buf = vec![0u8; u16::from_be_bytes(len) as usize];
            stream.read_exact(&mut buf).await.unwrap();
            buf
        });
        assert_eq!(&answer[answer.len() - 4..], &[127, 0, 0, 1]);
        dns.clear();

        let stored = rt.block_on(clients[0].get::<Pod>("a", At::Latest)).unwrap();
        assert_eq!(
            stored.status,
            PodStatus {
                phase: PodPhase::Running,
                ready: true,
                container_statuses: Vec::new(),
                pod_ip: Some("10.244.0.2".into()),
            },
            "agent Pod status must land through the status route"
        );

        // The server really is enforcing authorization for this identity: the
        // spec route the status write must not use is refused as Forbidden.
        let err = rt
            .block_on(clients[0].update(&stored, Some("status")))
            .unwrap_err();
        assert!(
            matches!(&err, ClientError::Forbidden(m) if m.contains("may not PUT Pod a")),
            "{err:?}"
        );
    }

    /// Wake-up path through one agent sync pass (fleetr#142): an
    /// asleep Deployment's Service has zero endpoints, a
    /// connection to its cluster IP is held (not refused), the
    /// wake signal is raised and the next pass publishes the
    /// activity (newer than the sleep, so the controller wakes
    /// it), and once the woken Pod is a ready endpoint the same
    /// held connection is served. The controller's half -- the
    /// activity raising the target and creating the Pod -- is
    /// fleetr-ctrl#28 / fleetr#141, tested there; here the
    /// endpoint appearing stands in for the Pod becoming ready.
    #[test]
    fn sync_once_holds_connection_to_asleep_backend_until_endpoint_ready() {
        use fleetr_api::api::{Api, Audit};
        use fleetr_api::http::Server;
        use fleetr_api::types::{DeploymentSpec, DeploymentStatus, PodTemplate, ScaleToZero};
        use std::time::SystemTime;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        // The woken Pod's stand-in: greets, then echoes.
        let backend = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let backend_addr = backend.local_addr().unwrap();
        rt.spawn(async move {
            loop {
                let Ok((mut stream, _)) = backend.accept().await else {
                    return;
                };
                tokio::spawn(async move {
                    let _ = stream.write_all(b"a").await;
                    let mut buf = [0u8; 64];
                    while let Ok(n) = stream.read(&mut buf).await {
                        if n == 0 || stream.write_all(&buf[..n]).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        // A free port for the Service cluster IP listener.
        let listen_port = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap()
            .local_addr()
            .unwrap()
            .port();

        let mut api = Api::new();
        let labels: BTreeMap<String, String> = [("app".into(), "web".into())].into_iter().collect();
        let deployment = Deployment {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas: 1,
                selector: labels.clone(),
                template: PodTemplate {
                    labels: labels.clone(),
                    spec: PodSpec {
                        containers: vec![Container {
                            name: "c".into(),
                            image: "img".into(),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                },
                scale_to_zero: Some(ScaleToZero {
                    idle_after_seconds: 60,
                    wake_replicas: 1,
                }),
                rollout: None,
            },
            status: Default::default(),
        };
        let mut deployment = api.create(deployment, Audit::new("admin", None)).unwrap();
        deployment.status = DeploymentStatus {
            scaled_to_zero: true,
            scaled_to_zero_since_ms: 1,
            ..Default::default()
        };
        api.update_status(deployment, Audit::new("admin", None))
            .unwrap();
        let svc = Service {
            metadata: ObjectMeta {
                name: "web".into(),
                ..Default::default()
            },
            spec: fleetr_api::types::ServiceSpec {
                selector: labels,
                ports: vec![fleetr_api::types::ServicePort {
                    name: "http".into(),
                    port: listen_port,
                    target_port: backend_addr.port(),
                    protocol: fleetr_api::types::Protocol::Tcp,
                }],
            },
            status: Default::default(),
        };
        let mut svc = api.create(svc, Audit::new("admin", None)).unwrap();
        svc.status.cluster_ip = Some("127.0.0.1".into());
        api.update_status(svc, Audit::new("admin", None)).unwrap();
        let node = Node {
            metadata: ObjectMeta {
                name: "agent-a".into(),
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: Resources {
                    cpu_millis: 1_000,
                    memory_bytes: 1_000_000,
                },
                unschedulable: false,
            },
            status: NodeStatus::default(),
        };
        api.create(node, Audit::new("admin", None)).unwrap();

        let now = SystemTime::now();
        let validity = Duration::from_secs(3600);
        let ca = fleetr_pki::Ca::generate("fleetr-ca", now, validity).unwrap();
        let server_leaf = ca.issue("node-1", now, validity).unwrap();
        let agent_leaf = ca.issue("agent-a", now, validity).unwrap();
        let admin_leaf = ca.issue("admin", now, validity).unwrap();
        let server_tls = Arc::new(fleetr_pki::server_config(ca.cert(), &server_leaf).unwrap());
        let agent_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &agent_leaf).unwrap());
        let admin_tls = Arc::new(fleetr_pki::client_config(ca.cert(), &admin_leaf).unwrap());
        let listener = rt
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        rt.spawn(Server::new(api).serve(listener, server_tls));
        // Writes the wake outcome (endpoint ready) as the
        // controller would.
        let admin = Client::new(addr, "node-1", admin_tls).unwrap();

        let cfg = AgentConfig {
            node: "agent-a".into(),
            servers: vec![(addr, "node-1".into())],
            capacity: Resources {
                cpu_millis: 1_000,
                memory_bytes: 1_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("wake"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let clients = vec![Client::new(addr, "node-1", agent_tls).unwrap()];
        let mut fake = FakeRuntime::default();
        fake.ensure_network(Some(
            &PodNetwork::parse("10.244.0.0/24", DEFAULT_POD_MTU).unwrap(),
        ))
        .unwrap();
        let mut st = state();
        let r = Script::new(VecDeque::new(), true);
        let mut lease = LeaseRenewer::new(3_000);
        lease.renewed(crate::proxy::now_ms());
        let activity = Arc::new(ActivityTracker::new());
        let mut proxy = ServiceProxy::with_activity(activity.clone());
        let mut dns = ClusterDns::new();
        let mut ingress = IngressController::new(None, None);
        let mut conditions = conditions_publisher("wake", 500);
        let sync = |proxy: &mut ServiceProxy,
                    dns: &mut ClusterDns,
                    ingress: &mut IngressController,
                    fake: &mut FakeRuntime,
                    st: &mut SyncState,
                    r: &Script,
                    conditions: &mut ConditionPublisher<ProcHostSampler>| {
            rt.block_on(sync_once(
                &cfg,
                &clients,
                fake,
                st,
                &r.arc(),
                &lease,
                true,
                proxy,
                dns,
                Some("127.0.0.1:0".parse().unwrap()),
                ingress,
                conditions,
                crate::proxy::now_ms(),
            ))
            .unwrap();
        };
        sync(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
        );

        // Connect to the asleep Service: held, not refused.
        let cluster_addr = SocketAddr::from(([127, 0, 0, 1], listen_port));
        let mut stream = rt
            .block_on(tokio::net::TcpStream::connect(cluster_addr))
            .unwrap();
        rt.block_on(stream.write_all(b"ping")).unwrap();
        let mut buf = [0u8; 16];
        assert!(
            rt.block_on(async {
                tokio::time::timeout(Duration::from_millis(300), stream.read(&mut buf)).await
            })
            .is_err(),
            "connection to asleep backend must be held, not refused"
        );
        // The wake signal is raised for the out-of-tick publish.
        assert!(
            rt.block_on(async {
                tokio::time::timeout(
                    Duration::from_millis(100),
                    activity.wake_notify().notified(),
                )
                .await
            })
            .is_ok(),
            "held connection raises the wake signal"
        );
        // The next pass publishes the activity: last connection
        // newer than the sleep is what wakes the Deployment.
        sync(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
        );
        let stored_node = rt
            .block_on(clients[0].get::<Node>("agent-a", At::Latest))
            .unwrap();
        let report = stored_node
            .status
            .service_activity
            .expect("activity report published");
        assert!(
            report.services["web"].last_connection_ms > 1,
            "published activity must be newer than the sleep: {report:?}"
        );
        // The controller woke the Deployment and the Pod is ready:
        // endpoint appears, status clears. The held connection
        // is then served, held bytes included.
        {
            let mut svc = rt
                .block_on(admin.get::<Service>("web", At::Latest))
                .unwrap();
            svc.status.endpoints = vec![fleetr_api::types::Endpoint {
                pod: "web-0".into(),
                ip: "127.0.0.1".into(),
                node: Some("agent-a".into()),
            }];
            rt.block_on(admin.update_status(&svc, Some("wake")))
                .unwrap();
        }
        sync(
            &mut proxy,
            &mut dns,
            &mut ingress,
            &mut fake,
            &mut st,
            &r,
            &mut conditions,
        );
        let mut got = Vec::new();
        while got.len() < 5 {
            let n = rt
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await
                })
                .expect("held connection must be served once ready")
                .unwrap();
            assert!(n > 0, "held connection closed instead of served");
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, b"aping");
        ingress.clear();
        proxy.clear();
    }

    /// fleetr#287: the DNS gateway bind is attempted only when the
    /// runtime assigns bridge addresses and the bridge is ensured;
    /// the fake runtime (`dev --with-agent`) never attempts it, so
    /// dev produces no per-tick bind failure.
    #[test]
    fn dns_listen_addr_needs_bridge_addresses_and_ready_network() {
        let mut cfg = AgentConfig {
            node: NODE.into(),
            servers: Vec::new(),
            capacity: Resources {
                cpu_millis: 1_000,
                memory_bytes: 1_000_000,
            },
            tick: Duration::from_millis(200),
            lease_ttl: Duration::from_millis(3_000),
            log_dir: log_root("dns-addr"),
            log_addr: "127.0.0.1:0".parse().unwrap(),
            pod_mtu: DEFAULT_POD_MTU,
            ingress_port: 0,
            ingress_tls_port: 0,
            ingress_tls_certs: Vec::new(),
            node_address: None,
            pod_cidr: DEFAULT_POD_CIDR.into(),
            service_cidr: DEFAULT_SERVICE_CIDR.into(),
            nat_egress: true,
            bridge_addresses: true,
            log_aggregators: Vec::new(),
        };
        let mut network = NetworkState::default();
        assert_eq!(dns_listen_addr(&cfg, &network), None, "no slice yet");
        network.learn_slice(Some("10.244.0.0/24"), DEFAULT_POD_MTU);
        assert!(network.network_ready());
        assert_eq!(
            dns_listen_addr(&cfg, &network),
            Some("10.244.0.1:53".parse().unwrap()),
            "real runtime binds the ensured gateway"
        );
        cfg.bridge_addresses = false;
        assert_eq!(
            dns_listen_addr(&cfg, &network),
            None,
            "fake runtime attempts no gateway bind"
        );
    }

    /// A fake CSR endpoint: signs with a real CA (so the delivered
    /// key must match the certificate) but reports a scripted
    /// `notAfterMs`, and can be told to fail or to answer with the
    /// wrong identity. Records every call.
    struct FakeCsr {
        ca: fleetr_pki::Ca,
        calls: std::sync::Mutex<Vec<(String, u64)>>,
        fail: std::sync::Mutex<bool>,
        wrong_identity: std::sync::Mutex<bool>,
        not_after_ms: std::sync::Mutex<u64>,
    }

    impl FakeCsr {
        fn new(not_after_ms: u64) -> Arc<Self> {
            Arc::new(FakeCsr {
                ca: fleetr_pki::Ca::generate(
                    "fleetr-ca",
                    std::time::SystemTime::now(),
                    Duration::from_secs(86_400),
                )
                .unwrap(),
                calls: std::sync::Mutex::new(Vec::new()),
                fail: std::sync::Mutex::new(false),
                wrong_identity: std::sync::Mutex::new(false),
                not_after_ms: std::sync::Mutex::new(not_after_ms),
            })
        }

        fn transport(
            self: &Arc<Self>,
        ) -> impl Fn(String, u64, String) -> std::future::Ready<Result<PodCsrResponse, ClientError>>
        {
            let me = self.clone();
            move |pod, revision, csr_pem| std::future::ready(me.handle(pod, revision, &csr_pem))
        }

        fn handle(
            &self,
            pod: String,
            revision: u64,
            csr_pem: &str,
        ) -> Result<PodCsrResponse, ClientError> {
            use rustls_pki_types::pem::PemObject;
            self.calls.lock().unwrap().push((pod.clone(), revision));
            if *self.fail.lock().unwrap() {
                return Err(ClientError::Forbidden("scripted denial".into()));
            }
            // The CSR must arrive as the one PEM block the real
            // endpoint takes, and must not carry the private key.
            assert!(!csr_pem.contains("PRIVATE KEY"), "{csr_pem}");
            let der =
                rustls_pki_types::CertificateSigningRequestDer::from_pem_slice(csr_pem.as_bytes())
                    .unwrap();
            let identity = fleetr_pki::PodIdentity::new(&pod, revision).unwrap();
            let leaf = self
                .ca
                .sign_pod_csr(
                    &der,
                    &identity,
                    std::time::SystemTime::now(),
                    Duration::from_secs(3600),
                )
                .unwrap();
            Ok(PodCsrResponse {
                identity: if *self.wrong_identity.lock().unwrap() {
                    "pod.other.r1".into()
                } else {
                    identity.to_string()
                },
                serial: format!("{:032x}", leaf.serial),
                cert_pem: leaf.to_pem(),
                not_after_ms: *self.not_after_ms.lock().unwrap(),
            })
        }

        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    fn cert_pod(name: &str, node: Option<&str>, revision: u64) -> Pod {
        let mut p = pod(name, node);
        p.metadata.uid = format!("Pod/{name}@{revision}");
        p.metadata.create_revision = revision;
        p
    }

    fn delivered_pair(base: &std::path::Path, pod: &str) -> (String, String) {
        let dir = base.join(pod);
        (
            std::fs::read_to_string(dir.join("tls.crt")).unwrap(),
            std::fs::read_to_string(dir.join("tls.key")).unwrap(),
        )
    }

    #[tokio::test]
    async fn first_request_delivers_a_matching_owner_only_pair() {
        let base = log_root("cert-first").join(POD_CERT_DIR);
        let mut mgr = PodCertManager::new(base.clone());
        let fake = FakeCsr::new(1_000_000 + 3_600_000);
        let pods = vec![
            cert_pod("web", Some(NODE), 7),
            // Assigned elsewhere: never requested here.
            cert_pod("elsewhere", Some("n2"), 3),
        ];
        mgr.tick(NODE, &pods, 1_000_000, fake.transport()).await;
        assert_eq!(
            fake.calls.lock().unwrap().as_slice(),
            [("web".to_string(), 7)],
            "one request, with the Pod's create revision"
        );
        let (cert, key) = delivered_pair(&base, "web");
        // The key matches the certificate and the identity is the
        // authorized Pod incarnation (Leaf::from_pem refuses a
        // mismatched pair).
        let leaf = fleetr_pki::Leaf::from_pem(&format!("{cert}{key}")).unwrap();
        assert_eq!(leaf.identity, "pod.web.r7");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for name in ["tls.crt", "tls.key"] {
                let mode = std::fs::metadata(base.join("web").join(name))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o400, "{name} mode");
            }
        }
        // Healthy leaf: the next tick requests nothing.
        mgr.tick(NODE, &pods, 1_001_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 1);
    }

    #[tokio::test]
    async fn renewal_failure_backs_off_and_keeps_the_old_pair() {
        let base = log_root("cert-renew").join(POD_CERT_DIR);
        let mut mgr = PodCertManager::new(base.clone());
        // 300 s validity from t=0: renewal due at t=200 s.
        let fake = FakeCsr::new(300_000);
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        mgr.tick(NODE, &pods, 0, fake.transport()).await;
        assert_eq!(fake.call_count(), 1);
        let old_pair = delivered_pair(&base, "web");
        mgr.tick(NODE, &pods, 199_999, fake.transport()).await;
        assert_eq!(fake.call_count(), 1, "not due one ms before the boundary");
        *fake.fail.lock().unwrap() = true;
        mgr.tick(NODE, &pods, 200_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 2, "renewal attempted at the boundary");
        assert_eq!(
            delivered_pair(&base, "web"),
            old_pair,
            "a failed renewal must not clobber the delivered pair"
        );
        // Backoff (10 s base): no immediate re-request. If
        // record_failure were skipped the key would stay in flight
        // for the 300 s in-flight timeout instead, and the retry
        // below would not happen either.
        mgr.tick(NODE, &pods, 201_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 2);
        *fake.fail.lock().unwrap() = false;
        *fake.not_after_ms.lock().unwrap() = 210_000 + 300_000;
        mgr.tick(NODE, &pods, 210_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 3, "retry once backoff elapsed");
        let new_pair = delivered_pair(&base, "web");
        assert_ne!(new_pair, old_pair, "renewal delivered a fresh pair");
        let leaf = fleetr_pki::Leaf::from_pem(&format!("{}{}", new_pair.0, new_pair.1)).unwrap();
        assert_eq!(leaf.identity, "pod.web.r7");
    }

    #[tokio::test]
    async fn unassignment_removes_the_pair_and_first_tick_sweeps_stale() {
        let base = log_root("cert-remove").join(POD_CERT_DIR);
        // A previous agent process left a pair for a Pod that is
        // no longer assigned; its key must not outlive the Pod.
        write_pod_leaf(&base, "ghost", b"cert", b"key").unwrap();
        let mut mgr = PodCertManager::new(base.clone());
        let fake = FakeCsr::new(3_600_000);
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        mgr.tick(NODE, &pods, 0, fake.transport()).await;
        assert!(
            !base.join("ghost").join("tls.key").exists(),
            "stale pair swept on the first tick"
        );
        assert!(base.join("web").join("tls.key").exists());
        // The Pod leaves the assigned set: pair removed, validity
        // dropped, no request made for it.
        mgr.tick(NODE, &[], 1_000, fake.transport()).await;
        assert!(!base.join("web").join("tls.crt").exists());
        assert!(!base.join("web").join("tls.key").exists());
        assert_eq!(fake.call_count(), 1);
        // Reassignment under a new incarnation requests afresh.
        let pods = vec![cert_pod("web", Some(NODE), 9)];
        mgr.tick(NODE, &pods, 2_000, fake.transport()).await;
        assert_eq!(
            fake.calls.lock().unwrap().last().cloned(),
            Some(("web".to_string(), 9))
        );
        let (cert, key) = delivered_pair(&base, "web");
        let leaf = fleetr_pki::Leaf::from_pem(&format!("{cert}{key}")).unwrap();
        assert_eq!(leaf.identity, "pod.web.r9");
    }

    #[tokio::test]
    async fn invalid_response_is_not_delivered_and_backs_off() {
        let base = log_root("cert-invalid").join(POD_CERT_DIR);
        let mut mgr = PodCertManager::new(base.clone());
        let fake = FakeCsr::new(3_600_000);
        *fake.wrong_identity.lock().unwrap() = true;
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        mgr.tick(NODE, &pods, 0, fake.transport()).await;
        assert_eq!(fake.call_count(), 1);
        assert!(
            !base.join("web").join("tls.key").exists(),
            "a leaf for another identity is never delivered"
        );
        mgr.tick(NODE, &pods, 1_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 1, "backoff after invalid response");
        *fake.wrong_identity.lock().unwrap() = false;
        mgr.tick(NODE, &pods, 10_000, fake.transport()).await;
        assert_eq!(fake.call_count(), 2);
        assert!(base.join("web").join("tls.key").exists());
    }

    /// A fake Service CSR endpoint, the Service counterpart of
    /// [`FakeCsr`]: signs with a real CA (so the delivered key
    /// must match the certificate) but reports a scripted
    /// `notAfterMs`, and can be told to fail or to answer with
    /// the wrong identity. Records every call.
    struct FakeServiceCsr {
        ca: fleetr_pki::Ca,
        calls: std::sync::Mutex<Vec<(String, String, u64)>>,
        fail: std::sync::Mutex<bool>,
        wrong_identity: std::sync::Mutex<bool>,
        not_after_ms: std::sync::Mutex<u64>,
    }

    impl FakeServiceCsr {
        fn new(not_after_ms: u64) -> Arc<Self> {
            Arc::new(FakeServiceCsr {
                ca: fleetr_pki::Ca::generate(
                    "fleetr-ca",
                    std::time::SystemTime::now(),
                    Duration::from_secs(86_400),
                )
                .unwrap(),
                calls: std::sync::Mutex::new(Vec::new()),
                fail: std::sync::Mutex::new(false),
                wrong_identity: std::sync::Mutex::new(false),
                not_after_ms: std::sync::Mutex::new(not_after_ms),
            })
        }

        fn transport(
            self: &Arc<Self>,
        ) -> impl Fn(
            String,
            String,
            u64,
            String,
        ) -> std::future::Ready<Result<ServiceCsrResponse, ClientError>> {
            let me = self.clone();
            move |service, pod, revision, csr_pem| {
                std::future::ready(me.handle(service, pod, revision, &csr_pem))
            }
        }

        fn handle(
            &self,
            service: String,
            pod: String,
            revision: u64,
            csr_pem: &str,
        ) -> Result<ServiceCsrResponse, ClientError> {
            use rustls_pki_types::pem::PemObject;
            self.calls
                .lock()
                .unwrap()
                .push((service.clone(), pod, revision));
            if *self.fail.lock().unwrap() {
                return Err(ClientError::Forbidden("scripted denial".into()));
            }
            // The CSR must arrive as the one PEM block the real
            // endpoint takes, and must not carry the private key.
            assert!(!csr_pem.contains("PRIVATE KEY"), "{csr_pem}");
            let der =
                rustls_pki_types::CertificateSigningRequestDer::from_pem_slice(csr_pem.as_bytes())
                    .unwrap();
            let identity = fleetr_pki::ServiceIdentity::new(&service).unwrap();
            let leaf = self
                .ca
                .sign_service_csr(
                    &der,
                    &identity,
                    std::time::SystemTime::now(),
                    Duration::from_secs(3600),
                )
                .unwrap();
            Ok(ServiceCsrResponse {
                identity: if *self.wrong_identity.lock().unwrap() {
                    "svc.other".into()
                } else {
                    identity.to_string()
                },
                serial: format!("{:032x}", leaf.serial),
                cert_pem: leaf.to_pem(),
                not_after_ms: *self.not_after_ms.lock().unwrap(),
            })
        }

        fn call_count(&self) -> usize {
            self.calls.lock().unwrap().len()
        }
    }

    /// A Service whose status endpoints name `endpoint_pods`.
    fn cert_service(name: &str, endpoint_pods: &[&str]) -> Service {
        let mut svc = Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            ..Default::default()
        };
        svc.status.endpoints = endpoint_pods
            .iter()
            .map(|pod| fleetr_api::types::Endpoint {
                pod: (*pod).into(),
                ip: "10.244.0.2".into(),
                node: Some(NODE.into()),
            })
            .collect();
        svc
    }

    fn delivered_service_pair(
        base: &std::path::Path,
        pod: &str,
        service: &str,
    ) -> (String, String) {
        let dir = base.join(pod).join("services").join(service);
        (
            std::fs::read_to_string(dir.join("tls.crt")).unwrap(),
            std::fs::read_to_string(dir.join("tls.key")).unwrap(),
        )
    }

    #[tokio::test]
    async fn service_first_request_delivers_a_matching_owner_only_pair() {
        let base = log_root("svc-cert-first").join(POD_CERT_DIR);
        let mut mgr = ServiceCertManager::new(base.clone());
        let fake = FakeServiceCsr::new(1_000_000 + 3_600_000);
        let pods = vec![
            cert_pod("web", Some(NODE), 7),
            // Endpoint of the Service but assigned elsewhere:
            // never requested here.
            cert_pod("elsewhere", Some("n2"), 3),
            // Assigned here but no Service's endpoint: no leaf.
            cert_pod("lonely", Some(NODE), 5),
        ];
        let services = vec![cert_service("api", &["web", "elsewhere"])];
        mgr.tick(NODE, &pods, &services, 1_000_000, fake.transport())
            .await;
        assert_eq!(
            fake.calls.lock().unwrap().as_slice(),
            [("api".to_string(), "web".to_string(), 7)],
            "one request, naming the endpoint Pod and its create revision"
        );
        let (cert, key) = delivered_service_pair(&base, "web", "api");
        // The key matches the certificate and the identity is the
        // authorized Service (Leaf::from_pem refuses a mismatched
        // pair). If delivery were skipped this read would fail.
        let leaf = fleetr_pki::Leaf::from_pem(&format!("{cert}{key}")).unwrap();
        assert_eq!(leaf.identity, "svc.api");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for name in ["tls.crt", "tls.key"] {
                let mode =
                    std::fs::metadata(base.join("web").join("services").join("api").join(name))
                        .unwrap()
                        .permissions()
                        .mode()
                        & 0o777;
                assert_eq!(mode, 0o400, "{name} mode");
            }
        }
        // Healthy leaf: the next tick requests nothing.
        mgr.tick(NODE, &pods, &services, 1_001_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 1);
    }

    #[tokio::test]
    async fn service_renewal_failure_backs_off_and_keeps_the_old_pair() {
        let base = log_root("svc-cert-renew").join(POD_CERT_DIR);
        let mut mgr = ServiceCertManager::new(base.clone());
        // 300 s validity from t=0: renewal due at t=200 s.
        let fake = FakeServiceCsr::new(300_000);
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        let services = vec![cert_service("api", &["web"])];
        mgr.tick(NODE, &pods, &services, 0, fake.transport()).await;
        assert_eq!(fake.call_count(), 1);
        let old_pair = delivered_service_pair(&base, "web", "api");
        mgr.tick(NODE, &pods, &services, 199_999, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 1, "not due one ms before the boundary");
        *fake.fail.lock().unwrap() = true;
        mgr.tick(NODE, &pods, &services, 200_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 2, "renewal attempted at the boundary");
        assert_eq!(
            delivered_service_pair(&base, "web", "api"),
            old_pair,
            "a failed renewal must not clobber the delivered pair"
        );
        // Backoff (10 s base): no immediate re-request. If
        // record_failure were skipped the key would stay in flight
        // for the 300 s in-flight timeout instead, and the retry
        // below would not happen either.
        mgr.tick(NODE, &pods, &services, 201_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 2);
        *fake.fail.lock().unwrap() = false;
        *fake.not_after_ms.lock().unwrap() = 210_000 + 300_000;
        mgr.tick(NODE, &pods, &services, 210_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 3, "retry once backoff elapsed");
        let new_pair = delivered_service_pair(&base, "web", "api");
        assert_ne!(new_pair, old_pair, "renewal delivered a fresh pair");
        let leaf = fleetr_pki::Leaf::from_pem(&format!("{}{}", new_pair.0, new_pair.1)).unwrap();
        assert_eq!(leaf.identity, "svc.api");
    }

    #[tokio::test]
    async fn service_endpoint_departure_removes_the_pair_and_first_tick_sweeps_stale() {
        let base = log_root("svc-cert-remove").join(POD_CERT_DIR);
        // A previous agent process left pairs for a Pod that is no
        // longer assigned and for a Service the assigned Pod no
        // longer endpoints; their keys must not outlive them.
        write_service_leaf(&base, "ghost", "api", b"cert", b"key").unwrap();
        write_service_leaf(&base, "web", "stale", b"cert", b"key").unwrap();
        let mut mgr = ServiceCertManager::new(base.clone());
        let fake = FakeServiceCsr::new(3_600_000);
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        let services = vec![cert_service("api", &["web"])];
        mgr.tick(NODE, &pods, &services, 0, fake.transport()).await;
        assert!(
            !base
                .join("ghost")
                .join("services")
                .join("api")
                .join("tls.key")
                .exists(),
            "stale pair of an unassigned Pod swept on the first tick"
        );
        assert!(
            !base
                .join("web")
                .join("services")
                .join("stale")
                .join("tls.key")
                .exists(),
            "stale pair of a departed obligation swept on the first tick"
        );
        assert!(base
            .join("web")
            .join("services")
            .join("api")
            .join("tls.key")
            .exists());
        // The endpoint leaves the Service status: pair removed,
        // validity dropped, no request made for it.
        let services = vec![cert_service("api", &[])];
        mgr.tick(NODE, &pods, &services, 1_000, fake.transport())
            .await;
        assert!(!base
            .join("web")
            .join("services")
            .join("api")
            .join("tls.crt")
            .exists());
        assert!(!base
            .join("web")
            .join("services")
            .join("api")
            .join("tls.key")
            .exists());
        assert_eq!(fake.call_count(), 1);
        // The endpoint returns under a new Pod incarnation:
        // requested afresh with the new create revision.
        let pods = vec![cert_pod("web", Some(NODE), 9)];
        let services = vec![cert_service("api", &["web"])];
        mgr.tick(NODE, &pods, &services, 2_000, fake.transport())
            .await;
        assert_eq!(
            fake.calls.lock().unwrap().last().cloned(),
            Some(("api".to_string(), "web".to_string(), 9))
        );
        // The Service is deleted: its pair is removed too.
        mgr.tick(NODE, &pods, &[], 3_000, fake.transport()).await;
        assert!(!base
            .join("web")
            .join("services")
            .join("api")
            .join("tls.key")
            .exists());
    }

    #[tokio::test]
    async fn service_invalid_response_is_not_delivered_and_backs_off() {
        let base = log_root("svc-cert-invalid").join(POD_CERT_DIR);
        let mut mgr = ServiceCertManager::new(base.clone());
        let fake = FakeServiceCsr::new(3_600_000);
        *fake.wrong_identity.lock().unwrap() = true;
        let pods = vec![cert_pod("web", Some(NODE), 7)];
        let services = vec![cert_service("api", &["web"])];
        mgr.tick(NODE, &pods, &services, 0, fake.transport()).await;
        assert_eq!(fake.call_count(), 1);
        assert!(
            !base
                .join("web")
                .join("services")
                .join("api")
                .join("tls.key")
                .exists(),
            "a leaf for another identity is never delivered"
        );
        mgr.tick(NODE, &pods, &services, 1_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 1, "backoff after invalid response");
        *fake.wrong_identity.lock().unwrap() = false;
        mgr.tick(NODE, &pods, &services, 10_000, fake.transport())
            .await;
        assert_eq!(fake.call_count(), 2);
        assert!(base
            .join("web")
            .join("services")
            .join("api")
            .join("tls.key")
            .exists());
    }

    #[test]
    fn csr_pem_is_one_block_with_padded_base64() {
        assert_eq!(
            csr_pem(&[0xfb, 0xff]),
            "-----BEGIN CERTIFICATE REQUEST-----\n+/8=\n\
             -----END CERTIFICATE REQUEST-----\n"
        );
        assert_eq!(
            csr_pem(b"hello"),
            "-----BEGIN CERTIFICATE REQUEST-----\naGVsbG8=\n\
             -----END CERTIFICATE REQUEST-----\n"
        );
    }
}
